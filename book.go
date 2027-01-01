package discovery

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"time"

	"galben.org/node/internal/p2p/peers"
	"galben.org/node/internal/protocol"
	"galben.org/node/internal/storage/files"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	lp "github.com/libp2p/go-libp2p/core/protocol"
)

// Populate these lists with deployed multiaddresses including /p2p/<PeerId>.
var bootstrap = map[protocol.NetworkMode][]string{
	protocol.TestNetwork: {
		"/dns4/testnet-seed1.galben.org/tcp/28444/p2p/12D3KooWFbsZBTgUBjecXn1Nmm3oECH8f7Cs4GsUhG6A216Awnuk",
		"/dns4/testnet-seed1.galben.org/udp/28444/quic-v1/p2p/12D3KooWFbsZBTgUBjecXn1Nmm3oECH8f7Cs4GsUhG6A216Awnuk",
	},
	protocol.ProductionNetwork: {
		"/dns4/seed1.galben.org/tcp/28444/p2p/12D3KooWNefbg2QxeMW5BBNVQHDxpBj9RwwiCFVwd2rWHNZCKwkB",
		"/dns4/seed1.galben.org/udp/28444/quic-v1/p2p/12D3KooWNefbg2QxeMW5BBNVQHDxpBj9RwwiCFVwd2rWHNZCKwkB",
	},
}

// Identity loads the private key of the node, or creates it on first use.
func Identity(dir string) (crypto.PrivKey, error) {
	return identity(dir, files.Publish)
}

// identity is Identity with a replaceable publication for tests.
func identity(dir string, publish func(string, string, []byte, bool) (bool, error)) (crypto.PrivKey, error) {
	if e := os.MkdirAll(dir, 0700); e != nil {
		return nil, e
	}
	path := filepath.Join(dir, "peer.key")
	b, e := os.ReadFile(path)
	if e == nil {
		return crypto.UnmarshalPrivateKey(b)
	}
	if !os.IsNotExist(e) {
		return nil, e
	}
	k, _, e := crypto.GenerateEd25519Key(rand.Reader)
	if e != nil {
		return nil, e
	}
	b, e = crypto.MarshalPrivateKey(k)
	if e != nil {
		return nil, e
	}
	// This never replaces the key of a concurrent winner.
	if _, e = publish(path, ".peer.key-", b, false); !errors.Is(e, os.ErrExist) {
		if e != nil {
			return nil, e
		}
		return k, nil
	}
	// Another process created the key first, so use that one.
	if e = files.SyncDir(dir); e != nil {
		return nil, e
	}
	b, e = os.ReadFile(path)
	if e != nil {
		return nil, e
	}
	return crypto.UnmarshalPrivateKey(b)
}

// item is what the book knows about a peer. Exported fields are saved in
// peers.json. Addresses learned through mDNS are kept apart because nothing
// has confirmed them yet.
type item struct {
	Info                   peer.AddrInfo
	Success, Attempt, Next time.Time
	Failures               int
	Dialed                 bool `json:",omitempty"`
	mdns                   peer.AddrInfo
	mdnsSeen               time.Time
}

// older reports whether v leaves a full book before other. Peers that this
// node never dialed go first, whatever their age.
func (v item) older(other item) bool {
	if v.Dialed != other.Dialed {
		return other.Dialed
	}
	return v.Success.Before(other.Success)
}

// Book collects the peers known by every source. Items holds the peers with
// confirmed or local addresses, and retries holds the attempts to any other
// peer.
type Book struct {
	self      peer.ID
	network   network.Network
	explicit  map[peer.ID]bool
	localOnly bool
	logger    *slog.Logger
	mu        sync.Mutex
	saveMu    sync.Mutex
	dialMu    sync.Mutex
	lastQuery time.Time
	retries   map[peer.ID]item
	path      string
	limit     int
	items     map[peer.ID]item
	seeds     []peer.AddrInfo
	DHT       *dht.IpfsDHT
}

// OpenWithBootstrap loads the saved peers, adds the bootstrap ones and joins
// the DHT of the network.
func OpenWithBootstrap(ctx context.Context, h host.Host, dir string, c protocol.NetworkConfig, limit int, localOnly bool, logger *slog.Logger, addresses []string) (*Book, error) {
	if localOnly && (c.Mode != protocol.TestNetwork || protocol.CompiledNetworkMode != protocol.TestNetwork) {
		return nil, errors.New("local-only P2P is available only in testnet")
	}
	if len(addresses) != 0 && c.Mode != protocol.TestNetwork {
		return nil, errors.New("explicit P2P bootstrap is available only in testnet")
	}
	configured, e := parseBootstrap(addresses, localOnly, limit)
	if e != nil {
		return nil, e
	}
	if logger != nil {
		logger = logger.With("component", "discovery")
	}
	b := &Book{self: h.ID(), network: h.Network(), explicit: make(map[peer.ID]bool), localOnly: localOnly, logger: logger, path: filepath.Join(dir, "peers.json"), limit: limit, items: map[peer.ID]item{}}
	for _, info := range configured {
		if info.ID != b.self {
			b.explicit[info.ID] = true
			b.seeds = append(b.seeds, info)
		}
	}
	if e = b.load(); e != nil {
		return nil, fmt.Errorf("load peer book: %w", e)
	}
	b.log().Info("[p2p-discovery] Peer book loaded", "known_peers", len(b.items), "limit", limit, "bootstrap_peers", len(b.seeds))
	// Local mode uses configured and remembered loopback peers, never the DHT.
	if b.localOnly {
		return b, nil
	}
	var integrated []peer.AddrInfo
	for _, s := range bootstrap[c.Mode] {
		a, e := peer.AddrInfoFromString(s)
		if e != nil {
			return nil, e
		}
		if a.ID != b.self {
			integrated = append(integrated, *a)
		}
	}
	integrated = mergePeerInfos(integrated)
	b.seeds = mergePeerInfos(b.seeds, integrated)
	var dhtSeeds []peer.AddrInfo
	for _, info := range integrated {
		if !b.explicit[info.ID] {
			dhtSeeds = append(dhtSeeds, info)
		}
	}
	// Explicit seeds are dialed by the book, under its normal retry and
	// outbound limits, rather than the DHT bootstrap worker.
	// The chain ID in the protocol prefix separates the DHT of each network.
	prefix := lp.ID(fmt.Sprintf("/galben/%x/kad", c.ChainID))
	// Galben hosts do not offer AutoNAT v1. Serve while reachability is unknown.
	b.DHT, e = dht.New(h, dht.ProtocolPrefix(prefix), dht.Mode(dht.ModeAutoServer), dht.DisableValues(), dht.DisableProviders(), dht.BootstrapPeers(dhtSeeds...))
	if e != nil {
		return nil, e
	}
	if e = b.DHT.Bootstrap(ctx); e != nil {
		b.DHT.Close()
		return nil, e
	}
	b.log().Debug("[p2p-discovery] DHT started", "bootstrap_peers", len(dhtSeeds))
	return b, nil
}

// peerLifetime is how long an address stays valid after the last contact.
const peerLifetime = 30 * 24 * time.Hour

// load reads peers.json and discards entries that are invalid or have
// expired.
func (b *Book) load() error {
	data, err := os.ReadFile(b.path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	var entries []json.RawMessage
	if json.Unmarshal(data, &entries) != nil || entries == nil {
		if err := os.Rename(b.path, b.path+".corrupt"); err != nil {
			return fmt.Errorf("preserve corrupt peer book: %w", err)
		}
		if b.logger != nil {
			b.logger.Warn("[p2p-discovery] Moved invalid peer book to peers.json.corrupt")
		}
		return nil
	}
	now := time.Now()
	invalid := 0
	list := make([]item, 0, len(entries))
	for _, raw := range entries {
		var v item
		if json.Unmarshal(raw, &v) != nil || v.Info.ID == "" || len(v.Info.Addrs) == 0 || v.Success.IsZero() || v.Failures < 0 {
			invalid++
			continue
		}
		if v.Info.ID == b.self || now.Sub(v.Success) >= peerLifetime {
			continue
		}
		if b.localOnly {
			v.Info.Addrs = peers.LoopbackAddresses(v.Info.Addrs)
			if len(v.Info.Addrs) == 0 {
				continue
			}
		}
		v.Info.Addrs = v.Info.Addrs[:min(8, len(v.Info.Addrs))]
		// Retry explicit seeds at once. A clock change must not extend other delays.
		if b.explicit[v.Info.ID] {
			v.Failures = 0
			v.Next = time.Time{}
		} else if latest := now.Add(30 * time.Minute); v.Next.After(latest) {
			v.Next = latest
		}
		list = append(list, v)
	}
	if invalid > 0 && b.logger != nil {
		b.logger.Warn("[p2p-discovery] Skipped invalid peer book entries", "count", invalid)
	}
	// Keep the best entries if the limit is now lower.
	sort.Slice(list, func(i, j int) bool {
		if list[i].older(list[j]) == list[j].older(list[i]) {
			return list[i].Info.ID < list[j].Info.ID
		}
		return list[j].older(list[i])
	})
	for _, v := range list {
		if len(b.items) >= b.limit {
			break
		}
		if _, exists := b.items[v.Info.ID]; !exists {
			b.items[v.Info.ID] = v
		}
	}
	return nil
}

// dialed reports whether this node opened a live connection to the peer.
// Inbound peers choose the addresses they announce, which may be unreachable.
func (b *Book) dialed(id peer.ID) bool {
	return b.network != nil && slices.ContainsFunc(b.network.ConnsToPeer(id), func(c network.Conn) bool {
		return c.Stat().Direction == network.DirOutbound && !c.IsClosed()
	})
}

// Remember stores a peer that has completed the status exchange.
func (b *Book) Remember(a peer.AddrInfo) {
	if a.ID == b.self {
		return
	}
	dialed := b.dialed(a.ID)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.localOnly {
		a.Addrs = peers.LoopbackAddresses(a.Addrs)
	}
	if len(a.Addrs) == 0 {
		return
	}
	a.Addrs = a.Addrs[:min(8, len(a.Addrs))]
	v := b.items[a.ID]
	if v.Success.IsZero() {
		b.log().Debug("[p2p-discovery] Peer added to the book", "peer_id", a.ID.String(), "dialed", dialed, "known_peers", len(b.items), "limit", b.limit)
	}
	v.Info = a
	v.Success = time.Now()
	v.Failures = 0
	v.Next = time.Time{}
	v.Dialed = v.Dialed || dialed
	v.mdns = peer.AddrInfo{}
	v.mdnsSeen = time.Time{}
	delete(b.retries, a.ID)
	b.items[a.ID] = v
	b.trim()
}

// trim removes expired data and, if the book is full, one peer. The caller
// holds mu.
func (b *Book) trim() {
	now := time.Now()
	for id, v := range b.retries {
		if now.Sub(v.Attempt) >= time.Hour {
			delete(b.retries, id)
		}
	}
	var oldest peer.ID
	for id, v := range b.items {
		if v.mdns.ID != "" && now.Sub(v.mdnsSeen) >= time.Hour {
			v.mdns = peer.AddrInfo{}
			v.mdnsSeen = time.Time{}
		}
		if !v.Success.IsZero() && now.Sub(v.Success) >= peerLifetime {
			v.Info = peer.AddrInfo{}
			v.Success = time.Time{}
			v.Dialed = false
		}
		if v.Success.IsZero() && v.mdns.ID == "" {
			delete(b.items, id)
			continue
		}
		b.items[id] = v
		if !b.explicit[id] && (oldest == "" || v.older(b.items[oldest])) {
			oldest = id
		}
	}
	if len(b.items) > b.limit && oldest != "" {
		delete(b.items, oldest)
		b.log().Debug("[p2p-discovery] Peer removed from a full book", "peer_id", oldest.String(), "limit", b.limit)
	}
}

// Save replaces peers.json atomically. It does not hold the book lock while
// writing.
func (b *Book) Save() error {
	b.saveMu.Lock()
	defer b.saveMu.Unlock()
	b.mu.Lock()
	b.trim()
	list := make([]item, 0, len(b.items))
	for _, v := range b.items {
		if b.localOnly {
			v.Info.Addrs = peers.LoopbackAddresses(v.Info.Addrs)
			if len(v.Info.Addrs) == 0 {
				continue
			}
		}
		if !v.Success.IsZero() {
			list = append(list, v)
		}
	}
	b.mu.Unlock()
	raw, e := json.Marshal(list)
	if e != nil {
		return e
	}
	_, e = files.Publish(b.path, ".peers-", raw, true)
	if e == nil {
		b.log().Debug("[p2p-discovery] Peer book saved", "peers", len(list), "bytes", len(raw))
	}
	return e
}
