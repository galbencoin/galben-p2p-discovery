package discovery

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"sync"
	"syscall"
	"time"

	"galben.org/node/internal/p2p/peers"
	"galben.org/node/internal/protocol"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	lp "github.com/libp2p/go-libp2p/core/protocol"
)

// Populate these lists with deployed multiaddresses including /p2p/<PeerId>.
var bootstrap = map[protocol.NetworkMode][]string{protocol.TestNetwork: {}, protocol.ProductionNetwork: {}}

// Identity loads the private key of the node, or creates it on first use.
func Identity(dir string) (crypto.PrivKey, error) {
	return identity(dir, os.Link)
}

// identity is Identity with a replaceable link function for tests.
func identity(dir string, link func(string, string) error) (crypto.PrivKey, error) {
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
	// Write to a temporary file first, so that a partial key is never
	// published.
	f, e := os.CreateTemp(dir, ".peer.key-*")
	if e != nil {
		return nil, e
	}
	n, e := f.Write(b)
	if e == nil && n != len(b) {
		e = io.ErrShortWrite
	}
	if e == nil {
		e = f.Sync()
	}
	if e = errors.Join(e, f.Close()); e != nil {
		return nil, errors.Join(e, os.Remove(f.Name()))
	}

	// Link publishes the closed file without replacing a concurrent winner.
	e = link(f.Name(), path)
	cleanup := os.Remove(f.Name())
	if e != nil && !os.IsExist(e) {
		return nil, errors.Join(e, cleanup)
	}
	if err := errors.Join(cleanup, syncIdentityDir(dir)); err != nil {
		return nil, err
	}
	// Another process created the key first, so use that one.
	if e != nil {
		b, e = os.ReadFile(path)
		if e != nil {
			return nil, e
		}
		return crypto.UnmarshalPrivateKey(b)
	}
	return k, nil
}

// syncIdentityDir makes the new directory entry durable. Some file systems do
// not support it, which is not an error.
func syncIdentityDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, e := os.Open(dir)
	if e != nil {
		return e
	}
	e = d.Sync()
	if errors.Is(e, errors.ErrUnsupported) || errors.Is(e, syscall.EINVAL) {
		e = nil
	}
	return errors.Join(e, d.Close())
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

// Open opens the book without a logger.
func Open(ctx context.Context, h host.Host, dir string, c protocol.NetworkConfig, limit int) (*Book, error) {
	return OpenWithLogger(ctx, h, dir, c, limit, nil)
}

// OpenWithLogger opens the book in normal mode.
func OpenWithLogger(ctx context.Context, h host.Host, dir string, c protocol.NetworkConfig, limit int, logger *slog.Logger) (*Book, error) {
	return OpenWithPolicy(ctx, h, dir, c, limit, false, logger)
}

// OpenWithPolicy opens the book and allows local-only mode.
func OpenWithPolicy(ctx context.Context, h host.Host, dir string, c protocol.NetworkConfig, limit int, localOnly bool, logger *slog.Logger) (*Book, error) {
	return OpenWithBootstrap(ctx, h, dir, c, limit, localOnly, logger, nil)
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
			b.logger.Warn("Moved invalid peer book to peers.json.corrupt")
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
		b.logger.Warn("Skipped invalid peer book entries", "count", invalid)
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
	dir := filepath.Dir(b.path)
	f, e := os.CreateTemp(dir, ".peers-*")
	if e != nil {
		return e
	}
	defer os.Remove(f.Name())
	if _, e = f.Write(raw); e == nil {
		e = f.Sync()
	}
	if e = errors.Join(e, f.Close()); e != nil {
		return e
	}
	if e = os.Rename(f.Name(), b.path); e != nil {
		return e
	}
	return syncIdentityDir(dir)
}
