package discovery

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	rng "math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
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

func Identity(dir string) (crypto.PrivKey, error) {
	return identity(dir, os.Link)
}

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
	if e != nil {
		b, e = os.ReadFile(path)
		if e != nil {
			return nil, e
		}
		return crypto.UnmarshalPrivateKey(b)
	}
	return k, nil
}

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

type item struct {
	Info                   peer.AddrInfo
	Success, Attempt, Next time.Time
	Failures               int
	mdns                   peer.AddrInfo
}
type Book struct {
	self      peer.ID
	explicit  map[peer.ID]bool
	localOnly bool
	logger    *slog.Logger
	mu        sync.Mutex
	saveMu    sync.Mutex
	path      string
	limit     int
	items     map[peer.ID]item
	seeds     []peer.AddrInfo
	DHT       *dht.IpfsDHT
}

func Open(ctx context.Context, h host.Host, dir string, c protocol.NetworkConfig, limit int) (*Book, error) {
	return OpenWithLogger(ctx, h, dir, c, limit, nil)
}

func OpenWithLogger(ctx context.Context, h host.Host, dir string, c protocol.NetworkConfig, limit int, logger *slog.Logger) (*Book, error) {
	return OpenWithPolicy(ctx, h, dir, c, limit, false, logger)
}

func OpenWithPolicy(ctx context.Context, h host.Host, dir string, c protocol.NetworkConfig, limit int, localOnly bool, logger *slog.Logger) (*Book, error) {
	return OpenWithBootstrap(ctx, h, dir, c, limit, localOnly, logger, nil)
}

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
	b := &Book{self: h.ID(), explicit: make(map[peer.ID]bool), localOnly: localOnly, logger: logger, path: filepath.Join(dir, "peers.json"), limit: limit, items: map[peer.ID]item{}}
	for _, info := range configured {
		if info.ID != b.self {
			b.explicit[info.ID] = true
			b.seeds = append(b.seeds, info)
		}
	}
	data, e := os.ReadFile(b.path)
	if e == nil {
		var list []item
		if e = json.Unmarshal(data, &list); e != nil {
			return nil, e
		}
		for _, v := range list {
			if v.Info.ID == b.self {
				continue
			}
			if b.localOnly {
				v.Info.Addrs = peers.LoopbackAddresses(v.Info.Addrs)
				if len(v.Info.Addrs) == 0 {
					continue
				}
			}
			if len(b.items) < limit && time.Since(v.Success) < 30*24*time.Hour {
				b.items[v.Info.ID] = v
			}
		}
	} else if !os.IsNotExist(e) {
		return nil, e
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
	prefix := lp.ID(fmt.Sprintf("/galben/%x/kad", c.ChainID))
	b.DHT, e = dht.New(h, dht.ProtocolPrefix(prefix), dht.Mode(dht.ModeAuto), dht.DisableValues(), dht.DisableProviders(), dht.BootstrapPeers(dhtSeeds...))
	if e != nil {
		return nil, e
	}
	if e = b.DHT.Bootstrap(ctx); e != nil {
		b.DHT.Close()
		return nil, e
	}
	return b, nil
}
func (b *Book) Remember(a peer.AddrInfo) {
	if a.ID == b.self {
		return
	}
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
	v.mdns = peer.AddrInfo{}
	b.items[a.ID] = v
	b.trim()
}
func (b *Book) trim() {
	var oldest peer.ID
	for id, v := range b.items {
		if !v.Success.IsZero() && time.Since(v.Success) > 30*24*time.Hour || v.Success.IsZero() && time.Since(v.Attempt) > time.Hour {
			delete(b.items, id)
			continue
		}
		if !b.explicit[id] && (oldest == "" || v.Success.Before(b.items[oldest].Success)) {
			oldest = id
		}
	}
	if len(b.items) > b.limit && oldest != "" {
		delete(b.items, oldest)
	}
}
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
	if e = os.WriteFile(b.path+".tmp", raw, 0600); e != nil {
		return e
	}
	return os.Rename(b.path+".tmp", b.path)
}
func (b *Book) Dial(ctx context.Context, h host.Host, target int) {
	out := 0
	for _, c := range h.Network().Conns() {
		if c.Stat().Direction == network.DirOutbound {
			out++
		}
	}
	if out >= target {
		return
	}
	b.mu.Lock()
	var list, discovered []peer.AddrInfo
	for _, v := range b.items {
		if !v.Success.IsZero() {
			list = append(list, v.Info)
		}
		if v.mdns.ID != "" {
			discovered = append(discovered, v.mdns)
		}
	}
	sort.Slice(list, func(i, j int) bool { return b.items[list[i].ID].Success.After(b.items[list[j].ID].Success) })
	b.mu.Unlock()
	list = append(list, b.seeds...)
	list = append(list, discovered...)
	if b.DHT != nil && b.DHT.RoutingTable().Size() > 0 {
		t, cancel := context.WithTimeout(ctx, 5*time.Second)
		ids, _ := b.DHT.GetClosestPeers(t, fmt.Sprint(rng.Uint64()))
		cancel()
		for _, id := range ids {
			list = append(list, h.Peerstore().PeerInfo(id))
		}
	}
	for _, a := range mergePeerInfos(list) {
		if b.localOnly {
			a.Addrs = peers.LoopbackAddresses(a.Addrs)
			if len(a.Addrs) == 0 {
				continue
			}
		}
		if ctx.Err() != nil || out >= target {
			return
		}
		if a.ID == h.ID() || h.Network().Connectedness(a.ID) == network.Connected {
			continue
		}
		b.mu.Lock()
		v := b.items[a.ID]
		if time.Now().Before(v.Next) {
			b.mu.Unlock()
			continue
		}
		// A failed dial must not replace previously accepted address data.
		if v.Success.IsZero() {
			v.Info = a
		}
		v.Attempt = time.Now()
		v.Failures++
		delay := min(1800, 5<<min(v.Failures-1, 9))
		v.Next = v.Attempt.Add(time.Duration(float64(delay) * (0.8 + 0.2*rng.Float64()) * float64(time.Second)))
		b.items[a.ID] = v
		b.trim()
		b.mu.Unlock()
		t, cancel := context.WithTimeout(ctx, 10*time.Second)
		if h.Connect(t, a) == nil {
			out++
		} else if b.logger != nil && ctx.Err() == nil {
			b.logger.Debug("Peer dial failed; retry scheduled", "peer_id", a.ID.String(), "attempt", v.Failures, "next_retry", v.Next.UTC())
		}
		cancel()
	}
}
