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
}
type Book struct {
	logger *slog.Logger
	mu     sync.Mutex
	saveMu sync.Mutex
	path   string
	limit  int
	items  map[peer.ID]item
	seeds  []peer.AddrInfo
	DHT    *dht.IpfsDHT
}

func Open(ctx context.Context, h host.Host, dir string, c protocol.NetworkConfig, limit int) (*Book, error) {
	return OpenWithLogger(ctx, h, dir, c, limit, nil)
}

func OpenWithLogger(ctx context.Context, h host.Host, dir string, c protocol.NetworkConfig, limit int, logger *slog.Logger) (*Book, error) {
	if logger != nil {
		logger = logger.With("component", "discovery")
	}
	b := &Book{logger: logger, path: filepath.Join(dir, "peers.json"), limit: limit, items: map[peer.ID]item{}}
	data, e := os.ReadFile(b.path)
	if e == nil {
		var list []item
		if e = json.Unmarshal(data, &list); e != nil {
			return nil, e
		}
		for _, v := range list {
			if len(b.items) < limit && time.Since(v.Success) < 30*24*time.Hour {
				b.items[v.Info.ID] = v
			}
		}
	} else if !os.IsNotExist(e) {
		return nil, e
	}
	for _, s := range bootstrap[c.Mode] {
		a, e := peer.AddrInfoFromString(s)
		if e != nil {
			return nil, e
		}
		b.seeds = append(b.seeds, *a)
	}
	prefix := lp.ID(fmt.Sprintf("/galben/%x/kad", c.ChainID))
	b.DHT, e = dht.New(h, dht.ProtocolPrefix(prefix), dht.Mode(dht.ModeAuto), dht.DisableValues(), dht.DisableProviders(), dht.BootstrapPeers(b.seeds...))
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
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(a.Addrs) == 0 {
		return
	}
	a.Addrs = a.Addrs[:min(8, len(a.Addrs))]
	v := b.items[a.ID]
	v.Info = a
	v.Success = time.Now()
	v.Failures = 0
	v.Next = time.Time{}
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
		if oldest == "" || v.Success.Before(b.items[oldest].Success) {
			oldest = id
		}
	}
	if len(b.items) > b.limit {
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
	var list []peer.AddrInfo
	for _, v := range b.items {
		if !v.Success.IsZero() {
			list = append(list, v.Info)
		}
	}
	sort.Slice(list, func(i, j int) bool { return b.items[list[i].ID].Success.After(b.items[list[j].ID].Success) })
	b.mu.Unlock()
	list = append(list, b.seeds...)
	if b.DHT.RoutingTable().Size() > 0 {
		t, cancel := context.WithTimeout(ctx, 5*time.Second)
		ids, _ := b.DHT.GetClosestPeers(t, fmt.Sprint(rng.Uint64()))
		cancel()
		for _, id := range ids {
			list = append(list, h.Peerstore().PeerInfo(id))
		}
	}
	for _, a := range list {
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
		v.Info = a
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
