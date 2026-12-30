package discovery

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"galben.org/node/internal/protocol"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

func testBook(t *testing.T, limit int) *Book {
	return &Book{items: map[peer.ID]item{}, path: filepath.Join(t.TempDir(), "peers.json"), limit: limit}
}

func testCandidate(t *testing.T) peer.AddrInfo {
	return peer.AddrInfo{ID: bootstrapID(t), Addrs: []ma.Multiaddr{ma.StringCast("/ip4/127.0.0.1/tcp/28445")}}
}

func TestBookRecovery(t *testing.T) {
	b := testBook(t, 2)
	write := func(data []byte) {
		if err := os.WriteFile(b.path, data, 0600); err != nil {
			t.Fatal(err)
		}
		b.items = map[peer.ID]item{}
		if err := b.load(); err != nil {
			t.Fatal(err)
		}
	}
	for _, raw := range []string{"", "[", "null", "{}"} {
		write([]byte(raw))
		saved, err := os.ReadFile(b.path + ".corrupt")
		if err != nil || string(saved) != raw || len(b.items) != 0 {
			t.Fatal("corrupt file lost", err)
		}
	}
	old, recent := testCandidate(t), testCandidate(t)
	now := time.Now()
	data, err := json.Marshal([]any{item{Info: old, Success: now.Add(-time.Hour)}, false, map[string]any{}, item{Info: recent, Success: now}})
	if err != nil {
		t.Fatal(err)
	}
	write(data)
	if len(b.items) != 2 {
		t.Fatal(b.items)
	}
	b.limit = 1
	write(data)
	if len(b.items) != 1 || b.items[recent.ID].Info.ID != recent.ID {
		t.Fatal(b.items)
	}
	if err := os.Remove(b.path); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(b.path, 0700); err != nil {
		t.Fatal(err)
	}
	if b.load() == nil {
		t.Fatal("read error ignored")
	}
}

func TestRetryDelayAfterRestart(t *testing.T) {
	b := testBook(t, 3)
	seed, pending, skewed := testCandidate(t), testCandidate(t), testCandidate(t)
	b.explicit = map[peer.ID]bool{seed.ID: true}
	now := time.Now()
	soon := now.Add(10 * time.Minute)
	data, err := json.Marshal([]item{
		{Info: seed, Success: now, Next: now.Add(30 * time.Minute), Failures: 10},
		{Info: pending, Success: now, Next: soon, Failures: 9},
		{Info: skewed, Success: now, Next: now.AddDate(1, 0, 0), Failures: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(b.path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if err := b.load(); err != nil {
		t.Fatal(err)
	}
	if v := b.items[pending.ID]; !v.Next.Equal(soon) || v.Failures != 9 {
		t.Error("pending retry changed", v)
	}
	if v := b.items[skewed.ID]; v.Next.After(time.Now().Add(30*time.Minute)) || !v.Next.After(soon) {
		t.Error("retry delay not capped", v)
	}
	if _, v, ok := b.reserve(seed); !ok || v.Failures != 1 {
		t.Error("explicit seed kept its previous delay", v)
	}
}

func TestCandidateLifetime(t *testing.T) {
	b := testBook(t, 1)
	a, c := testCandidate(t), testCandidate(t)
	b.rememberMDNS(a)
	if _, _, ok := b.reserve(a); !ok {
		t.Fatal("missing reservation")
	}
	v := b.items[a.ID]
	v.mdnsSeen = time.Now().Add(-time.Hour)
	b.items[a.ID] = v
	b.rememberMDNS(c)
	if len(b.items) != 1 || b.items[c.ID].mdns.ID != c.ID {
		t.Fatal("retry kept stale announcement")
	}
	b.Remember(c)
	update := peer.AddrInfo{ID: c.ID, Addrs: a.Addrs}
	b.rememberMDNS(update)
	v = b.items[c.ID]
	v.mdnsSeen = time.Now().Add(-time.Hour)
	b.items[c.ID] = v
	b.trim()
	if b.items[c.ID].Info.ID != c.ID || b.items[c.ID].mdns.ID != "" {
		t.Fatal(b.items)
	}
	list := b.candidates(nil)
	v = b.items[c.ID]
	v.Success = time.Now().Add(-peerLifetime)
	b.items[c.ID] = v
	if _, _, ok := b.reserve(list[0]); ok {
		t.Fatal("expired address selected")
	}
	b.seeds = []peer.AddrInfo{c}
	if len(b.candidates(nil)) != 1 || len(b.items) != 0 {
		t.Fatal("independent seed lost")
	}
}

func TestBrowseRenewal(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	m := &mdnsDiscovery{conn: &testMDNSConnection{}, cancel: cancel}
	defer m.Close()
	b := testBook(t, 1)
	a, c := testCandidate(t), testCandidate(t)
	b.Remember(a)
	renewed := make(chan struct{})
	var calls atomic.Int32
	if err := m.browse(ctx, func(session context.Context) error {
		b.rememberMDNS(c)
		if calls.Add(1) == 2 {
			close(renewed)
		}
		return nil
	}, 20*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	b.mu.Lock()
	delete(b.items, a.ID)
	b.mu.Unlock()
	select {
	case <-renewed:
	case <-time.After(2 * time.Second):
		t.Fatal("browse not renewed")
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	if b.items[c.ID].mdns.ID != c.ID {
		t.Fatal("candidate never reconsidered")
	}
}

type dialHost struct {
	host.Host
	connect func(context.Context, peer.AddrInfo) error
}

func (h dialHost) Connect(ctx context.Context, a peer.AddrInfo) error { return h.connect(ctx, a) }

type offlineHost struct{ host.Host }

func (offlineHost) ID() peer.ID              { return "self" }
func (offlineHost) Network() network.Network { return offlineNetwork{} }

type offlineNetwork struct{ network.Network }

func (offlineNetwork) Conns() []network.Conn                       { return nil }
func (offlineNetwork) Connectedness(peer.ID) network.Connectedness { return network.NotConnected }

func TestDialRoundLimit(t *testing.T) {
	b := testBook(t, 101)
	oldest, seed := testCandidate(t), testCandidate(t)
	b.seeds = []peer.AddrInfo{seed}
	silent := make([]peer.AddrInfo, 100)
	for i := range silent {
		silent[i] = testCandidate(t)
	}
	synctest.Test(t, func(t *testing.T) {
		b.Remember(oldest)
		time.Sleep(time.Second)
		for _, a := range silent {
			b.Remember(a)
		}
		start := time.Now()
		calls := make(chan peer.ID, 1000)
		h := dialHost{offlineHost{}, func(ctx context.Context, a peer.AddrInfo) error {
			calls <- a.ID
			if a.ID == seed.ID || a.ID == oldest.ID {
				return errors.New("offline")
			}
			<-ctx.Done()
			return ctx.Err()
		}}
		var retried, reached time.Duration
		seeds := 0
		for time.Since(start) < 5*time.Minute && (retried == 0 || reached == 0) {
			b.Dial(t.Context(), h, 16)
			for len(calls) > 0 {
				switch <-calls {
				case seed.ID:
					if seeds++; seeds == 2 {
						retried = time.Since(start)
					}
				case oldest.ID:
					if reached == 0 {
						reached = time.Since(start)
					}
				}
			}
			time.Sleep(5 * time.Second)
		}
		// Durations include the rest of the round that made the attempt.
		if retried == 0 || retried > time.Minute {
			t.Error("seed retry delayed by silent peers", retried)
		}
		if reached == 0 || reached > 4*time.Minute {
			t.Error("untried peer delayed by repeated failures", reached)
		}
	})
}

func TestDialScheduling(t *testing.T) {
	h, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	b := testBook(t, 20)
	for range 20 {
		b.Remember(testCandidate(t))
	}
	seed := testCandidate(t)
	b.seeds = []peer.AddrInfo{seed, seed}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var active, calls atomic.Int32
	started := make(chan peer.ID, 22)
	r := dialHost{h, func(ctx context.Context, a peer.AddrInfo) error {
		active.Add(1)
		defer active.Add(-1)
		calls.Add(1)
		started <- a.ID
		<-ctx.Done()
		return ctx.Err()
	}}
	done := make(chan struct{})
	go func() { b.Dial(ctx, r, 2); close(done) }()
	next := func() peer.ID {
		select {
		case id := <-started:
			return id
		case <-ctx.Done():
			t.Fatal("dial timed out")
			return ""
		}
	}
	first, second := next(), next()
	if first != seed.ID && second != seed.ID {
		t.Error("seed delayed")
	}
	cancel()
	<-done
	if calls.Load() != 2 || active.Load() != 0 {
		t.Fatal("target or cancellation violated")
	}
	if len(b.items) != 20 {
		t.Fatal("accepted peer evicted")
	}
	b.seeds = []peer.AddrInfo{seed}
	r.connect = func(_ context.Context, a peer.AddrInfo) error {
		if a.ID == seed.ID {
			t.Error("seed retried early")
		}
		return errors.New("offline")
	}
	for range 10 {
		b.Dial(t.Context(), r, 8)
	}
	if b.retries[seed.ID].Failures != 1 {
		t.Fatal(b.retries)
	}
	b.Remember(seed)
	if len(b.retries) != 0 {
		t.Fatal("retry survived acceptance")
	}
}

func TestSuccessfulDialLimit(t *testing.T) {
	h, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	b := testBook(t, 12)
	for range 12 {
		b.Remember(testCandidate(t))
	}
	var calls atomic.Int32
	r := dialHost{h, func(context.Context, peer.AddrInfo) error { calls.Add(1); return nil }}
	b.Dial(t.Context(), r, 2)
	if calls.Load() != 2 {
		t.Fatal("unexpected successful dial count", calls.Load())
	}
}

func TestDHTChainAndQueryInterval(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	open := func(chain byte) (host.Host, *Book) {
		h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { h.Close() })
		c := protocol.NetworkConfig{Mode: protocol.CompiledNetworkMode}
		c.ChainID[0] = chain
		b, err := Open(ctx, h, t.TempDir(), c, 10)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { b.DHT.Close() })
		return h, b
	}
	a, book := open(1)
	other, foreign := open(2)
	same, _ := open(1)
	for _, h := range []host.Host{other, same} {
		if err := a.Connect(ctx, peer.AddrInfo{ID: h.ID(), Addrs: h.Addrs()}); err != nil {
			t.Fatal(err)
		}
	}
	for book.DHT.RoutingTable().Find(same.ID()) == "" {
		if ctx.Err() != nil {
			t.Fatal("same-chain peer missing")
		}
		time.Sleep(10 * time.Millisecond)
	}
	book.lookup(ctx, a)
	first := book.lastQuery
	if first.IsZero() || len(book.lookup(ctx, a)) != 0 || book.lastQuery != first {
		t.Fatal("lookup interval ignored")
	}
	if book.DHT.RoutingTable().Find(other.ID()) != "" || foreign.DHT.RoutingTable().Size() != 0 {
		t.Fatal("foreign chain joined routing table")
	}
}
