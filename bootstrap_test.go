// Validation, merging and retries of explicit seeds.

package discovery

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"galben.org/node/internal/protocol"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

func bootstrapID(t *testing.T) peer.ID {
	t.Helper()
	k, err := Identity(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	id, err := peer.IDFromPrivateKey(k)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func TestBootstrapValidation(t *testing.T) {
	id, other := bootstrapID(t), bootstrapID(t)
	suffix := "/p2p/" + id.String()
	tcp := "/ip4/127.0.0.1/tcp/28444" + suffix
	quic := "/ip6/::1/udp/28444/quic-v1" + suffix
	if protocol.CompiledNetworkMode != protocol.TestNetwork {
		if _, err := NormalizeBootstrap([]string{tcp}, false, 10); err == nil {
			t.Fatal("explicit mainnet seed accepted")
		}
		if got, err := NormalizeBootstrap(nil, false, 10); err != nil || len(got) != 0 {
			t.Fatal(got, err)
		}
		return
	}
	got, err := NormalizeBootstrap([]string{tcp, tcp, quic}, true, 1)
	if err != nil || !reflect.DeepEqual(got, []string{tcp, quic}) {
		t.Fatal(got, err)
	}
	for _, address := range []string{
		"", "invalid", suffix, "/ip4/127.0.0.1/tcp/28444",
		"/ip4/127.0.0.1/tcp/0" + suffix,
		"/ip4/127.0.0.1/udp/28444" + suffix,
		"/ip4/127.0.0.1/tcp/28444/p2p/not-a-peer",
		"/ip4/127.0.0.1/tcp/28444/p2p-circuit" + suffix,
		"/ip4/0.0.0.0/tcp/28444" + suffix,
		"/ip6/::/udp/28444/quic-v1" + suffix,
	} {
		if _, err := NormalizeBootstrap([]string{address}, false, 10); err == nil {
			t.Fatal("invalid endpoint accepted", address)
		}
	}
	for _, address := range []string{
		"/ip4/192.0.2.1/tcp/28444" + suffix,
		"/ip6/2001:db8::1/udp/28444/quic-v1" + suffix,
		"/dns4/example.invalid/tcp/28444" + suffix,
	} {
		if _, err := NormalizeBootstrap([]string{address}, true, 10); err == nil {
			t.Fatal("external endpoint accepted locally", address)
		}
		if _, err := NormalizeBootstrap([]string{address}, false, 10); err != nil {
			t.Fatal("valid ordinary testnet endpoint rejected", err)
		}
	}
	if _, err := NormalizeBootstrap([]string{tcp, "/ip4/127.0.0.1/tcp/28445/p2p/" + other.String()}, true, 1); err == nil {
		t.Fatal("known peer limit ignored")
	}
}

func TestMergeBootstrapCandidates(t *testing.T) {
	id, other := bootstrapID(t), bootstrapID(t)
	a := ma.StringCast("/ip4/127.0.0.1/tcp/28444")
	b := ma.StringCast("/ip4/127.0.0.1/udp/28444/quic-v1")
	got := mergePeerInfos([]peer.AddrInfo{{ID: id, Addrs: []ma.Multiaddr{a}}}, []peer.AddrInfo{
		{ID: other, Addrs: []ma.Multiaddr{a}}, {ID: id, Addrs: []ma.Multiaddr{a, b}},
	})
	if len(got) != 2 || got[0].ID != id || len(got[0].Addrs) != 2 || !got[0].Addrs[0].Equal(a) ||
		!got[0].Addrs[1].Equal(b) || got[1].ID != other {
		t.Fatal(got)
	}
}

func TestExplicitSeedRetryAndSelf(t *testing.T) {
	if protocol.CompiledNetworkMode != protocol.TestNetwork {
		t.Skip("testnet only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	h, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	id := bootstrapID(t)
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	seed := fmt.Sprintf("/ip4/127.0.0.1/tcp/%d/p2p/%s", port, id.String())
	self := fmt.Sprintf("/ip4/127.0.0.1/tcp/%d/p2p/%s", port, h.ID().String())
	book, err := OpenWithBootstrap(ctx, h, t.TempDir(), protocol.NetworkConfig{Mode: protocol.TestNetwork}, 2, true, nil, []string{seed, self, seed})
	if err != nil {
		t.Fatal(err)
	}
	if book.DHT != nil || len(book.seeds) != 1 || book.seeds[0].ID != id {
		t.Fatal(book.seeds, book.DHT)
	}
	book.Dial(ctx, h, 1)
	first := book.retries[id]
	if first.Failures != 1 || first.Next.IsZero() || !first.Success.IsZero() {
		t.Fatal(first)
	}
	book.Dial(ctx, h, 1)
	if retry := book.retries[id]; retry.Failures != 1 || !retry.Next.Equal(first.Next) {
		t.Fatal("retry occurred before deadline", retry)
	}
	if _, ok := book.retries[h.ID()]; ok {
		t.Fatal("self marked as candidate")
	}
	// A full peer book must not evict a configured seed's retry state.
	for range 3 {
		book.Remember(peer.AddrInfo{ID: bootstrapID(t), Addrs: []ma.Multiaddr{ma.StringCast("/ip4/127.0.0.1/tcp/28445")}})
	}
	if retry := book.retries[id]; retry.Failures != 1 || !retry.Next.Equal(first.Next) || len(book.items) > book.limit {
		t.Fatal(book.items)
	}
	if err := book.Save(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenWithBootstrap(ctx, h, filepath.Dir(book.path), protocol.NetworkConfig{Mode: protocol.TestNetwork}, 2, true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := reopened.items[id]; ok {
		t.Fatal("unaccepted seed persisted as successful")
	}
}

func TestFailedSeedPreservesRememberedAddress(t *testing.T) {
	if protocol.CompiledNetworkMode != protocol.TestNetwork {
		t.Skip("testnet only")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	h, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	id := bootstrapID(t)
	first, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	second, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		first.Close()
		t.Fatal(err)
	}
	old := ma.StringCast(fmt.Sprintf("/ip4/127.0.0.1/tcp/%d", first.Addr().(*net.TCPAddr).Port))
	seed := fmt.Sprintf("/ip4/127.0.0.1/tcp/%d/p2p/%s", second.Addr().(*net.TCPAddr).Port, id.String())
	first.Close()
	second.Close()
	book, err := OpenWithBootstrap(ctx, h, t.TempDir(), protocol.NetworkConfig{Mode: protocol.TestNetwork}, 2, true, nil, []string{seed})
	if err != nil {
		t.Fatal(err)
	}
	book.Remember(peer.AddrInfo{ID: id, Addrs: []ma.Multiaddr{old}})
	book.Dial(ctx, h, 1)
	item := book.items[id]
	if item.Failures != 1 || item.Success.IsZero() || len(item.Info.Addrs) != 1 || !item.Info.Addrs[0].Equal(old) {
		t.Fatal(item)
	}
}
