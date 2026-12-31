//go:build testnet

// The address book in local-only mode.

package discovery

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"galben.org/node/internal/protocol"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

func TestLocalBook(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	key, err := Identity(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	id, err := peer.IDFromPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	key2, err := Identity(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	other, err := peer.IDFromPrivateKey(key2)
	if err != nil {
		t.Fatal(err)
	}
	local := ma.StringCast("/ip4/127.0.0.1/tcp/28444")
	external := ma.StringCast("/ip4/192.0.2.1/tcp/28444")
	dns := ma.StringCast("/dns4/example.invalid/tcp/28444")
	dir := t.TempDir()
	raw, err := json.Marshal([]item{{Info: peer.AddrInfo{ID: id, Addrs: []ma.Multiaddr{local, external, dns}}, Success: time.Now()}, {Info: peer.AddrInfo{ID: other, Addrs: []ma.Multiaddr{external}}, Success: time.Now()}})
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(dir, "peers.json"), raw, 0600); err != nil {
		t.Fatal(err)
	}
	oldSeeds := bootstrap[protocol.TestNetwork]
	bootstrap[protocol.TestNetwork] = []string{external.String() + "/p2p/" + other.String()}
	defer func() { bootstrap[protocol.TestNetwork] = oldSeeds }()
	b, err := OpenWithBootstrap(ctx, h, dir, protocol.NetworkConfig{Mode: protocol.TestNetwork}, 10, true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if b.DHT != nil || len(b.seeds) != 0 || len(b.items) != 1 || len(b.items[id].Info.Addrs) != 1 {
		t.Fatal(b.items, b.DHT)
	}
	b.Remember(peer.AddrInfo{ID: other, Addrs: []ma.Multiaddr{external, dns}})
	if len(b.items) != 1 {
		t.Fatal(b.items)
	}
	b.Remember(peer.AddrInfo{ID: id, Addrs: []ma.Multiaddr{local, external}})
	if err = b.Save(); err != nil {
		t.Fatal(err)
	}
	raw, err = os.ReadFile(filepath.Join(dir, "peers.json"))
	if err != nil {
		t.Fatal(err)
	}
	var saved []item
	if err = json.Unmarshal(raw, &saved); err != nil || len(saved) != 1 || len(saved[0].Info.Addrs) != 1 || !saved[0].Info.Addrs[0].Equal(local) {
		t.Fatal(string(raw), err)
	}
	// Even a non-filtered candidate inserted internally must be discarded before it is marked for dialing.
	delete(b.items, id)
	b.seeds = []peer.AddrInfo{{ID: other, Addrs: []ma.Multiaddr{external, dns}}}
	b.Dial(ctx, h, 1)
	if len(b.items) != 0 || len(h.Peerstore().Addrs(other)) != 0 {
		t.Fatal(b.items)
	}
}
