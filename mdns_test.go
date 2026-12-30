// Announcements and candidates of the local network discovery.

package discovery

import (
	"context"
	"encoding/json"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"galben.org/node/internal/protocol"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
	"github.com/pion/mdns/v2"
)

func TestMDNSValidation(t *testing.T) {
	if err := ValidateMDNS(true, "127.0.0.1", false); err != nil {
		t.Fatal(err)
	}
	for _, address := range []string{"127.0.0.1", "::1"} {
		if err := ValidateMDNS(false, address, true); err == nil {
			t.Fatal("loopback listener accepted", address)
		}
	}
	if err := ValidateMDNS(true, "", true); err == nil {
		t.Fatal("isolated multicast accepted")
	}
	if err := ValidateMDNS(false, "", true); (err == nil) != (protocol.CompiledNetworkMode == protocol.TestNetwork) {
		t.Fatal(err)
	}
}

func TestMDNSAnnouncement(t *testing.T) {
	c := protocol.NetworkConfig{Mode: protocol.TestNetwork, ChainID: [protocol.ChainIDSize]byte{1}, GenesisBlockHash: [64]byte{2}}
	service, key := mdnsNetwork(c)
	for _, other := range []protocol.NetworkConfig{
		{Mode: protocol.ProductionNetwork, ChainID: c.ChainID, GenesisBlockHash: c.GenesisBlockHash},
		{Mode: c.Mode, ChainID: [protocol.ChainIDSize]byte{3}, GenesisBlockHash: c.GenesisBlockHash},
		{Mode: c.Mode, ChainID: c.ChainID, GenesisBlockHash: [64]byte{4}},
	} {
		s, k := mdnsNetwork(other)
		if s == service || k == key {
			t.Fatal("network namespaces collide")
		}
	}
	prefixes := []netip.Prefix{netip.MustParsePrefix("192.168.10.1/24"), netip.MustParsePrefix("fd00:1::1/64")}
	addresses := []ma.Multiaddr{
		ma.StringCast("/ip4/192.168.10.1/tcp/28444"),
		ma.StringCast("/ip6/fd00:1::1/udp/28444/quic-v1"),
		ma.StringCast("/ip4/192.168.10.1/tcp/28444"),
		ma.StringCast("/ip4/192.168.10.2/tcp/28444"),
		ma.StringCast("/ip4/127.0.0.1/tcp/28444"),
		ma.StringCast("/ip4/0.0.0.0/tcp/28444"),
		ma.StringCast("/ip4/192.168.11.1/tcp/28444"),
		ma.StringCast("/ip4/192.168.10.1/tcp/0"),
		ma.StringCast("/ip4/192.168.10.1/tcp/28444/p2p-circuit"),
		ma.StringCast("/dns4/example.local/tcp/28444"),
		ma.StringCast("/ip6/fe80::1/udp/28444/quic-v1"),
	}
	advertised := mdnsAddresses(addresses, prefixes, true)
	if !reflect.DeepEqual(advertised, addresses[:2]) {
		t.Fatal(advertised)
	}
	learned := mdnsAddresses(addresses, prefixes, false)
	want := []ma.Multiaddr{addresses[0], addresses[1], addresses[3]}
	if !reflect.DeepEqual(learned, want) {
		t.Fatal(learned)
	}
	id, self := bootstrapID(t), bootstrapID(t)
	announcement := mdnsAnnouncement(id, advertised, service, key, 28444)
	got, ok := mdnsPeer(announcement, service, key, self, prefixes)
	if !ok || got.ID != id || !reflect.DeepEqual(got.Addrs, advertised) {
		t.Fatal(got, ok)
	}
	if _, ok := mdnsPeer(announcement, service, key, id, prefixes); ok {
		t.Fatal("self accepted")
	}
	if _, ok := mdnsPeer(announcement, service, "different-network", self, prefixes); ok {
		t.Fatal("wrong network accepted")
	}
	if _, ok := mdnsPeer(announcement, "_other._udp", key, self, prefixes); ok {
		t.Fatal("wrong service accepted")
	}
	malformed := announcement
	malformed.Text = append([]mdns.TXTEntry(nil), announcement.Text...)
	malformed.Text[1] = mdns.NewTXTString("peer", "invalid")
	if _, ok := mdnsPeer(malformed, service, key, self, prefixes); ok {
		t.Fatal("invalid identity accepted")
	}
	malformed.Text[1] = announcement.Text[1]
	malformed.Text = append(malformed.Text, mdns.NewTXTString("peer", self.String()))
	if _, ok := mdnsPeer(malformed, service, key, self, prefixes); ok {
		t.Fatal("duplicate TXT key accepted")
	}
	malformed = mdnsAnnouncement(id, addresses[4:], service, key, 28444)
	if _, ok := mdnsPeer(malformed, service, key, self, prefixes); ok {
		t.Fatal("unreachable endpoints accepted")
	}
	malformed = mdnsAnnouncement(id, append(advertised, addresses[4:9]...), service, key, 28444)
	info, ok := mdnsPeer(malformed, service, key, self, prefixes)
	if !ok || !reflect.DeepEqual(info.Addrs, advertised) {
		t.Fatal(info, ok)
	}
}

func TestMDNSBookCandidates(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	h, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	remote, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	defer remote.Close()
	b := &Book{self: h.ID(), path: filepath.Join(t.TempDir(), "peers.json"), limit: 1, items: map[peer.ID]item{}}
	info := peer.AddrInfo{ID: remote.ID(), Addrs: remote.Addrs()}
	// The callback supplies already filtered endpoints; use loopback here to
	// exercise the real dial scheduler independently of LAN availability.
	b.rememberMDNS(peer.AddrInfo{ID: b.self, Addrs: info.Addrs})
	b.rememberMDNS(info)
	b.rememberMDNS(peer.AddrInfo{ID: bootstrapID(t), Addrs: info.Addrs})
	if len(b.items) != 1 || b.items[info.ID].mdns.ID == "" || !b.items[info.ID].Success.IsZero() {
		t.Fatal(b.items)
	}
	b.Dial(ctx, h, 0)
	if len(h.Network().Conns()) != 0 {
		t.Fatal("outbound target ignored")
	}
	b.Dial(ctx, h, 1)
	if len(h.Network().ConnsToPeer(remote.ID())) != 1 {
		t.Fatal("candidate not dialed")
	}
	first := b.items[info.ID]
	b.rememberMDNS(info)
	if first.Failures != 1 || first.Next.IsZero() || first.Next != b.items[info.ID].Next {
		t.Fatal("duplicate reset retry")
	}
	if err := b.Save(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(b.path)
	var saved []item
	if err != nil || json.Unmarshal(raw, &saved) != nil || len(saved) != 0 {
		t.Fatal("unaccepted multicast candidate persisted", string(raw), err)
	}
	b.Remember(info)
	if err := b.Save(); err != nil {
		t.Fatal(err)
	}
	raw, err = os.ReadFile(b.path)
	if err != nil || json.Unmarshal(raw, &saved) != nil || len(saved) != 1 || saved[0].Success.IsZero() || saved[0].mdns.ID != "" {
		t.Fatal("accepted peer not persisted", string(raw), err)
	}
	// An updated announcement may offer a new dial endpoint without
	// rewriting the last accepted endpoint in persistent storage.
	updated := peer.AddrInfo{ID: info.ID, Addrs: []ma.Multiaddr{ma.StringCast("/ip4/192.168.1.1/tcp/28444")}}
	b.rememberMDNS(updated)
	if !reflect.DeepEqual(b.items[info.ID].Info.Addrs, info.Addrs) ||
		!reflect.DeepEqual(b.items[info.ID].mdns.Addrs, updated.Addrs) {
		t.Fatal("announcement replaced accepted endpoint", b.items[info.ID])
	}
	isolated := &Book{localOnly: true, limit: 1, items: map[peer.ID]item{}}
	isolated.rememberMDNS(info)
	if len(isolated.items) != 0 {
		t.Fatal("isolated book accepted multicast")
	}
}

type testMDNSConnection struct {
	handler func(mdns.ServiceEvent)
	closes  int
}

func (c *testMDNSConnection) OnServiceDiscovered(handler func(mdns.ServiceEvent)) {
	c.handler = handler
}

func (c *testMDNSConnection) Close() error {
	c.closes++
	return nil
}

func TestMDNSClose(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	conn := &testMDNSConnection{handler: func(mdns.ServiceEvent) {}}
	m := &mdnsDiscovery{conn: conn, cancel: cancel}
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := m.Close(); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if ctx.Err() == nil || conn.handler != nil || conn.closes != 1 {
		t.Fatal("multicast service not stopped")
	}
}
