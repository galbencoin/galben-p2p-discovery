package discovery

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"time"

	"galben.org/node/internal/protocol"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
	"github.com/pion/logging"
	"github.com/pion/mdns/v2"
	"golang.org/x/net/ipv4"
	"golang.org/x/net/ipv6"
)

// mdnsAddressLimit is the maximum number of addresses in an announcement.
const mdnsAddressLimit = 8

// ValidateMDNS does not open sockets. The DNS-SD backend does not guarantee
// loopback-only sockets, so isolated testnet must use explicit bootstrap.
func ValidateMDNS(localOnly bool, listenAddress string, enabled bool) error {
	if !enabled {
		return nil
	}
	if protocol.CompiledNetworkMode != protocol.TestNetwork {
		return errors.New("P2P mDNS is available only in testnet")
	}
	if localOnly {
		return errors.New("P2P mDNS is incompatible with local-only mode")
	}
	if ip, err := netip.ParseAddr(listenAddress); err == nil && ip.IsLoopback() {
		return errors.New("P2P mDNS requires a non-loopback listen address")
	}
	return nil
}

// The service label is bounded by DNS-SD's 15-character service name limit.
// The full fingerprint in TXT prevents accepting a short-label collision.
func mdnsNetwork(c protocol.NetworkConfig) (string, string) {
	hash := sha256.Sum256([]byte(fmt.Sprintf("galben/mdns/%d/%x/%x", c.Mode, c.ChainID, c.GenesisBlockHash)))
	key := fmt.Sprintf("%x", hash)
	return "_galben-" + key[:8] + "._udp", key
}

// mdnsInterfaces returns the active multicast interfaces and their networks.
// It skips loopback.
func mdnsInterfaces() ([]net.Interface, []netip.Prefix, error) {
	ifaces, err := net.Interfaces()
	if err != nil {
		return nil, nil, err
	}
	var selected []net.Interface
	var prefixes []netip.Prefix
	for _, iface := range ifaces {
		if iface.Flags&(net.FlagUp|net.FlagMulticast) != net.FlagUp|net.FlagMulticast || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		addrs, err := iface.Addrs()
		if err != nil {
			return nil, nil, err
		}
		before := len(prefixes)
		for _, addr := range addrs {
			prefix, err := netip.ParsePrefix(addr.String())
			if err == nil && mdnsIP(prefix.Addr()) {
				prefixes = append(prefixes, prefix)
			}
		}
		if len(prefixes) > before {
			selected = append(selected, iface)
		}
	}
	return selected, prefixes, nil
}

// mdnsIP reports whether an address can be used in a local announcement.
func mdnsIP(ip netip.Addr) bool {
	return ip.IsGlobalUnicast() && !ip.Is4In6() && ip.Zone() == ""
}

// Only directly reachable literal TCP/QUIC endpoints can be advertised or
// learned from multicast. For advertisements require an assigned local IP,
// not merely a host on the same subnet.
func mdnsAddresses(addrs []ma.Multiaddr, prefixes []netip.Prefix, advertise bool) []ma.Multiaddr {
	var out []ma.Multiaddr
	seen := make(map[string]bool)
	for _, addr := range addrs {
		if !bootstrapEndpoint(addr) {
			continue
		}
		proto := addr.Protocols()[0].Code
		if proto != ma.P_IP4 && proto != ma.P_IP6 {
			continue
		}
		value, _ := addr.ValueForProtocol(proto)
		ip, err := netip.ParseAddr(value)
		if err != nil || !mdnsIP(ip) {
			continue
		}
		for _, prefix := range prefixes {
			// Announce only our own addresses. Accept those in a local
			// subnet.
			if advertise && ip != prefix.Addr() || !advertise && !prefix.Contains(ip) {
				continue
			}
			key := string(addr.Bytes())
			if !seen[key] {
				seen[key] = true
				out = append(out, addr)
			}
			break
		}
		if len(out) >= mdnsAddressLimit {
			break
		}
	}
	return out
}

// mdnsAnnouncement builds the service record of this node.
func mdnsAnnouncement(id peer.ID, addrs []ma.Multiaddr, service, key string, port int) mdns.ServiceInstance {
	hash := sha256.Sum256([]byte(id))
	instance := fmt.Sprintf("%x", hash[:16])
	text := []mdns.TXTEntry{mdns.NewTXTString("network", key), mdns.NewTXTString("peer", id.String())}
	for i, addr := range addrs {
		text = append(text, mdns.NewTXTString("addr"+strconv.Itoa(i), addr.String()))
	}
	return mdns.ServiceInstance{Instance: instance, Service: service, Domain: "local",
		Host: "galben-" + instance + ".local.", Port: uint16(port), Text: text}
}

// mdnsPeer extracts a peer from an untrusted announcement. It returns false
// if the announcement belongs to another network or has no usable address.
func mdnsPeer(s mdns.ServiceInstance, service, key string, self peer.ID, prefixes []netip.Prefix) (peer.AddrInfo, bool) {
	if !strings.EqualFold(s.Service, service) || !strings.EqualFold(s.Domain, "local") || s.Port == 0 ||
		len(s.Text) > mdnsAddressLimit+2 {
		return peer.AddrInfo{}, false
	}
	values := make(map[string]string, len(s.Text))
	for _, entry := range s.Text {
		name := strings.ToLower(entry.Key)
		if _, exists := values[name]; exists || len(entry.Value) > 255 {
			return peer.AddrInfo{}, false
		}
		values[name] = string(entry.Value)
	}
	// The fingerprint must match completely.
	if values["network"] != key {
		return peer.AddrInfo{}, false
	}
	id, err := peer.Decode(values["peer"])
	if err != nil || id == self {
		return peer.AddrInfo{}, false
	}
	var addrs []ma.Multiaddr
	for i := range mdnsAddressLimit {
		if addr, err := ma.NewMultiaddr(values["addr"+strconv.Itoa(i)]); err == nil {
			addrs = append(addrs, addr)
		}
	}
	addrs = mdnsAddresses(addrs, prefixes, false)
	return peer.AddrInfo{ID: id, Addrs: addrs}, len(addrs) != 0
}

// Queue an untrusted candidate, not a successful peer. The normal Book dial
// loop enforces connection limits, backoff and the protocol status exchange.
func (b *Book) rememberMDNS(info peer.AddrInfo) {
	if b.localOnly || info.ID == b.self || len(info.Addrs) == 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	v, exists := b.items[info.ID]
	if b.explicit[info.ID] {
		return
	}
	if !exists {
		b.trim()
		if len(b.items) >= b.limit {
			return
		}
		v = b.retries[info.ID]
		delete(b.retries, info.ID)
	}
	if v.mdns.ID == "" {
		b.log().Debug("[p2p-discovery] mDNS candidate found", "peer_id", info.ID.String(), "address_count", len(info.Addrs))
	}
	v.mdns = info
	v.mdnsSeen = time.Now()
	b.items[info.ID] = v
}

// mdnsConnection is the part of the mDNS server that discovery needs. Tests
// replace it.
type mdnsConnection interface {
	io.Closer
	OnServiceDiscovered(func(mdns.ServiceEvent))
}

// mdnsDiscovery is a running mDNS service. Close stops it.
type mdnsDiscovery struct {
	conn   mdnsConnection
	cancel context.CancelFunc
	once   sync.Once
	wg     sync.WaitGroup
	mu     sync.Mutex
	err    error
}

// StartMDNS must run after the host has opened its listeners. No multicast
// socket is created unless the caller explicitly enables this service.
func (b *Book) StartMDNS(parent context.Context, h host.Host, c protocol.NetworkConfig, port int) (io.Closer, error) {
	if c.Mode != protocol.TestNetwork {
		return nil, errors.New("P2P mDNS is available only in testnet")
	}
	if err := ValidateMDNS(b.localOnly, "", true); err != nil {
		return nil, err
	}
	if err := parent.Err(); err != nil {
		return nil, err
	}
	if port <= 0 || port > 65535 {
		return nil, errors.New("invalid P2P mDNS port")
	}
	ifaces, prefixes, err := mdnsInterfaces()
	if err != nil || len(ifaces) == 0 {
		return nil, errors.New("P2P mDNS requires a usable multicast interface and a LAN listen address")
	}
	addrs, err := h.Network().InterfaceListenAddresses()
	if err != nil {
		return nil, errors.New("P2P mDNS requires a usable multicast interface and a LAN listen address")
	}
	addrs = mdnsAddresses(addrs, prefixes, true)
	if len(addrs) == 0 {
		return nil, errors.New("P2P mDNS requires a usable multicast interface and a LAN listen address")
	}
	service, key := mdnsNetwork(c)
	announcement := mdnsAnnouncement(h.ID(), addrs, service, key, port)
	conn, err := openMDNS(ifaces, prefixes, announcement)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(parent)
	m := &mdnsDiscovery{conn: conn, cancel: cancel}
	// Closing takes the same lock, so no callback runs afterwards.
	conn.OnServiceDiscovered(func(event mdns.ServiceEvent) {
		m.mu.Lock()
		defer m.mu.Unlock()
		if ctx.Err() == nil {
			if info, ok := mdnsPeer(event.Instance, service, key, h.ID(), prefixes); ok {
				b.rememberMDNS(info)
			}
		}
	})
	if err := m.browse(ctx, func(session context.Context) error {
		err := conn.Browse(session, service)
		if err != nil {
			b.log().Debug("[p2p-discovery] mDNS query failed")
		}
		return err
	}, 30*time.Second); err != nil {
		return nil, errors.Join(errors.New("P2P mDNS could not start multicast discovery"), m.Close())
	}
	b.log().Debug("[p2p-discovery] mDNS announcement started", "interfaces", len(ifaces), "address_count", len(addrs))
	return m, nil
}

// Pion suppresses unchanged announcements for the lifetime of a browse session.
// Renew the query, never the candidate itself, until another response arrives.
func (m *mdnsDiscovery) browse(ctx context.Context, start func(context.Context) error, interval time.Duration) error {
	session, stop := context.WithCancel(ctx)
	if err := start(session); err != nil {
		stop()
		return err
	}
	m.wg.Go(func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		defer func() { stop() }()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				next, cancel := context.WithCancel(ctx)
				if err := start(next); err != nil {
					cancel()
					continue
				}
				stop()
				stop = cancel
			}
		}
	})
	return nil
}

// openMDNS opens the multicast sockets of each address family in use and
// starts the server. On error, it closes everything it has opened.
func openMDNS(ifaces []net.Interface, prefixes []netip.Prefix, announcement mdns.ServiceInstance) (*mdns.Conn, error) {
	var has4, has6 bool
	for _, prefix := range prefixes {
		has4 = has4 || prefix.Addr().Is4()
		has6 = has6 || prefix.Addr().Is6()
	}
	var v4 *ipv4.PacketConn
	var v6 *ipv6.PacketConn
	ok := false
	defer func() {
		if !ok {
			if v4 != nil {
				v4.Close()
			}
			if v6 != nil {
				v6.Close()
			}
		}
	}()
	failed := errors.New("P2P mDNS could not start multicast discovery")
	if has4 {
		sock, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(224, 0, 0, 251), Port: 5353})
		if err != nil {
			return nil, failed
		}
		v4 = ipv4.NewPacketConn(sock)
		if v4.SetMulticastLoopback(true) != nil || v4.SetMulticastTTL(255) != nil {
			return nil, failed
		}
	}
	if has6 {
		sock, err := net.ListenUDP("udp6", &net.UDPAddr{IP: net.ParseIP("ff02::fb"), Port: 5353})
		if err != nil {
			return nil, failed
		}
		v6 = ipv6.NewPacketConn(sock)
		if v6.SetMulticastLoopback(true) != nil || v6.SetMulticastHopLimit(255) != nil {
			return nil, failed
		}
	}
	// Keep dependency output out of stdout and avoid raw untrusted TXT logs.
	logger := &logging.DefaultLoggerFactory{DefaultLogLevel: logging.LogLevelDisabled, Writer: io.Discard}
	conn, err := mdns.NewServer(v4, v6, mdns.WithInterfaces(ifaces...), mdns.WithService(announcement),
		mdns.WithLocalNames(strings.TrimSuffix(announcement.Host, ".")), mdns.WithLoggerFactory(logger),
		mdns.WithQueryInterval(5*time.Second))
	if err != nil {
		return nil, failed
	}
	ok = true
	return conn, nil
}

// Close stops the discovery and releases its sockets. It can be called again.
func (m *mdnsDiscovery) Close() error {
	m.once.Do(func() {
		m.cancel()
		m.wg.Wait()
		m.conn.OnServiceDiscovered(nil)
		m.mu.Lock()
		m.mu.Unlock()
		m.err = m.conn.Close()
	})
	return m.err
}
