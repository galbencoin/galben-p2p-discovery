// Package discovery finds peers and remembers the ones that worked. It
// provides candidates and dials them, while the service checks their status.
package discovery

import (
	"fmt"
	"net/netip"
	"strconv"

	"galben.org/node/internal/p2p/peers"
	"galben.org/node/internal/protocol"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

// NormalizeBootstrap validates explicit testnet seeds without resolving DNS,
// opening sockets or creating data. Duplicate endpoints are canonicalized.
func NormalizeBootstrap(addresses []string, localOnly bool, limit int) ([]string, error) {
	infos, err := parseBootstrap(addresses, localOnly, limit)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(addresses))
	for _, info := range infos {
		addrs, err := peer.AddrInfoToP2pAddrs(&info)
		if err != nil {
			return nil, fmt.Errorf("invalid P2P bootstrap peer ID")
		}
		for _, addr := range addrs {
			out = append(out, addr.String())
		}
	}
	return out, nil
}

// parseBootstrap parses and checks explicit addresses, grouped by peer.
func parseBootstrap(addresses []string, localOnly bool, limit int) ([]peer.AddrInfo, error) {
	if len(addresses) == 0 {
		return nil, nil
	}
	if protocol.CompiledNetworkMode != protocol.TestNetwork {
		return nil, fmt.Errorf("explicit P2P bootstrap is available only in testnet")
	}
	var infos []peer.AddrInfo
	for _, address := range addresses {
		info, err := peer.AddrInfoFromString(address)
		if err != nil || len(info.Addrs) != 1 {
			return nil, fmt.Errorf("P2P bootstrap requires a transport multiaddress and peer ID")
		}
		addr := info.Addrs[0]
		if localOnly && !peers.LoopbackAddress(addr) {
			return nil, fmt.Errorf("local-only P2P bootstrap requires a literal loopback address")
		}
		if !bootstrapEndpoint(addr) {
			return nil, fmt.Errorf("invalid P2P bootstrap TCP or QUIC endpoint")
		}
		infos = append(infos, *info)
	}
	infos = mergePeerInfos(infos)
	if len(infos) > limit {
		return nil, fmt.Errorf("P2P bootstrap exceeds the known peer limit")
	}
	return infos, nil
}

// Match the transports enabled by the service. DNS is permitted outside
// local-only mode, but relay addresses and DNSADDR indirection are not.
func bootstrapEndpoint(addr ma.Multiaddr) bool {
	p := addr.Protocols()
	if len(p) < 2 {
		return false
	}
	switch p[0].Code {
	case ma.P_IP4, ma.P_IP6:
		value, err := addr.ValueForProtocol(p[0].Code)
		ip, parseErr := netip.ParseAddr(value)
		if err != nil || parseErr != nil || ip.Is4In6() || ip.Is4() != (p[0].Code == ma.P_IP4) ||
			ip.IsUnspecified() || ip.IsMulticast() {
			return false
		}
	// Names are resolved when dialing.
	case ma.P_DNS, ma.P_DNS4, ma.P_DNS6:
	default:
		return false
	}
	// Accept only TCP or QUIC v1, without any other component.
	if !(len(p) == 2 && p[1].Code == ma.P_TCP ||
		len(p) == 3 && p[1].Code == ma.P_UDP && p[2].Code == ma.P_QUIC_V1) {
		return false
	}
	value, err := addr.ValueForProtocol(p[1].Code)
	port, parseErr := strconv.Atoi(value)
	return err == nil && parseErr == nil && port > 0 && port <= 65535
}

// Preserve candidate priority and merge addresses for the same peer, so its
// retry budget applies once even if remembered, configured and discovered.
func mergePeerInfos(groups ...[]peer.AddrInfo) []peer.AddrInfo {
	var out []peer.AddrInfo
	index := make(map[peer.ID]int)
	seen := make(map[peer.ID]map[string]bool)
	for _, group := range groups {
		for _, info := range group {
			i, exists := index[info.ID]
			if !exists {
				i = len(out)
				index[info.ID] = i
				seen[info.ID] = make(map[string]bool)
				out = append(out, peer.AddrInfo{ID: info.ID})
			}
			for _, addr := range info.Addrs {
				key := string(addr.Bytes())
				if !seen[info.ID][key] {
					seen[info.ID][key] = true
					out[i].Addrs = append(out[i].Addrs, addr)
				}
			}
		}
	}
	return out
}
