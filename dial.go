package discovery

import (
	"context"
	"fmt"
	rng "math/rand/v2"
	"sort"
	"time"

	"galben.org/node/internal/p2p/peers"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
)

// lookup asks the DHT for peers close to a random key, at most once per
// minute.
func (b *Book) lookup(ctx context.Context, h host.Host) []peer.AddrInfo {
	if b.DHT == nil || b.DHT.RoutingTable().Size() == 0 || time.Since(b.lastQuery) < time.Minute {
		return nil
	}
	b.lastQuery = time.Now()
	t, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ids, _ := b.DHT.GetClosestPeers(t, fmt.Sprint(rng.Uint64()))
	var result []peer.AddrInfo
	for _, id := range ids {
		result = append(result, h.Peerstore().PeerInfo(id))
	}
	b.log().Debug("[p2p-discovery] DHT lookup completed", "peers", len(result), "routing_table", b.DHT.RoutingTable().Size(), "duration", time.Since(b.lastQuery).Round(time.Millisecond))
	return result
}

// Interleave sources and put the least failed peers of each source first, so
// that repeated failures cannot fill every round. Peers that only connected to
// this node are a separate source, so they cannot crowd out the dialed ones.
// Read expiring addresses again at reservation time.
func (b *Book) candidates(routed []peer.AddrInfo) []peer.AddrInfo {
	b.mu.Lock()
	b.trim()
	var remembered, inbound, discovered []peer.AddrInfo
	for id, v := range b.items {
		if v.Dialed {
			remembered = append(remembered, peer.AddrInfo{ID: id})
		} else if !v.Success.IsZero() {
			inbound = append(inbound, peer.AddrInfo{ID: id})
		}
		if v.mdns.ID != "" {
			discovered = append(discovered, peer.AddrInfo{ID: id})
		}
	}
	for _, group := range [][]peer.AddrInfo{remembered, inbound} {
		sort.Slice(group, func(i, j int) bool { return b.items[group[i].ID].Success.After(b.items[group[j].ID].Success) })
	}
	// Retry data is stored in one of two maps, depending on the peer.
	failures := func(id peer.ID) int {
		if v, known := b.items[id]; known {
			return v.Failures
		}
		return b.retries[id].Failures
	}
	groups := [][]peer.AddrInfo{remembered, append([]peer.AddrInfo(nil), b.seeds...), discovered, routed, inbound}
	for _, group := range groups {
		sort.SliceStable(group, func(i, j int) bool { return failures(group[i].ID) < failures(group[j].ID) })
	}
	b.mu.Unlock()
	var list []peer.AddrInfo
	for i := range max(len(remembered), len(b.seeds), len(discovered), len(routed), len(inbound)) {
		for _, group := range groups {
			if i < len(group) {
				list = append(list, group[i])
			}
		}
	}
	return mergePeerInfos(list)
}

// reserve decides whether a peer can be dialed now, joins its known addresses
// and schedules the next retry before the attempt.
func (b *Book) reserve(a peer.AddrInfo) (peer.AddrInfo, item, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	v, known := b.items[a.ID]
	if !known {
		v = b.retries[a.ID]
		// Reserve separate capacity for configured seeds even during DHT churn.
		if v.Attempt.IsZero() && !b.explicit[a.ID] && len(b.retries) >= max(256, b.limit) {
			return a, v, false
		}
	}
	if now.Before(v.Next) {
		return a, v, false
	}
	// Use only the addresses that have not expired.
	if now.Sub(v.Success) < peerLifetime {
		a = mergePeerInfos([]peer.AddrInfo{v.Info, a})[0]
	}
	if now.Sub(v.mdnsSeen) < time.Hour {
		a = mergePeerInfos([]peer.AddrInfo{a, v.mdns})[0]
	}
	if b.localOnly {
		a.Addrs = peers.LoopbackAddresses(a.Addrs)
		if len(a.Addrs) == 0 {
			return a, v, false
		}
	}
	if len(a.Addrs) == 0 {
		return a, v, false
	}
	v.Attempt = now
	if v.Failures < int(^uint(0)>>1) {
		v.Failures++
	}
	// The delay starts at 5 seconds and doubles up to 30 minutes. The random
	// part prevents nodes from retrying at the same time.
	delay := min(1800, 5<<min(v.Failures-1, 9))
	v.Next = now.Add(time.Duration(float64(delay) * (0.8 + 0.2*rng.Float64()) * float64(time.Second)))
	if known {
		b.items[a.ID] = v
	} else {
		if b.retries == nil {
			b.retries = make(map[peer.ID]item)
		}
		b.retries[a.ID] = v
	}
	return a, v, true
}

// Dial opens outbound connections until there are target of them. If another
// round is active, it returns immediately.
func (b *Book) Dial(ctx context.Context, h host.Host, target int) {
	if !b.dialMu.TryLock() {
		return
	}
	defer b.dialMu.Unlock()
	outbound := func() int {
		n := 0
		for _, c := range h.Network().Conns() {
			if c.Stat().Direction == network.DirOutbound {
				n++
			}
		}
		return n
	}
	out := outbound()
	if ctx.Err() != nil || out >= target {
		return
	}
	list := b.candidates(b.lookup(ctx, h))
	const parallel = 8
	results := make(chan bool, parallel)
	pending := 0
	// Unresponsive peers must not hold back due retries and new candidates.
	start := time.Now()
	candidates, attempted, before := len(list), 0, out
	defer func() {
		// A round without due candidates repeats every few seconds.
		if attempted != 0 {
			b.log().Debug("[p2p-discovery] Dial round completed", "candidates", candidates, "attempted", attempted, "connected", out-before, "outbound", out, "target", target, "duration", time.Since(start).Round(time.Millisecond))
		}
	}()
	for len(list) > 0 || pending > 0 {
		for len(list) > 0 && pending < parallel && out+pending < target && ctx.Err() == nil && time.Since(start) < 20*time.Second {
			a := list[0]
			list = list[1:]
			if a.ID == h.ID() || h.Network().Connectedness(a.ID) == network.Connected {
				continue
			}
			if outbound() >= target {
				list = nil
				break
			}
			a, v, ok := b.reserve(a)
			if !ok {
				continue
			}
			pending++
			attempted++
			go func() {
				t, cancel := context.WithTimeout(ctx, 10*time.Second)
				err := h.Connect(t, a)
				cancel()
				if err != nil && b.logger != nil && ctx.Err() == nil {
					b.logger.Debug("[p2p-discovery] Peer dial failed; retry scheduled", "peer_id", a.ID.String(), "attempt", v.Failures, "next_retry", v.Next.UTC())
				} else if err == nil {
					b.log().Debug("[p2p-discovery] Peer dialed", "peer_id", a.ID.String(), "attempt", v.Failures)
				}
				results <- err == nil
			}()
		}
		if pending == 0 {
			return
		}
		if <-results {
			out++
		}
		pending--
	}
}
