# galben-p2p-discovery

Handles peer discovery and address persistence for the Galben network.

This repository is an internal Go module of the Galben node (`galben.org/node/internal/p2p/discovery`).

## Features

- Persistent libp2p identity
- Peer address book and persistence
- Peer discovery through bootstrap peers, a Kademlia DHT and optional LAN multicast
- Peer dialing with retries

## Files

Both files are stored in the network data directory.

| File | Content |
| --- | --- |
| `peer.key` | Ed25519 private key of the node. `Identity` creates it once and never replaces an existing file, even if it is damaged. |
| `peers.json` | Addresses of peers that have completed the status exchange |

Protect `peer.key` as a private key. It identifies the node on the network and does not sign blocks or transactions.

When loading `peers.json`, the book skips invalid entries and keeps the most recent successful peers up to the configured limit, starting with those that this node dialed. If the file cannot be decoded as an array, the node moves it to `peers.json.corrupt` and starts with an empty book. Read errors and failures to preserve the damaged file stop startup. The next recovery may replace the previous backup.

## Peer sources

| Source | Availability |
| --- | --- |
| Remembered peers | Always. Entries expire 30 days after the last successful status exchange. |
| Integrated bootstrap peers | Defined in `book.go`. Both lists are currently empty. |
| Explicit bootstrap peers | Testnet only, passed to `OpenWithBootstrap` |
| Kademlia DHT | Always, except in local-only mode. Its protocol prefix includes the chain ID. |
| mDNS | Testnet only, disabled unless the caller starts it with `StartMDNS` |

`NormalizeBootstrap` checks explicit addresses without resolving names or opening sockets. It accepts direct IP or DNS endpoints with TCP or QUIC v1 and requires a peer ID. Local-only mode accepts only literal loopback addresses.

mDNS requires a non-loopback multicast interface and a LAN listen address. It is not compatible with local-only mode. Announcements include a network fingerprint, the peer ID and up to eight local addresses. A discovered peer is only a candidate until it completes the status exchange.

The DHT uses `ModeAutoServer` and serves queries while reachability is unknown. A node still needs an initial connection to join the network. Once its routing table has entries, `Book.Dial` performs at most one lookup per minute.

The mDNS browser renews its query session every 30 seconds so that unchanged announcements can be discovered again. Candidate addresses expire one hour after the last validated announcement. Connection attempts never extend that deadline.

## Dialing

`Book.Dial` interleaves remembered peers that this node has dialed (most recent first), bootstrap peers, mDNS candidates, DHT results and remembered peers that only connected to this node. Within each source, peers with fewer failed attempts go first. Each round tries each peer at most once, with up to eight concurrent attempts and a ten-second timeout per attempt. A round starts no new attempts after 20 seconds, so later rounds can pick up due retries and new candidates. Pending attempts count against the outbound target. Failed peers are retried after 5 seconds. The delay doubles up to 30 minutes, with a random reduction of up to 20%.

Pending retries for previously accepted peers survive restarts, for at most 30 minutes after the book is opened. Explicit bootstrap peers are the exception: they are tried immediately after a restart.

`Book.Remember` records a peer after a successful status exchange, with at most eight addresses. The service places an active outbound endpoint first when available. The book also records whether this node has dialed the peer, because inbound peers choose the addresses they announce. When the book is full, peers that were never dialed are removed first, and then the oldest ones. `Book.Save` syncs a private temporary file before replacing `peers.json`, then syncs the directory, except on Windows.

## Flow

```text
startup:  Identity -> OpenWithBootstrap -> load peers.json -> join the DHT
search:   Dial -> candidates from every source -> reserve -> connect
success:  status exchange in the service -> Remember -> Save
failure:  next retry after 5 s, 10 s, 20 s... up to 30 min
```

Discovery only finds candidates. A peer counts as accepted when `galben-p2p-service` completes the status exchange with it.

## Ports and adapters

| Port | Direction | Adapter |
| --- | --- | --- |
| `host.Host` from libp2p | Input | Created by `galben-p2p-transport`. `Dial` connects through it, so the guard applies its limits. |
| Kademlia DHT | Outbound | `go-libp2p-kad-dht` with the protocol prefix `/galben/<chain>/kad` |
| `mdnsConnection` | Internal | `pion/mdns` server. Tests use a simulated one. |
| File system | Outbound | `peer.key` and `peers.json` in the network data directory |
| `*slog.Logger` in `OpenWithBootstrap` | Outbound, optional | `[p2p-discovery]` messages about the peer book and dialing, without addresses |

`galben-p2p-service` is the only consumer.

### Network ports

| Port | Protocol | Use |
| --- | --- | --- |
| Port of the host (28444 by default) | TCP and UDP | Outbound dialing and DHT. This module does not open it. |
| 5353 | UDP multicast (`224.0.0.251` and `ff02::fb`) | mDNS, only in testnet and only when enabled |

## Example

```go
package discovery_test

import (
	"context"
	"errors"

	"galben.org/node/internal/p2p/discovery"
	"galben.org/node/internal/protocol"
	"github.com/libp2p/go-libp2p/core/host"
)

// connect loads the known peers and opens up to eight outbound connections.
func connect(ctx context.Context, h host.Host, dir string, net protocol.NetworkConfig) (err error) {
	book, err := discovery.OpenWithBootstrap(ctx, h, dir, net, 5000, false, nil, nil)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, book.Save(), book.DHT.Close()) }()
	book.Dial(ctx, h, 8)
	return nil
}
```

The host must use the key returned by `discovery.Identity(dir)` to keep the same peer ID after a restart. An explicit bootstrap address has this form:

```text
/ip4/192.0.2.10/udp/28444/quic-v1/p2p/<peer ID>
```

## Requirements

- Go 1.27.4 or later, as specified in `go.mod`.
- The Galben module versions pinned in `go.mod`, from the module cache or a configured proxy. To work on several modules together, add their sibling checkouts to a local Go workspace.
- The libp2p, multiaddr, mDNS and `golang.org/x/net` modules pinned in `go.mod`.

## Build

This is a library, so `go build` only checks that it compiles. Build it once for each profile:

```sh
go build ./...
go build -tags=testnet ./...
```

## Testing

Run both build profiles from this repository directory:

```sh
go test ./...
go test -tags=testnet ./...
```

The testnet profile adds the local-only address book tests.

## License

Released into the public domain under the Unlicense. See [LICENSE](LICENSE) for details.
