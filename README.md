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

## Dialing

`Book.Dial` tries remembered peers first, then bootstrap peers, mDNS candidates and DHT results, until it reaches the requested number of outbound connections. Failed peers are retried after 5 seconds. The delay doubles up to 30 minutes, with a random reduction of up to 20%.

`Book.Remember` records a peer after a successful status exchange, with at most eight addresses. `Book.Save` replaces `peers.json` through a temporary file.

## Requirements

- Go 1.27.4 or later, as specified in `go.mod`.
- The Galben module versions pinned in `go.mod`, from the module cache or a configured proxy. To work on several modules together, add their sibling checkouts to a local Go workspace.
- The libp2p, multiaddr, mDNS and `golang.org/x/net` modules pinned in `go.mod`.

## Testing

Run both build profiles from this repository directory:

```sh
go test ./...
go test -tags=testnet ./...
```

The testnet profile adds the local-only address book tests.

## License

Released into the public domain under the Unlicense. See [LICENSE](LICENSE) for details.
