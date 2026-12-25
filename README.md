# galben-p2p-discovery

Handles peer discovery and address persistence for the Galben network.

This repository is an internal Go module of the Galben node (`galben.org/node/internal/p2p/discovery`).

## Features

- Persistent libp2p identity
- Peer address book and persistence
- Peer discovery and dialing

## Requirements

- Go 1.27.4 or later, as specified in `go.mod`.
- The related Galben modules in sibling directories, using the shared Go workspace.

## Testing

Run from this repository directory:

```sh
go test ./...
```

## License

Released into the public domain under the Unlicense. See [LICENSE](LICENSE) for details.
