module galben.org/node/internal/p2p/discovery

go 1.27.4

require (
	galben.org/node/internal/monetary v0.0.0 // indirect
	galben.org/node/internal/poas/pow v0.0.0 // indirect
	github.com/beorn7/perks v1.0.1 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/decred/dcrd/dcrec/secp256k1/v4 v4.4.1 // indirect
	github.com/go-logr/logr v1.4.4 // indirect
	github.com/go-logr/stdr v1.2.2 // indirect
	github.com/google/gopacket v1.1.19 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/hashicorp/golang-lru v1.0.2 // indirect
	github.com/ipfs/boxo v0.43.0 // indirect
	github.com/ipfs/go-cid v0.6.2 // indirect
	github.com/ipfs/go-datastore v0.9.2 // indirect
	github.com/ipfs/go-log/v2 v2.9.2 // indirect
	github.com/ipld/go-ipld-prime v0.24.0 // indirect
	github.com/klauspost/cpuid/v2 v2.4.2 // indirect
	github.com/libp2p/go-buffer-pool v0.1.0 // indirect
	github.com/libp2p/go-cidranger v1.1.0 // indirect
	github.com/libp2p/go-libp2p-asn-util v0.4.1 // indirect
	github.com/libp2p/go-libp2p-kbucket v0.9.0 // indirect
	github.com/libp2p/go-libp2p-record v0.3.1 // indirect
	github.com/libp2p/go-libp2p-routing-helpers v0.7.5 // indirect
	github.com/libp2p/go-msgio v0.3.0 // indirect
	github.com/libp2p/go-netroute v0.4.0 // indirect
	github.com/mattn/go-isatty v0.0.24 // indirect
	github.com/minio/sha256-simd v1.0.1 // indirect
	github.com/mr-tron/base58 v1.3.0 // indirect
	github.com/multiformats/go-base32 v0.1.0 // indirect
	github.com/multiformats/go-base36 v0.2.0 // indirect
	github.com/multiformats/go-multiaddr v0.16.1 // indirect
	github.com/multiformats/go-multibase v0.3.0 // indirect
	github.com/multiformats/go-multicodec v0.10.0 // indirect
	github.com/multiformats/go-multihash v0.2.3 // indirect
	github.com/multiformats/go-multistream v0.6.1 // indirect
	github.com/multiformats/go-varint v0.1.0 // indirect
	github.com/munnerz/goautoneg v0.0.0-20191010083416-a7dc8b61c822 // indirect
	github.com/pandatix/go-abnf v0.5.5 // indirect
	github.com/polydawn/refmt v0.90.0 // indirect
	github.com/prometheus/client_golang v1.25.0 // indirect
	github.com/prometheus/client_model v0.6.3 // indirect
	github.com/prometheus/common v0.74.0 // indirect
	github.com/prometheus/procfs v0.23.0 // indirect
	github.com/spaolacci/murmur3 v1.1.0 // indirect
	github.com/whyrusleeping/go-keyspace v0.0.0-20160322163242-5b898ac5add1 // indirect
	go.opentelemetry.io/auto/sdk v1.2.2 // indirect
	go.opentelemetry.io/otel v1.47.0 // indirect
	go.opentelemetry.io/otel/log v1.47.0 // indirect
	go.opentelemetry.io/otel/metric v1.47.0 // indirect
	go.opentelemetry.io/otel/trace v1.47.0 // indirect
	go.uber.org/multierr v1.11.0 // indirect
	go.uber.org/zap v1.28.0 // indirect
	golang.org/x/crypto v0.60.0 // indirect
	golang.org/x/exp v0.0.0-20261120182113-8801fbdfac81 // indirect
	golang.org/x/net v0.64.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	gonum.org/v1/gonum v0.17.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
	lukechampine.com/blake3 v1.5.1 // indirect
)

require (
	galben.org/node/internal/protocol v0.0.0
	github.com/libp2p/go-libp2p v0.55.0
	github.com/libp2p/go-libp2p-kad-dht v0.43.1
)

replace (
	galben.org/node/internal/block v0.0.0 => ../galben-block
	galben.org/node/internal/chain v0.0.0 => ../galben-chain
	galben.org/node/internal/config v0.0.0 => ../galben-config
	galben.org/node/internal/crypto v0.0.0 => ../galben-crypto
	galben.org/node/internal/genesis v0.0.0 => ../galben-genesis
	galben.org/node/internal/identity v0.0.0 => ../galben-identity
	galben.org/node/internal/ledger v0.0.0 => ../galben-ledger
	galben.org/node/internal/mempool v0.0.0 => ../galben-mempool
	galben.org/node/internal/mining v0.0.0 => ../galben-mining
	galben.org/node/internal/monetary v0.0.0 => ../galben-monetary
	galben.org/node/internal/p2p v0.0.0 => ../galben-p2p
	galben.org/node/internal/p2p/compact v0.0.0 => ../galben-p2p-compact
	galben.org/node/internal/p2p/gossip v0.0.0 => ../galben-p2p-gossip
	galben.org/node/internal/p2p/peers v0.0.0 => ../galben-p2p-peers
	galben.org/node/internal/p2p/service v0.0.0 => ../galben-p2p-service
	galben.org/node/internal/p2p/sync v0.0.0 => ../galben-p2p-sync
	galben.org/node/internal/p2p/transport v0.0.0 => ../galben-p2p-transport
	galben.org/node/internal/poas/asr v0.0.0 => ../galben-poas-asr
	galben.org/node/internal/poas/pos v0.0.0 => ../galben-poas-pos
	galben.org/node/internal/poas/pow v0.0.0 => ../galben-poas-pow
	galben.org/node/internal/protocol v0.0.0 => ../galben-protocol
	galben.org/node/internal/state v0.0.0 => ../galben-state
	galben.org/node/internal/storage v0.0.0 => ../galben-storage
	galben.org/node/internal/storage/blockfile v0.0.0 => ../galben-storage-blockfile
	galben.org/node/internal/storage/disk v0.0.0 => ../galben-storage-disk
	galben.org/node/internal/storage/memory v0.0.0 => ../galben-storage-memory
	galben.org/node/internal/transaction v0.0.0 => ../galben-transaction
	galben.org/node/internal/validation v0.0.0 => ../galben-validation
)
