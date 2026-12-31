// Log messages of failed dials.

package discovery

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"galben.org/node/internal/protocol"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/peer"
	ma "github.com/multiformats/go-multiaddr"
)

func TestDialRetryLogging(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	h, err := libp2p.New(libp2p.NoListenAddrs)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	k, err := Identity(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	id, err := peer.IDFromPrivateKey(k)
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	book, err := OpenWithBootstrap(ctx, h, t.TempDir(), protocol.NetworkConfig{Mode: protocol.CompiledNetworkMode}, 10, false, logger, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer book.DHT.Close()
	book.seeds = []peer.AddrInfo{{ID: id, Addrs: []ma.Multiaddr{ma.StringCast("/ip4/127.0.0.1/tcp/1")}}}
	book.Dial(ctx, h, 1)
	if book.retries[id].Failures != 1 || !strings.Contains(logs.String(), "[p2p-discovery] Peer dial failed; retry scheduled") ||
		!strings.Contains(logs.String(), id.String()) || !strings.Contains(logs.String(), "next_retry") || strings.Contains(logs.String(), "/ip4/") {
		t.Fatal(book.retries[id], logs.String())
	}
	before := logs.String()
	book.Dial(ctx, h, 1)
	if logs.String() != before {
		t.Fatal("retry before deadline", logs.String())
	}
}
