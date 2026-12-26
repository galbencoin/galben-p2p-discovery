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
	book, err := OpenWithLogger(ctx, h, t.TempDir(), protocol.NetworkConfig{Mode: protocol.CompiledNetworkMode}, 10, logger)
	if err != nil {
		t.Fatal(err)
	}
	defer book.DHT.Close()
	book.seeds = []peer.AddrInfo{{ID: id}}
	book.Dial(ctx, h, 1)
	if book.items[id].Failures != 1 || !strings.Contains(logs.String(), "retry scheduled") ||
		!strings.Contains(logs.String(), id.String()) || !strings.Contains(logs.String(), "next_retry") {
		t.Fatal(book.items[id], logs.String())
	}
	before := logs.String()
	book.Dial(ctx, h, 1)
	if logs.String() != before {
		t.Fatal("retry before deadline", logs.String())
	}
}
