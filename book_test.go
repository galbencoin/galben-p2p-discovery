package discovery

import (
	"encoding/json"
	"github.com/libp2p/go-libp2p/core/peer"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestIdentity(t *testing.T) {
	dir := t.TempDir()
	a, e := Identity(dir)
	if e != nil {
		t.Fatal(e)
	}
	b, e := Identity(dir)
	if e != nil || !a.Equals(b) {
		t.Fatal("identity changed")
	}
	c, e := Identity(filepath.Join(dir, "other"))
	if e != nil || c.Equals(a) {
		t.Fatal("identity shared")
	}
}

func TestConcurrentSaves(t *testing.T) {
	book := &Book{items: map[peer.ID]item{}, path: filepath.Join(t.TempDir(), "peers.json"), limit: 32}
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			if err := book.Save(); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	data, err := os.ReadFile(book.path)
	if err != nil || !json.Valid(data) {
		t.Fatal("invalid saved book", err)
	}
}
