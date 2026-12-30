// Creation of the identity and storage of known peers.

package discovery

import (
	"bytes"
	"encoding/json"
	"errors"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	"os"
	"path/filepath"
	"runtime"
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
	info := testCandidate(t)
	book.Remember(info)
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
	var saved []item
	if err != nil || json.Unmarshal(data, &saved) != nil || len(saved) != 1 || saved[0].Info.ID != info.ID || len(saved[0].Info.Addrs) != 1 || !saved[0].Info.Addrs[0].Equal(info.Addrs[0]) || saved[0].Success.IsZero() {
		t.Fatal("invalid saved book", err)
	}
}

func TestIdentityInterruptedPublication(t *testing.T) {
	for _, stage := range []string{"before", "after"} {
		t.Run(stage, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "peer.key")
			other := filepath.Join(dir, ".peer.key-other")
			if e := os.WriteFile(other, []byte("other"), 0600); e != nil {
				t.Fatal(e)
			}
			stop := errors.New("interrupted")
			var staged crypto.PrivKey
			_, e := identity(dir, func(tmp, dst string) error {
				if filepath.Dir(tmp) != dir || dst != path {
					t.Fatal("unexpected publication paths")
				}
				info, err := os.Stat(tmp)
				if err != nil {
					t.Fatal(err)
				}
				if runtime.GOOS != "windows" && info.Mode().Perm() != 0600 {
					t.Fatal("unexpected key permissions", info.Mode())
				}
				b, err := os.ReadFile(tmp)
				if err != nil {
					t.Fatal(err)
				}
				staged, err = crypto.UnmarshalPrivateKey(b)
				if err != nil {
					t.Fatal(err)
				}
				if stage == "after" {
					if err = os.Link(tmp, dst); err != nil {
						t.Fatal(err)
					}
				}
				return stop
			})
			if !errors.Is(e, stop) {
				t.Fatal("expected interruption", e)
			}
			if stage == "before" {
				if _, e = os.Lstat(path); !os.IsNotExist(e) {
					t.Fatal("key visible before publication", e)
				}
			}
			key, e := Identity(dir)
			if e != nil {
				t.Fatal(e)
			}
			if stage == "after" && !key.Equals(staged) {
				t.Fatal("published identity changed after interruption")
			}
			checkIdentityFiles(t, dir)
		})
	}
}

func checkIdentityFiles(t *testing.T, dir string) {
	t.Helper()
	info, e := os.Stat(filepath.Join(dir, "peer.key"))
	if e != nil {
		t.Fatal(e)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0600 {
		t.Fatal("unexpected identity permissions", info.Mode())
	}
	entries, e := os.ReadDir(dir)
	if e != nil || len(entries) != 2 {
		t.Fatal("unexpected identity files", entries, e)
	}
	if b, e := os.ReadFile(filepath.Join(dir, ".peer.key-other")); e != nil || string(b) != "other" {
		t.Fatal("unrelated temporary file changed", e)
	}
}

func TestConcurrentIdentity(t *testing.T) {
	dir := t.TempDir()
	if e := os.WriteFile(filepath.Join(dir, ".peer.key-other"), []byte("other"), 0600); e != nil {
		t.Fatal(e)
	}
	var ready, done sync.WaitGroup
	ready.Add(2)
	var keys [2]crypto.PrivKey
	for i := range keys {
		done.Go(func() {
			var e error
			reached := false
			keys[i], e = identity(dir, func(tmp, dst string) error {
				reached = true
				ready.Done()
				ready.Wait()
				return os.Link(tmp, dst)
			})
			if !reached {
				ready.Done()
				t.Error("publication not reached")
			}
			if e != nil {
				t.Error(e)
			}
		})
	}
	done.Wait()
	key, e := Identity(dir)
	if e != nil || !key.Equals(keys[0]) || !key.Equals(keys[1]) {
		t.Fatal("concurrent identities differ", e)
	}
	checkIdentityFiles(t, dir)
}

func TestIdentityPreservesDamagedFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "peer.key")
	for _, data := range [][]byte{nil, []byte("invalid key")} {
		if e := os.WriteFile(path, data, 0600); e != nil {
			t.Fatal(e)
		}
		if _, e := Identity(dir); e == nil {
			t.Fatal("accepted damaged identity")
		}
		if b, e := os.ReadFile(path); e != nil || !bytes.Equal(b, data) {
			t.Fatal("damaged identity changed", e)
		}
	}
}
