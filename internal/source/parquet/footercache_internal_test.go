package parquet

// Step 562, P6 of context_files/v0.9-scope.md: the footer cache against a model of
// itself, and the identities it keeps footers by.

import (
	"bytes"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/parquet/metadata"
)

// lruModel is the least-recently-used rule as plainly as it can be written: keys in
// use order, the most recent last.
type lruModel struct {
	budget int64
	keys   []string
	cost   map[string]int64
	md     map[string]*metadata.FileMetaData
}

func (m *lruModel) used() (n int64) {
	for _, k := range m.keys {
		n += m.cost[k]
	}
	return n
}

func (m *lruModel) touch(k string) {
	m.keys = append(slices.DeleteFunc(m.keys, func(x string) bool { return x == k }), k)
}

func (m *lruModel) get(k string) *metadata.FileMetaData {
	if md, ok := m.md[k]; ok {
		m.touch(k)
		return md
	}
	return nil
}

func (m *lruModel) put(k string, md *metadata.FileMetaData, cost int64) {
	cost = max(cost, 1)
	if cost > m.budget {
		return
	}
	m.md[k], m.cost[k] = md, cost
	m.touch(k)
	for m.used() > m.budget {
		old := m.keys[0]
		m.keys = m.keys[1:]
		delete(m.md, old)
		delete(m.cost, old)
	}
}

// TestFooterCacheMatchesAModel: random puts, of costs up to past the budget, and
// gets, over a few keys, answer as lruModel does, and the cache's bytes and footers
// are the model's after each.
func TestFooterCacheMatchesAModel(t *testing.T) {
	for seed := range uint64(20) {
		rng := rand.New(rand.NewPCG(seed, 562))
		budget := int64(1 + rng.IntN(500))
		c := NewFooterCache(budget)
		m := &lruModel{budget: budget, cost: map[string]int64{}, md: map[string]*metadata.FileMetaData{}}
		keys := []string{"a", "b", "c", "d", "e", "f", "g"}
		for op := range 400 {
			k := keys[rng.IntN(len(keys))]
			if rng.IntN(2) == 0 {
				md, cost := new(metadata.FileMetaData), int64(rng.IntN(int(budget)+50))
				c.put(k, md, cost)
				m.put(k, md, cost)
			} else if got, want := c.get(k), m.get(k); got != want {
				t.Fatalf("seed %d, op %d: get %q gave %p, the model %p", seed, op, k, got, want)
			}
			if s := c.Stats(); s.Bytes != m.used() || s.Footers != len(m.keys) {
				t.Fatalf("seed %d, op %d: %d footers of %d bytes, the model %d of %d",
					seed, op, s.Footers, s.Bytes, len(m.keys), m.used())
			}
		}
	}
	if NewFooterCache(0) != nil || NewFooterCache(-1) != nil {
		t.Error("a cache of no budget is made")
	}
}

// TestFooterKeyNamesAFilesBytes: a file opened twice has one key; a file whose size
// or modification time changes has another, as has another file; a keyed reader's
// key is its own; a reader of no identity has none.
func TestFooterKeyNamesAFilesBytes(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "a.parquet")
	write := func(b []byte, at time.Time) {
		if err := os.WriteFile(path, b, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, at, at); err != nil {
			t.Fatal(err)
		}
	}
	key := func(p string) string {
		f, err := os.Open(p)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		return footerKey(f)
	}
	t0 := time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC)
	write([]byte("0123456789"), t0)
	first := key(path)
	if first == "" || key(path) != first {
		t.Fatalf("a file's key %q, then %q", first, key(path))
	}
	write([]byte("0123456789"), t0.Add(time.Second))
	later := key(path)
	write([]byte("01234567890"), t0.Add(time.Second))
	longer := key(path)
	other := filepath.Join(dir, "b.parquet")
	if err := os.WriteFile(other, []byte("0123456789"), 0o644); err != nil {
		t.Fatal(err)
	}
	keys := []string{first, later, longer, key(other)}
	for i := range keys {
		for j := range i {
			if keys[i] == keys[j] {
				t.Errorf("keys %d and %d are both %q", j, i, keys[i])
			}
		}
	}
	if k := footerKey(keyedReader{bytes.NewReader(nil), "v1"}); k != "key\x00v1" {
		t.Errorf("a keyed reader's key is %q", k)
	}
	if k := footerKey(keyedReader{bytes.NewReader(nil), ""}); k != "" {
		t.Errorf("an empty key is %q", k)
	}
	if k := footerKey(bytes.NewReader(nil)); k != "" {
		t.Errorf("a bytes.Reader has the key %q", k)
	}
}

type keyedReader struct {
	*bytes.Reader
	key string
}

func (k keyedReader) FooterKey() string { return k.key }
