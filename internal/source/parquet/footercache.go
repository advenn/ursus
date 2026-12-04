package parquet

import (
	"container/list"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/metadata"
)

// A footer cache (step 562, P6 of v0.9-scope.md).
//
// A service that scans the same files query after query reads, walks and decodes
// each file's footer twice a query: once as the query is planned (Schema), once as
// it is read. An engine given WithEngineFooterCache keeps the footers its queries
// read, decoded and checked, and a file whose identity it has seen opens from the
// footer it kept: no read of the file's end, no walk, no decode.
//
// # A file's identity
//
// A footer describes the bytes it was read from, and is wrong for any other: its
// offsets would read a rewritten file's pages at the old file's places. So a footer
// is kept only for a file whose identity says its bytes are unchanged:
//   - a file opened by path (ScanParquet), by its absolute path, its size and its
//     modification time, as the file system reports them as it is opened;
//   - a file ScanParquetFrom opens, by the Key its ParquetFile gives, which the caller
//     promises names its bytes.
//
// A file of neither, ScanParquetBytes' among them, is read as without a cache. A file
// rewritten in place to the same size within its file system's modification-time
// resolution is not told from the old: the same limit every reader that caches by
// path, size and time has.
//
// # What is kept
//
// The footer as arrow-go decodes it, once ursus has walked and checked it
// (measureFooter, checkRowCounts, checkChunks): a footer that fails is never kept. A
// hit gives it to arrow-go's file reader (file.WithMetadata), which reads nothing of
// the footer; the pages' own checks (watchChunks, boundPages) are made for each open,
// as they are without a cache. arrow-go's FileMetaData is read-only once decoded, so
// readers of one file share it.
//
// The budget counts each footer's bytes as the file stores them; decoded, a footer
// takes a few times that. The least recently used footer is evicted first, and one
// larger than the whole budget is not kept.

// FooterCache keeps decoded, checked Parquet footers within a budget of bytes. It is
// safe for use by any number of goroutines.
type FooterCache struct {
	mu      sync.Mutex
	budget  int64
	used    int64
	order   *list.List // of *footerEntry, the most recently used first
	entries map[string]*list.Element

	hits, misses int64
}

type footerEntry struct {
	key  string
	md   *metadata.FileMetaData
	cost int64
}

// NewFooterCache returns a cache of budget bytes; nil where budget is 0 or less.
func NewFooterCache(budget int64) *FooterCache {
	if budget <= 0 {
		return nil
	}
	return &FooterCache{budget: budget, order: list.New(), entries: map[string]*list.Element{}}
}

// FooterCacheStats are a cache's figures: lookups answered and not, and the footers
// kept and their bytes.
type FooterCacheStats struct {
	Hits, Misses int64
	Footers      int
	Bytes        int64
}

// Stats returns c's figures; zero for a nil cache.
func (c *FooterCache) Stats() FooterCacheStats {
	if c == nil {
		return FooterCacheStats{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return FooterCacheStats{Hits: c.hits, Misses: c.misses, Footers: len(c.entries), Bytes: c.used}
}

// get returns the footer kept under key, marking it the most recently used.
func (c *FooterCache) get(key string) *metadata.FileMetaData {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[key]; ok {
		c.hits++
		c.order.MoveToFront(e)
		return e.Value.(*footerEntry).md
	}
	c.misses++
	return nil
}

// put keeps md under key at a cost of cost bytes, evicting the least recently used
// until it fits; one costing more than the budget is not kept.
func (c *FooterCache) put(key string, md *metadata.FileMetaData, cost int64) {
	cost = max(cost, 1)
	if cost > c.budget {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[key]; ok {
		old := e.Value.(*footerEntry)
		c.used += cost - old.cost
		old.md, old.cost = md, cost
		c.order.MoveToFront(e)
	} else {
		c.entries[key] = c.order.PushFront(&footerEntry{key: key, md: md, cost: cost})
		c.used += cost
	}
	for c.used > c.budget {
		last := c.order.Back()
		ent := last.Value.(*footerEntry)
		c.order.Remove(last)
		delete(c.entries, ent.key)
		c.used -= ent.cost
	}
}

type footerCacheCtx struct{}

// WithFooterCache returns ctx carrying c, for the files a query opens; ctx itself
// where c is nil.
func WithFooterCache(ctx context.Context, c *FooterCache) context.Context {
	if c == nil {
		return ctx
	}
	return context.WithValue(ctx, footerCacheCtx{}, c)
}

// footerCacheFrom is the cache ctx carries, or nil.
func footerCacheFrom(ctx context.Context) *FooterCache {
	c, _ := ctx.Value(footerCacheCtx{}).(*FooterCache)
	return c
}

// KeyedReader is a reader whose bytes a key names, for the footer cache: two readers
// of one key read the same bytes.
type KeyedReader interface {
	parquet.ReaderAtSeeker
	FooterKey() string
}

// footerKey is the identity of the file ra reads (see the file comment), or "" where
// it has none and its footer is not kept.
func footerKey(ra parquet.ReaderAtSeeker) string {
	switch f := ra.(type) {
	case *os.File:
		fi, err := f.Stat()
		if err != nil || !fi.Mode().IsRegular() {
			return ""
		}
		abs, err := filepath.Abs(f.Name())
		if err != nil {
			return ""
		}
		return fmt.Sprintf("path\x00%s\x00%d\x00%d", abs, fi.Size(), fi.ModTime().UnixNano())
	case KeyedReader:
		if k := f.FooterKey(); k != "" {
			return "key\x00" + k
		}
	}
	return ""
}
