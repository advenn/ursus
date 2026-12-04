package parquet

import (
	"io"

	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"

	"github.com/advenn/ursus/internal/expr"
	"github.com/advenn/ursus/internal/uerr"
)

// Column indexes, read to skip row groups (step 561, P4 of v0.9-scope.md).
//
// A page index holds, for each column chunk, a column index, each data page's
// minimum, maximum and null count, and an offset index, where each page lies and the
// row it begins at. A row group's statistics bound its whole range; its pages', the
// parts of that range it holds. A group of ids 0 to 4095 and 5,000,000 to 5,004,095
// has statistics that allow 1,000,000, and pages none of which does. So where a
// comparison's statistics say maybe, the chunk's column index is read, and a group no
// page of which may match is skipped. Skipping pages inside a group, by the offset
// index, is step 562.
//
// # The index is untrusted input
//
// Its place and length are the footer's claims. ursus reads it, not arrow-go's page
// index reader: it must lie inside the file and be at most maxIndexBytes; it is
// decoded by thriftReader, each list's count bounded by the bytes after its header,
// each binary's length by the bytes left; its lists of null pages, minimums and
// maximums must be one length, of at least one page, the null counts that length
// where present; and every list must be of the element type parquet.thrift gives
// it. An index that is anything else is no index: the group is read.
//
// A page's bounds are trusted where the chunk's statistics are (StatsSet: a sort
// order known for the column and a writer whose order is right), and read by the
// rules statBounds reads a chunk's by (pageBounds): no bounds for an unsigned or a
// decimal column, an empty string maximum, or a NaN. A page every value of which is
// null matches no comparison. A number's bounds are trusted only from a known writer
// (knownWriter), as a chunk's are.

// maxIndexBytes is the largest column index read: some 400,000 pages of 80-byte
// bounds, far past any writer's.
const maxIndexBytes = 64 << 20

// columnIndex is a column chunk's ColumnIndex as ursus reads it.
type columnIndex struct {
	nullPages  []bool
	mins, maxs [][]byte
	nullCounts []int64 // nil where the writer wrote none
}

// decodeColumnIndex decodes a ColumnIndex from the front of b. ok is false where b
// does not begin with one this reads (see the file comment).
func decodeColumnIndex(b []byte) (ci columnIndex, ok bool) {
	r := thriftReader{b: b}
	var got [6]bool
	err := r.fields(0, func(id int16, typ byte) (bool, error) {
		if id == 4 && typ == thriftI32 { // boundary_order, which nothing here uses
			_, err := r.i32()
			got[4] = true
			return true, err
		}
		if typ != thriftList || id < 1 || id > 5 || id == 4 {
			return false, nil // another field, or one of another type: skipped
		}
		et, n, err := r.listHeader()
		if err != nil {
			return true, err
		}
		switch id {
		case 1: // null_pages
			if et != thriftTrue && et != thriftFalse {
				return true, errFooter
			}
			ci.nullPages = make([]bool, n)
			for i := range n {
				v, err := r.byte()
				if err != nil {
					return true, err
				}
				ci.nullPages[i] = v == thriftTrue // Thrift reads a list's Boolean so
			}
		case 2, 3: // min_values, max_values
			if et != thriftBinary {
				return true, errFooter
			}
			vals := make([][]byte, n)
			for i := range n {
				if vals[i], err = r.binary(); err != nil {
					return true, err
				}
			}
			if id == 2 {
				ci.mins = vals
			} else {
				ci.maxs = vals
			}
		case 5: // null_counts
			if et != thriftI64 {
				return true, errFooter
			}
			ci.nullCounts = make([]int64, n)
			for i := range n {
				if ci.nullCounts[i], err = r.i64(); err != nil {
					return true, err
				}
			}
		}
		got[id] = true
		return true, nil
	})
	n := len(ci.nullPages)
	if err != nil || !got[1] || !got[2] || !got[3] || !got[4] || n == 0 ||
		len(ci.mins) != n || len(ci.maxs) != n || (got[5] && len(ci.nullCounts) != n) {
		return columnIndex{}, false
	}
	return ci, true
}

// The compact protocol's Boolean element types, a list's Booleans' header type.
const (
	thriftTrue  = 1
	thriftFalse = 2
)

// binary reads a binary as Thrift's ReadBinary does: a varint32 length, then its
// bytes, which must be there.
func (r *thriftReader) binary() ([]byte, error) {
	n, err := r.varint32()
	if err != nil || n < 0 || int(n) > len(r.b)-r.pos {
		return nil, errFooter
	}
	b := r.b[r.pos : r.pos+int(n)]
	r.pos += int(n)
	return b, nil
}

// i64 reads an i64 as Thrift's ReadI64 does: zigzag of a varint's 64 bits.
func (r *thriftReader) i64() (int64, error) {
	v, err := r.varint()
	return int64(v>>1) ^ -int64(v&1), err
}

// readColumnIndex reads the column index of length bytes at byte off of a file of
// size bytes. ok is false where there is none to read there; err is a read that
// failed.
func readColumnIndex(ra io.ReaderAt, size, off, length int64) (columnIndex, bool, error) {
	if off <= 0 || length <= 0 || length > maxIndexBytes || off >= size || length > size-off {
		return columnIndex{}, false, nil
	}
	b := make([]byte, length)
	if ok, err := readAll(ra, b, off); !ok || err != nil {
		return columnIndex{}, false, err
	}
	ci, ok := decodeColumnIndex(b)
	return ci, ok, nil
}

// pageCheck reports whether a row group's chunk at leaf may hold a value for which
// `column op lit` holds: false only where its column index rules out every page.
type pageCheck func(leaf int, op expr.BinaryOp, lit *expr.Lit) (bool, error)

// pageIndexes is the pageCheck of row group rg of file pf, whose writer is a known
// one where full. Each chunk's column index is read once, the first time it is asked.
func pageIndexes(pf *file.Reader, rg *metadata.RowGroupMetaData, full bool) pageCheck {
	read := map[int]*columnIndex{}
	return func(leaf int, op expr.BinaryOp, lit *expr.Lit) (bool, error) {
		if leaf < 0 || leaf >= rg.NumColumns() {
			return true, nil
		}
		ci, seen := read[leaf]
		if !seen {
			cc, err := rg.ColumnChunk(leaf)
			if err != nil {
				return false, uerr.Wrap(err, uerr.KindIO, "scan_parquet", "reading column chunk metadata")
			}
			loc := cc.GetColumnIndexLocation()
			if set, err := cc.StatsSet(); err == nil && set && loc != nil && cc.CryptoMetadata() == nil {
				idx, ok, err := readColumnIndex(pf.GetBloomFilterReader().Input, pf.MetaData().GetSourceFileSize(),
					loc.Offset, int64(loc.Length))
				if err != nil {
					return false, uerr.Wrap(err, uerr.KindIO, "scan_parquet", "reading a column index")
				}
				if ok {
					ci = &idx
				}
			}
			read[leaf] = ci
		}
		if ci == nil {
			return true, nil
		}
		descr := pf.MetaData().Schema.Column(leaf)
		for i, null := range ci.nullPages {
			if null {
				continue // every value null: no comparison holds
			}
			lo, hi, ok := pageBounds(ci.mins[i], ci.maxs[i], descr)
			if !ok || (!full && lo.kind != boundBytes) || boundsAllow(lo, hi, op, lit) {
				return true, nil
			}
		}
		return false, nil
	}
}
