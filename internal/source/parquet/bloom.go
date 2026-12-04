package parquet

import (
	"encoding/binary"
	"errors"
	"io"
	"math"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/cespare/xxhash/v2"

	"github.com/advenn/ursus/dtype"
	"github.com/advenn/ursus/internal/expr"
	"github.com/advenn/ursus/internal/uerr"
)

// Bloom filters, read to skip row groups (step 559, P4 of v0.9-scope.md).
//
// A row group's statistics bound its values; a bloom filter says which values it
// cannot hold. `id == 501` on a group of ids from 0 to 1000 is inside the range the
// statistics give, and a filter can still rule it out. So where an equality's or an
// is_in's statistics say maybe, the column chunk's split-block bloom filter is asked
// about each literal, and a group whose filter rules out every one is skipped. A
// filter has no false negatives: a value written is always found. A false positive
// only reads a group, which the Filter above the scan then judges.
//
// # A filter is untrusted input
//
// Its place and size are the footer's claims, and its header's numBytes another.
// They are read here, not by arrow-go's bloom filter reader: bloom_filter_offset and
// bloom_filter_length must lie inside the file; the header is walked by
// thriftReader, as a footer is; numBytes must be a multiple of the 32-byte block, at
// most maxBloomBytes and no more than the bytes after the header; and the
// algorithm, the hash and the compression must each be the one the spec defines,
// SPLIT_BLOCK, XXHASH and UNCOMPRESSED. A filter that is anything else is no
// filter: the group is read, as it is where statistics are absent. Nothing is
// sized by a claim before the file is known to hold the bytes it claims.
//
// # The value hashed is the value stored
//
// A writer hashes each value's PLAIN encoding with XXH64: an INT32 as its 4
// little-endian bytes, an INT64 as its 8, a BYTE_ARRAY as its bytes, its length not.
// A literal is hashed as the column's physical type stores it, so an Int8 literal
// -5 against an Int32 column is the INT32 -5, and a UInt32 4294967295 the INT32
// whose bits it is. Only what this can do exactly is asked: integers, whose value
// fits the column's type, and strings and binary. A float is not: -0 equals 0 and
// hashes otherwise. A literal that does not fit, a column read in another type than
// the file's (fileLayout.from) and every other type are left to the statistics.

// maxBloomBytes is the largest bitset read, the 128 MiB the spec sets.
const maxBloomBytes = 128 << 20

// bloomHeaderMax is the most a header is read in where the footer gives no length:
// its four fields take some 15 bytes as writers write them.
const bloomHeaderMax = 64

// bloomSalt is the split-block filter's salt, the spec's.
var bloomSalt = [8]uint32{
	0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d,
	0x705495c7, 0x2df1424b, 0x9efc4947, 0x5c6bfb31,
}

// bloomFilter is a split-block bloom filter's bitset: blocks of 32 bytes, eight
// little-endian words each.
type bloomFilter []byte

// has reports whether the filter may hold the value of hash h: false only where it
// cannot.
func (b bloomFilter) has(h uint64) bool {
	blocks := uint64(len(b) / 32)
	if blocks == 0 {
		return true
	}
	block := ((h >> 32) * blocks) >> 32 // the high 32 bits scaled to [0, blocks)
	at := block * 32
	key := uint32(h)
	for i, s := range bloomSalt {
		mask := uint32(1) << ((key * s) >> 27)
		if binary.LittleEndian.Uint32(b[at+uint64(4*i):])&mask == 0 {
			return false
		}
	}
	return true
}

// bloomHeader reads a BloomFilterHeader from the front of b: its numBytes and the
// bytes it takes. ok is false where b does not begin with one, or with one this
// reads: a member of a union other than the spec's, or none, or two.
func bloomHeader(b []byte) (numBytes int32, n int, ok bool) {
	r := thriftReader{b: b}
	var got [5]bool
	err := r.fields(0, func(id int16, typ byte) (bool, error) {
		switch {
		case id == 1 && typ == thriftI32:
			v, err := r.i32()
			numBytes, got[1] = v, true
			return true, err
		case id >= 2 && id <= 4 && typ == thriftStruct:
			one, err := r.firstMember(1)
			got[id] = one
			return true, err
		}
		return false, nil
	})
	if err != nil || !got[1] || !got[2] || !got[3] || !got[4] {
		return 0, 0, false
	}
	return numBytes, r.pos, true
}

// firstMember walks a union, a struct one of whose fields is set, and reports
// whether the one set is its first, a struct: the bloom filter header's algorithm,
// hash and compression each define only that one.
func (r *thriftReader) firstMember(depth int) (bool, error) {
	n, first := 0, false
	err := r.fields(depth, func(id int16, typ byte) (bool, error) {
		n++
		first = id == 1 && typ == thriftStruct
		return false, nil // skipped as its header says
	})
	return err == nil && n == 1 && first, err
}

// readBloom reads the bloom filter that begins at byte off of a file of size bytes
// and takes length bytes, header and bitset, or an unknown length where length is
// 0, as writers before parquet-format 2.10 left it. ok is false where there is no
// filter to read there (see the file comment); err is a read that failed.
func readBloom(ra io.ReaderAt, size, off, length int64) (bloomFilter, bool, error) {
	if off <= 0 || off >= size || length < 0 {
		return nil, false, nil
	}
	if length > 0 {
		if length > size-off || length > maxBloomBytes+bloomHeaderMax {
			return nil, false, nil
		}
		b := make([]byte, length)
		if ok, err := readAll(ra, b, off); !ok || err != nil {
			return nil, false, err
		}
		numBytes, n, ok := bloomHeader(b)
		if !ok || !bitsetSize(numBytes, int64(len(b)-n)) {
			return nil, false, nil
		}
		return bloomFilter(b[n : n+int(numBytes)]), true, nil
	}
	h := make([]byte, min(bloomHeaderMax, size-off))
	if ok, err := readAll(ra, h, off); !ok || err != nil {
		return nil, false, err
	}
	numBytes, n, ok := bloomHeader(h)
	if !ok || !bitsetSize(numBytes, size-off-int64(n)) {
		return nil, false, nil
	}
	b := make([]byte, numBytes)
	if ok, err := readAll(ra, b, off+int64(n)); !ok || err != nil {
		return nil, false, err
	}
	return bloomFilter(b), true, nil
}

// bitsetSize reports whether a header's numBytes is a bitset's size that the room
// after the header holds: a positive multiple of 32, at most maxBloomBytes.
func bitsetSize(numBytes int32, room int64) bool {
	return numBytes >= 32 && numBytes%32 == 0 && numBytes <= maxBloomBytes && int64(numBytes) <= room
}

// readAll reads len(b) bytes at off. ok is false where the file holds fewer, as a
// footer's claim past its end does; err is any other failure.
func readAll(ra io.ReaderAt, b []byte, off int64) (bool, error) {
	n, err := ra.ReadAt(b, off)
	if n == len(b) {
		return true, nil
	}
	if err == nil || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return false, nil
	}
	return false, err
}

// bloomKey is the bytes a writer hashed for the value of lit in a column of type
// dt stored as physical type pt: its PLAIN encoding. ok is false where lit is not
// a value of dt this hashes exactly (see the file comment).
func bloomKey(lit *expr.Lit, dt dtype.DataType, pt parquet.Type) ([]byte, bool) {
	switch dt.ID() {
	case dtype.TypeString, dtype.TypeCategorical:
		s, ok := lit.Value.(string)
		return []byte(s), ok && pt == parquet.Types.ByteArray
	case dtype.TypeBinary:
		b, ok := lit.Value.([]byte)
		return b, ok && pt == parquet.Types.ByteArray
	}
	v, ok := litInt(lit.Value)
	if !ok {
		return nil, false
	}
	var lo, hi bigInt
	wide := false // stored in an INT64
	switch dt.ID() {
	case dtype.TypeInt8:
		lo, hi = signed(math.MinInt8), signed(math.MaxInt8)
	case dtype.TypeInt16:
		lo, hi = signed(math.MinInt16), signed(math.MaxInt16)
	case dtype.TypeInt32:
		lo, hi = signed(math.MinInt32), signed(math.MaxInt32)
	case dtype.TypeInt64:
		lo, hi, wide = signed(math.MinInt64), signed(math.MaxInt64), true
	case dtype.TypeUint8:
		lo, hi = signed(0), unsigned(math.MaxUint8)
	case dtype.TypeUint16:
		lo, hi = signed(0), unsigned(math.MaxUint16)
	case dtype.TypeUint32:
		lo, hi = signed(0), unsigned(math.MaxUint32)
	case dtype.TypeUint64:
		lo, hi, wide = signed(0), unsigned(math.MaxUint64), true
	default:
		return nil, false
	}
	if v.less(lo) || hi.less(v) {
		return nil, false
	}
	if wide {
		if pt != parquet.Types.Int64 {
			return nil, false
		}
		return binary.LittleEndian.AppendUint64(nil, v.bits()), true
	}
	if pt != parquet.Types.Int32 {
		return nil, false
	}
	return binary.LittleEndian.AppendUint32(nil, uint32(v.bits())), true
}

// bigInt is an integer literal's value, of int64's range or uint64's.
type bigInt struct {
	neg bool   // below zero
	mag uint64 // its two's complement bits where neg, its value where not
}

func signed(v int64) bigInt    { return bigInt{neg: v < 0, mag: uint64(v)} }
func unsigned(v uint64) bigInt { return bigInt{mag: v} }
func (a bigInt) bits() uint64  { return a.mag }
func (a bigInt) less(b bigInt) bool {
	switch {
	case a.neg != b.neg:
		return a.neg
	default:
		return a.mag < b.mag // two's complement bits order negatives as their values
	}
}

// litInt is an integer literal's value; ok is false for any other.
func litInt(v any) (bigInt, bool) {
	switch x := v.(type) {
	case int64:
		return signed(x), true
	case int32:
		return signed(int64(x)), true
	case int16:
		return signed(int64(x)), true
	case int8:
		return signed(int64(x)), true
	case int:
		return signed(int64(x)), true
	case uint64:
		return unsigned(x), true
	case uint32:
		return unsigned(uint64(x)), true
	case uint16:
		return unsigned(uint64(x)), true
	case uint8:
		return unsigned(uint64(x)), true
	}
	return bigInt{}, false
}

// bloomCheck reports whether a row group's chunk of a column, named and at its leaf,
// may hold one of lits: false only where the chunk's bloom filter rules out each.
type bloomCheck func(name string, leaf int, lits []*expr.Lit) (bool, error)

// blooms is the bloomCheck of row group rg of file pf, laid out as lay for the
// schema full. Each chunk's filter is read once, the first time it is asked.
func blooms(pf *file.Reader, rg *metadata.RowGroupMetaData, full *dtype.Schema, lay fileLayout) bloomCheck {
	read := map[int]bloomFilter{}
	return func(name string, leaf int, lits []*expr.Lit) (bool, error) {
		i := full.IndexOf(name)
		if i < 0 || (lay.from != nil && lay.from[i] != nil) || leaf < 0 || leaf >= rg.NumColumns() {
			return true, nil
		}
		dt := full.Field(i).Type
		pt := pf.MetaData().Schema.Column(leaf).PhysicalType()
		keys := make([][]byte, 0, len(lits))
		for _, l := range lits {
			k, ok := bloomKey(l, dt, pt)
			if !ok {
				return true, nil
			}
			keys = append(keys, k)
		}
		bf, seen := read[leaf]
		if !seen {
			cc, err := rg.ColumnChunk(leaf)
			if err != nil {
				return false, uerr.Wrap(err, uerr.KindIO, "scan_parquet", "reading column chunk metadata")
			}
			if cc.CryptoMetadata() == nil {
				bf, _, err = readBloom(pf.GetBloomFilterReader().Input, pf.MetaData().GetSourceFileSize(),
					cc.BloomFilterOffset(), int64(cc.BloomFilterLength()))
				if err != nil {
					return false, uerr.Wrap(err, uerr.KindIO, "scan_parquet", "reading the bloom filter of %q", name)
				}
			}
			read[leaf] = bf
		}
		if bf == nil {
			return true, nil
		}
		for _, k := range keys {
			if bf.has(xxhash.Sum64(k)) {
				return true, nil
			}
		}
		return false, nil
	}
}
