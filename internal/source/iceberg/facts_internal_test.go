package iceberg

// Step 565, I3 of context_files/v0.9-scope.md: the arithmetic of a data file's facts,
// held to Go's time package and to byte order. The facts' use, files skipped and none
// wrongly, is held by TestIcebergPruningForPyiceberg against pyiceberg's tables.

import (
	"bytes"
	"testing"
	"time"
)

// forward is Iceberg's transform kind of v, a value in the ticks of a column of type
// prim, computed forward by the time package: years, months, days or hours from the
// Unix epoch, floored.
func forward(kind, prim string, v int64) int64 {
	var t time.Time
	switch prim {
	case "date":
		t = time.Unix(v*86_400, 0).UTC()
	case "timestamp":
		t = time.UnixMicro(v).UTC()
	case "timestamp_ns":
		t = time.Unix(0, v).UTC()
	}
	floor := func(a, b int64) int64 {
		q := a / b
		if a%b != 0 && (a < 0) != (b < 0) {
			q--
		}
		return q
	}
	switch kind {
	case "year":
		return int64(t.Year() - 1970)
	case "month":
		return int64((t.Year()-1970)*12 + int(t.Month()) - 1)
	case "day":
		return floor(t.Unix(), 86_400)
	default: // hour
		return floor(t.Unix(), 3_600)
	}
}

// FuzzTimeRange: the range timeRange gives an ordinal of a transform is every value
// whose transform is that ordinal, by forward: its ends map to it, and the values just
// outside them to the ordinals beside it.
func FuzzTimeRange(f *testing.F) {
	for _, s := range []struct {
		k, p uint8
		o    int64
	}{{0, 0, 56}, {1, 1, -1}, {2, 2, 20_000}, {3, 1, 493_000}, {1, 0, 671}, {2, 0, -1}} {
		f.Add(s.k, s.p, s.o)
	}
	kinds := []string{"year", "month", "day", "hour"}
	prims := []string{"date", "timestamp", "timestamp_ns"}
	f.Fuzz(func(t *testing.T, k, p uint8, o int64) {
		kind, prim := kinds[int(k)%len(kinds)], prims[int(p)%len(prims)]
		o %= 2_000_000 // within ±2 million hours, months or days of the epoch
		lo, hi, ok := timeRange(kind, o, prim)
		if !ok {
			return
		}
		if lo > hi {
			t.Fatalf("%s %d of %s: [%d, %d]", kind, o, prim, lo, hi)
		}
		for _, c := range []struct{ v, want int64 }{{lo, o}, {hi, o}, {lo - 1, o - 1}, {hi + 1, o + 1}} {
			if got := forward(kind, prim, c.v); got != c.want {
				t.Fatalf("%s %d of %s is [%d, %d]; %d's is %d, not %d", kind, o, prim, lo, hi, c.v, got, c.want)
			}
		}
	})
}

// FuzzSuccessor: a prefix's successor is above it and above every string it begins,
// and there is none only for an empty prefix or one of 0xFF bytes alone.
func FuzzSuccessor(f *testing.F) {
	f.Add([]byte("ab"), []byte("\xff\xffz"))
	f.Add([]byte("a\xff"), []byte(""))
	f.Add([]byte("\xff\xff"), []byte("x"))
	f.Fuzz(func(t *testing.T, p, rest []byte) {
		s, ok := successor(p)
		if !ok {
			for _, c := range p {
				if c != 0xFF {
					t.Fatalf("no successor of %q", p)
				}
			}
			return
		}
		if bytes.Compare(s, p) <= 0 || bytes.Compare(append(bytes.Clone(p), rest...), s) >= 0 {
			t.Fatalf("successor of %q is %q, not above %q", p, s, append(bytes.Clone(p), rest...))
		}
	})
}

// FuzzBoundOf: any bytes as a bound of any type are refused or read, never a panic.
func FuzzBoundOf(f *testing.F) {
	f.Add(uint8(0), []byte{1, 0, 0, 0})
	f.Add(uint8(3), []byte{0, 0, 0, 0, 0, 0, 0xf8, 0x7f})
	prims := []string{"int", "long", "date", "time", "timestamp", "timestamptz_ns", "float", "double", "string",
		"binary", "uuid", "fixed[3]", "decimal(9, 2)", "boolean"}
	f.Fuzz(func(t *testing.T, p uint8, b []byte) {
		_, _ = boundOf(prims[int(p)%len(prims)], b)
	})
}
