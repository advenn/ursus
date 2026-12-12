package iceberg

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/advenn/ursus/internal/data"
	"github.com/advenn/ursus/internal/uerr"
)

// Writing a partitioned table (step 570): each row's partition values, by the table's
// default spec, computed as Iceberg's spec has them, the same arithmetic step 565's
// pruning holds against pyiceberg's partitions; one data file a partition, its values
// in its manifest entry's partition record.

// partField is a field of the spec a write partitions by.
type partField struct {
	PartitionField
	kind   string // identity, bucket, truncate, year, month, day, hour or void
	n      int    // bucket's or truncate's parameter
	col    int    // the source column among the written ones; -1 where the frame has it not
	prim   string // the source column's Iceberg type
	avro   string // the field's Avro type, as JSON
	branch string // the union branch its values are written under, for a logical type
}

// avroOf is the Avro type of a value of Iceberg type prim, as Iceberg's writers give
// it, and the union branch hamba/avro writes it under where it has a logical type.
func avroOf(prim string) (typ, branch string, ok bool) {
	switch prim {
	case "int", "long", "float", "double", "boolean", "string":
		return `"` + prim + `"`, "", true
	case "binary":
		return `"bytes"`, "", true
	case "date":
		return `{"type":"int","logicalType":"date"}`, "int.date", true
	case "timestamp":
		return `{"type":"long","logicalType":"timestamp-micros","adjust-to-utc":false}`, "long.timestamp-micros", true
	case "timestamptz":
		return `{"type":"long","logicalType":"timestamp-micros","adjust-to-utc":true}`, "long.timestamp-micros", true
	}
	return "", "", false
}

// partFields is spec's fields as a write of columns cols, of schema sch, partitions
// by them; a transform or a source type it does not write is refused.
func partFields(spec []PartitionField, sch *Schema, cols []string) ([]partField, error) {
	var out []partField
	for _, f := range spec {
		p := partField{PartitionField: f, col: -1}
		p.kind, p.n = parseTransform(f.Transform)
		if f.Transform == "void" {
			p.kind = "void"
		}
		var src *Field
		for i := range sch.Fields {
			if sch.Fields[i].ID == f.SourceID {
				src = &sch.Fields[i]
			}
		}
		if src == nil || json.Unmarshal(src.Type, &p.prim) != nil {
			return nil, refusedPartition(f, "its source is no primitive column of the table's schema")
		}
		for i, c := range cols {
			if c == src.Name {
				p.col = i
			}
		}
		var ok bool
		switch p.kind {
		case "identity", "void":
			p.avro, p.branch, ok = avroOf(p.prim)
		case "truncate":
			ok = p.prim == "int" || p.prim == "long" || p.prim == "string" || p.prim == "binary"
			p.avro, p.branch, _ = avroOf(p.prim)
		case "bucket":
			switch p.prim {
			case "int", "long", "date", "timestamp", "timestamptz", "string", "binary":
				p.avro, ok = `"int"`, true
			}
		case "year", "month":
			ok = p.prim == "date" || p.prim == "timestamp" || p.prim == "timestamptz"
			p.avro = `"int"`
		case "day":
			ok = p.prim == "date" || p.prim == "timestamp" || p.prim == "timestamptz"
			p.avro, p.branch = `{"type":"int","logicalType":"date"}`, "int.date"
		case "hour":
			ok = p.prim == "timestamp" || p.prim == "timestamptz"
			p.avro = `"int"`
		}
		if !ok {
			return nil, refusedPartition(f, fmt.Sprintf("ursus does not write %s of a %s column", f.Transform, p.prim))
		}
		out = append(out, p)
	}
	return out, nil
}

func refusedPartition(f PartitionField, why string) error {
	return uerr.New(uerr.KindUnsupported, "sink_iceberg", "the table's partition field %q, %s: %s", f.Name, f.Transform, why)
}

// partitionRecordSchema is the Avro record of a manifest entry's partition, of the
// write's fields, each optional.
func (w *Write) partitionRecordSchema() string {
	fields := make([]string, len(w.part))
	for i, p := range w.part {
		name, _ := json.Marshal(p.Name)
		fields[i] = fmt.Sprintf(`{"name":%s,"type":["null",%s],"default":null,"field-id":%d}`, name, p.avro, p.FieldID)
	}
	return `{"type":"record","name":"r102","fields":[` + strings.Join(fields, ",") + `]}`
}

// entrySchema is manifestEntrySchema with the write's partition record.
func (w *Write) entrySchema() string {
	return strings.Replace(manifestEntrySchema, `{"type":"record","name":"r102","fields":[]}`, w.partitionRecordSchema(), 1)
}

// Partitioned reports whether the write partitions its rows: NewFile, not DataPath,
// names its files.
func (w *Write) Partitioned() bool { return len(w.part) > 0 }

// Partitions is each row of b's partition, a key equal for two rows of one
// partition, and each key's partition values, in the spec's order, nil for null. b's
// columns are w.Columns, cast to w.Types.
func (w *Write) Partitions(b *data.Batch) ([]string, map[string][]any, error) {
	rows := b.Rows()
	vals := make([][]any, len(w.part))
	for j, p := range w.part {
		var raw []any
		if p.col >= 0 {
			var err error
			if raw, err = rawValues(b.Column(p.col), p.prim); err != nil {
				return nil, nil, err
			}
		}
		vals[j] = make([]any, rows)
		for i := range rows {
			if raw != nil && raw[i] != nil {
				vals[j][i] = p.transform(raw[i])
			}
		}
	}
	keys := make([]string, rows)
	tuples := map[string][]any{}
	var sb strings.Builder
	for i := range rows {
		sb.Reset()
		for j := range w.part {
			keyPart(&sb, vals[j][i])
		}
		k := sb.String()
		keys[i] = k
		if _, ok := tuples[k]; !ok {
			t := make([]any, len(w.part))
			for j := range w.part {
				t[j] = vals[j][i]
			}
			tuples[k] = t
		}
	}
	return keys, tuples, nil
}

// keyPart writes a partition value to a partition's key: a value as its length and
// text, a null as "-", so no two tuples share a key.
func keyPart(sb *strings.Builder, v any) {
	if v == nil {
		sb.WriteString("-;")
		return
	}
	s := fmt.Sprint(v)
	fmt.Fprintf(sb, "%d:%s;", len(s), s)
}

// tupleKey is the key of a partition of values, in the spec's order, as Partitions
// keys its rows: a manifest entry's partition, read by toAvro, keyed as a written
// row's of the same values.
func tupleKey(values []any) string {
	var sb strings.Builder
	for _, v := range values {
		keyPart(&sb, v)
	}
	return sb.String()
}

// rawValues is column c's values as a column of Iceberg type prim holds them, nil
// for a null: an int, a date's days an int32; a long, a time's or timestamp's ticks
// an int64; a string a string, binary a []byte.
func rawValues(c *data.Column, prim string) ([]any, error) {
	n := c.Len()
	out := make([]any, n)
	fill := func(get func(i int) any) {
		for i := range n {
			if c.IsValid(i) {
				out[i] = get(i)
			}
		}
	}
	switch prim {
	case "int", "date":
		v, err := data.Values[int32](c)
		if err != nil {
			return nil, uerr.Wrap(err, uerr.KindInternal, "sink_iceberg", "a %s partition source", prim)
		}
		fill(func(i int) any { return v[i] })
	case "long", "time", "timestamp", "timestamptz":
		v, err := data.Values[int64](c)
		if err != nil {
			return nil, uerr.Wrap(err, uerr.KindInternal, "sink_iceberg", "a %s partition source", prim)
		}
		fill(func(i int) any { return v[i] })
	case "float":
		v, err := data.Values[float32](c)
		if err != nil {
			return nil, uerr.Wrap(err, uerr.KindInternal, "sink_iceberg", "a float partition source")
		}
		fill(func(i int) any { return v[i] })
	case "double":
		v, err := data.Values[float64](c)
		if err != nil {
			return nil, uerr.Wrap(err, uerr.KindInternal, "sink_iceberg", "a double partition source")
		}
		fill(func(i int) any { return v[i] })
	case "boolean":
		bits := c.Bools()
		fill(func(i int) any { return bits.Get(i) })
	case "string":
		s := c.Strings()
		fill(func(i int) any { return s.Get(i) })
	case "binary":
		s := c.Strings()
		fill(func(i int) any { return bytes.Clone(s.Bytes(i)) })
	default:
		return nil, uerr.New(uerr.KindUnsupported, "sink_iceberg", "a partition source of type %s", prim)
	}
	return out, nil
}

// transform is p's transform of v, a raw value of its source: the value its
// partition record holds, int32 for bucket, year, month, day and hour.
func (p *partField) transform(v any) any {
	switch p.kind {
	case "identity":
		return v
	case "void":
		return nil
	case "bucket":
		var h uint32
		switch x := v.(type) {
		case int32:
			h = hashLong(int64(x))
		case int64:
			h = hashLong(x)
		case string:
			h = murmur3([]byte(x))
		case []byte:
			h = murmur3(x)
		}
		return int32((h & math.MaxInt32) % uint32(p.n))
	case "truncate":
		switch x := v.(type) {
		case int32:
			w := int32(p.n)
			return x - ((x%w)+w)%w
		case int64:
			w := int64(p.n)
			return x - ((x%w)+w)%w
		case string:
			if utf8.RuneCountInString(x) <= p.n {
				return x
			}
			k, i := 0, 0
			for i = range x {
				if k == p.n {
					break
				}
				k++
			}
			return x[:i]
		case []byte:
			if len(x) <= p.n {
				return x
			}
			return bytes.Clone(x[:p.n])
		}
	case "year", "month", "day", "hour":
		var t time.Time
		var micros int64
		switch x := v.(type) {
		case int32: // a date's days
			micros = int64(x) * 86_400_000_000
			t = time.Unix(int64(x)*86_400, 0).UTC()
		case int64: // a timestamp's microseconds
			micros = x
			t = time.UnixMicro(x).UTC()
		}
		switch p.kind {
		case "year":
			return int32(t.Year() - 1970)
		case "month":
			return int32((t.Year()-1970)*12 + int(t.Month()) - 1)
		case "day":
			return int32(floorDiv(micros, 86_400_000_000))
		default:
			return int32(floorDiv(micros, 3_600_000_000))
		}
	}
	return nil
}

func hashLong(v int64) uint32 {
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], uint64(v))
	return murmur3(b[:])
}

func floorDiv(a, b int64) int64 {
	q := a / b
	if a%b != 0 && (a < 0) != (b < 0) {
		q--
	}
	return q
}

// partitionRecord is values, a partition in the spec's order, as the partition
// record hamba/avro writes: a value of a logical type under its union branch.
func (w *Write) partitionRecord(values []any) map[string]any {
	rec := make(map[string]any, len(w.part))
	for j, p := range w.part {
		var v any
		if j < len(values) {
			v = values[j]
		}
		if v != nil && p.branch != "" {
			v = map[string]any{p.branch: v}
		}
		rec[p.Name] = v
	}
	return rec
}

// partitionPath is a partition's directory under data/, name=value a field, as
// Iceberg's writers lay them out: a date by its day, bytes in hex.
func (w *Write) partitionPath(values []any) string {
	segs := make([]string, len(w.part))
	for j, p := range w.part {
		var s string
		switch v := values[j].(type) {
		case nil:
			s = "null"
		case []byte:
			s = hex.EncodeToString(v)
		case int32:
			if p.branch == "int.date" {
				s = time.Unix(int64(v)*86_400, 0).UTC().Format(time.DateOnly)
			} else {
				s = fmt.Sprint(v)
			}
		default:
			s = fmt.Sprint(v)
		}
		segs[j] = url.PathEscape(p.Name) + "=" + url.PathEscape(s)
	}
	return strings.Join(segs, "/")
}
