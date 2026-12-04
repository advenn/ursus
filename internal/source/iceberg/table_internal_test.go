package iceberg

// Step 564, I2 of context_files/v0.9-scope.md: a table's metadata file, any bytes of
// it, read without a panic and its types mapped within their depth.

import (
	"strings"
	"testing"
	"time"
)

// FuzzMetadata: any bytes parse as a table's metadata or are refused; the snapshot
// and schema a scan would pick, current, by ID and as of a time, and the schema's
// types, are found or refused, never a panic. The seeds are metadata files of the
// shapes format v1 and v2 write.
func FuzzMetadata(f *testing.F) {
	for _, s := range []string{
		`{"format-version":1,"location":"/t","schema":{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"a","required":false,"type":"long"}]},"current-snapshot-id":5,"snapshots":[{"snapshot-id":5,"timestamp-ms":10,"manifests":["/t/m.avro"]}]}`,
		`{"format-version":2,"location":"/t","current-schema-id":1,"schemas":[{"schema-id":0,"fields":[]},{"schema-id":1,"fields":[{"id":1,"name":"s","required":true,"type":{"type":"struct","fields":[{"id":2,"name":"m","required":false,"type":{"type":"map","key-id":3,"key":"string","value-id":4,"value":{"type":"list","element-id":5,"element":"decimal(9, 2)","element-required":false},"value-required":false}}]}}]}],"current-snapshot-id":-1,"snapshot-log":[{"snapshot-id":7,"timestamp-ms":3}],"snapshots":[{"snapshot-id":7,"timestamp-ms":3,"schema-id":0,"manifest-list":"file:///t/l.avro"}]}`,
		`{"format-version":2,"schemas":[{"schema-id":0,"fields":[{"id":1,"name":"x","type":"fixed[16]"},{"id":2,"name":"y","type":"timestamptz_ns"}]}],"current-schema-id":0}`,
	} {
		f.Add([]byte(s))
	}
	f.Add([]byte(`{"format-version":2,"current-schema-id":0,"schemas":[{"schema-id":0,"fields":[{"id":1,"name":"d","type":` +
		strings.Repeat(`{"type":"list","element":`, 1100) + `"int"` + strings.Repeat("}", 1100) + `}]}]}`))
	f.Fuzz(func(t *testing.T, b []byte) {
		tab, err := parse("fuzz.metadata.json", b)
		if err != nil {
			return
		}
		id, at := int64(7), time.UnixMilli(5)
		for _, pick := range []struct {
			id *int64
			at *time.Time
		}{{nil, nil}, {&id, nil}, {nil, &at}} {
			_, sch, err := tab.Pick(pick.id, pick.at)
			if err == nil && sch != nil {
				_, _, _ = Columns(sch)
			}
		}
	})
}
