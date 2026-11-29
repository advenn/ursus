package parquet

import (
	"context"

	"github.com/advenn/ursus/internal/uerr"
)

// Metadata is the key-value metadata of the source's first file's footer (step 554),
// read as a scan reads a footer: walked before it is decoded, a panic its corruption.
// A key the footer holds more than once answers its last value, a key of no value "".
func (s *Source) Metadata(ctx context.Context) (m map[string]string, err error) {
	if len(s.opens) == 0 {
		return nil, uerr.New(uerr.KindIO, "read_parquet_metadata", "no file to read: %s", s.desc)
	}
	defer func() {
		if v := recover(); v != nil {
			m, err = nil, corrupt(v, s.partName(0))
		}
	}()
	r, closer, err := s.openFile(ctx, 0, pages)
	if err != nil {
		return nil, err
	}
	defer closer()
	kv := r.MetaData().KeyValueMetadata()
	keys, values := kv.Keys(), kv.Values()
	m = make(map[string]string, len(keys))
	for i, k := range keys {
		m[k] = values[i]
	}
	return m, nil
}
