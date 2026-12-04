package readfuzz_test

// Step 563, I1 of context_files/v0.9-scope.md: arrow-go's arrow/avro, which the spike
// weighs for Iceberg's manifests (decision 1), under fuzzcheck's limits. Its seeds are
// the avroiceberg oracle group's files, pyiceberg's and fastavro's.

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"os"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/avro"

	"github.com/advenn/ursus/internal/fuzzcheck"
)

// avroSeeds are the Avro files of testdata/oracle/avroiceberg.json.
func avroSeeds(f *testing.F) [][]byte {
	b, err := os.ReadFile("../../testdata/oracle/avroiceberg.json")
	if err != nil {
		f.Fatal(err)
	}
	var g struct {
		Cases []struct {
			Params map[string]any `json:"params"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(b, &g); err != nil {
		f.Fatal(err)
	}
	var out [][]byte
	for _, c := range g.Cases {
		s, _ := c.Params["avro_b64"].(string)
		d, err := base64.StdEncoding.DecodeString(s)
		if err != nil || len(d) == 0 {
			f.Fatalf("a case of no Avro file: %v", err)
		}
		out = append(out, d)
	}
	return out
}

// FuzzArrowAvro: any bytes read through arrow-go's OCF reader give its records or an
// error, within fuzzcheck's limits of time and memory, and leave no goroutine
// running.
func FuzzArrowAvro(f *testing.F) {
	for _, b := range avroSeeds(f) {
		f.Add(b)
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		fuzzcheck.Run(t, limits(len(b)), func() error {
			r, err := avro.NewOCFReader(bytes.NewReader(b))
			if err != nil {
				return err
			}
			defer r.Close()
			for r.Next() {
			}
			return r.Err()
		})
	})
}
