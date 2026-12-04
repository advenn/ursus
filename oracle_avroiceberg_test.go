package ursus_test

// The avroiceberg group (step 563, I1 of context_files/v0.9-scope.md): Apache
// Iceberg's Avro files, the manifest lists and manifests pyiceberg 0.12.0 writes and
// fastavro's rewritings of them, each recorded as fastavro 1.14.0 reads it. A case's
// param avro holds the file. I1 is a spike (decision 1 of the scope): each file is
// read through arrow-go's arrow/avro, and the group says whether its reading is
// fastavro's; FuzzArrowAvro (internal/readfuzz) says how it meets crafted input.

import (
	"bytes"
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/avro"

	"github.com/advenn/ursus"
)

func init() {
	reg := map[string]oracleQuery{}
	for _, v := range []string{"v1", "v2"} {
		for i := range 6 {
			reg[fmt.Sprintf("%s_manifest_%d", v, i)] = readArrowAvro
		}
		for i := 6; i < 10; i++ {
			reg[fmt.Sprintf("%s_list_%d", v, i)] = readArrowAvro
		}
		for _, k := range []string{"list", "manifest"} {
			reg[v+"_"+k+"_deflate"], reg[v+"_"+k+"_null_blocks"] = readArrowAvro, readArrowAvro
		}
	}
	oracleGroups["avroiceberg"] = reg
}

// readArrowAvro is the case's Avro file as arrow-go's OCF reader reads it.
func readArrowAvro(in oracleInputs) *ursus.LazyFrame {
	r, err := avro.NewOCFReader(bytes.NewReader(in.bytes("avro")))
	if err != nil {
		*in.failed = err
		return nil
	}
	defer r.Close()
	var recs []arrow.RecordBatch
	for r.Next() {
		rec := r.RecordBatch()
		rec.Retain()
		recs = append(recs, rec)
	}
	if err := r.Err(); err != nil {
		*in.failed = err
		return nil
	}
	return ursus.ScanArrowRecords(recs...)
}
