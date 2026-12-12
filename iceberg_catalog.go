package ursus

import (
	"context"
	"io/fs"
	"net/http"

	"github.com/advenn/ursus/internal/source/iceberg"
	"github.com/advenn/ursus/internal/uerr"
)

// IcebergCatalog is a catalog of Apache Iceberg's REST protocol, as
// ScanIcebergCatalog reads tables from one. It is reached through the caller's
// http.Client, which carries whatever authentication the catalog asks for,
// a bearer token or a signature, as a RoundTripper of the caller's adds it. New in
// 0.9.1.
type IcebergCatalog struct {
	// URI is the catalog's base URI, before its /v1/ paths: http://localhost:8181,
	// or https://host/api/catalog.
	URI string
	// Client makes the catalog's requests; nil is http.DefaultClient.
	Client *http.Client
	// Warehouse, where set, is sent to the catalog's config endpoint, as Iceberg's
	// clients send it, choosing among the warehouses the catalog serves.
	Warehouse string
	// Storage gives the file system a table's files are read in: for the table's
	// location, s3://bucket/wh/db/events say, and the config the catalog answered
	// with, credentials it vends among them, an fs.FS and the table's directory in
	// it, as ScanIcebergFS takes them. A nil fs.FS reads local files. Where Storage
	// is nil, a table of a file: location is read from local files, and another is
	// refused.
	Storage func(ctx context.Context, location string, config map[string]string) (fs.FS, string, error)
}

// ScanIcebergCatalog reads the table of catalog c named table, as ScanIceberg reads a
// table at a path: its current snapshot, or the one WithIcebergSnapshot or
// WithIcebergAsOf asks for. table is the table's identifier, its namespace's levels
// and its name dotted, db.events or a.b.events, as Spark and pyiceberg name tables.
//
// The catalog is asked for its config, and the prefix of its paths, then for the
// table, under ctx, as Iceberg's REST protocol has it; its answer gives the table's
// metadata and location, and the table's files are read as ScanIcebergFS reads them,
// in c.Storage's fs.FS, or from local files. An answer not of status 2xx, a table
// the catalog does not hold among them, is an ErrIO error of the catalog's message.
// New in 0.9.1.
func ScanIcebergCatalog(ctx context.Context, c *IcebergCatalog, table string, opts ...IcebergOption) (*LazyFrame, error) {
	if c == nil {
		return nil, uerr.New(uerr.KindValue, "scan_iceberg", "a nil catalog")
	}
	var cfg icebergCfg
	for _, o := range opts {
		o(&cfg)
	}
	t, err := iceberg.LoadREST(ctx, c.Client, c.URI, c.Warehouse, table, c.Storage)
	if err != nil {
		return nil, err
	}
	return scanIcebergTable(ctx, t, cfg, "iceberg table "+table)
}
