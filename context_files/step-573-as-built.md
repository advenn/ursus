# Step 573 — I6, second part: Iceberg REST catalogs

**I6 of [`v0.9-scope.md`](./v0.9-scope.md), its last part,** and with it the v0.9
theme's last step before v0.9.1. Decision 2 of the scope: the REST catalog, over the
caller's `http.Client`.

## The API

```go
type IcebergCatalog struct {
	URI       string       // base URI, before /v1/
	Client    *http.Client // nil: http.DefaultClient
	Warehouse string       // sent to /v1/config where set
	Storage   func(ctx context.Context, location string, config map[string]string) (fs.FS, string, error)
}
func ScanIcebergCatalog(ctx, c *IcebergCatalog, table string, opts ...IcebergOption) (*LazyFrame, error)
```

Both are New in 0.9.1. `table` is dotted (`db.events`, `a.b.events`): the last part
is the table, the rest the namespace's levels, as Spark and pyiceberg name tables.

- **Authentication** is the caller's: a RoundTripper adding a bearer token or a
  signature. ursus implements none of the catalog's OAuth flows. That is decision 2,
  and it keeps credentials out of ursus.
- **Storage** maps the table's location to an `fs.FS` and the table's directory in
  it. The files are then read as `ScanIcebergFS` reads them (step 572). Storage also
  gets the `config` the catalog answered with, where catalogs vend credentials.
- Without Storage, a `file:` (or scheme-less) location is read from local files;
  any other location is refused as unsupported, with a hint.

`net/http` was already linked into ursus through a dependency (`go list -deps`), so
the API costs no new linkage.

## The protocol (`internal/source/iceberg/rest.go`)

1. `GET {URI}/v1/config[?warehouse=…]`. The path prefix is `overrides.prefix`, else
   `defaults.prefix`, inserted as given.
2. `GET {URI}/v1/{prefix}/namespaces/{ns}/tables/{name}`. The namespace levels are
   joined by 0x1F, and each part is escaped as a form value (`url.QueryEscape`): a
   space is `+`, a `+` is `%2B`, and the unit separator `%1F`. That is how Iceberg's
   Java client (`RESTUtil`) escapes them and Java servers decode them.
3. The answer's `metadata` is parsed as a metadata file is (`parse`), its
   `metadata-location` naming it in messages. Its `config` goes to Storage.

An answer not of status 2xx is an `ErrIO` carrying the catalog's error type and
message (`NoSuchTableException: …`), cut at 300 bytes. An answer is limited to the
metadata's 256 MiB. A malformed identifier or URI is an `ErrValue`.

## Tests

- **`TestScanIcebergCatalog`**: an `httptest` catalog serves a table SinkIceberg
  wrote. Its config's override prefix (`cat/wh1`) beats its default, it requires
  the warehouse parameter, and the table's namespace has two levels (`lake%1Fsub`).
  - Through the catalog, the table must read as at its path, whole and at its first
    snapshot.
  - Its directory moved away, it must read through Storage's `fstest.MapFS`, and
    Storage must receive the location and the config (`token`).
  - A 404 must be `ErrIO` with `NoSuchTableException` in its message; `events`
    (no namespace) an `ErrValue`; an `s3://` location with no Storage
    unsupported.
- **The oracle job `iceberg-rest`** runs `apache/iceberg-rest-fixture:1.9.1`, its
  warehouse a local directory mounted at the same path (`docker run -v`).
  - `iceberg_rest.py` writes through it with pyiceberg 0.12.0, as root, since the
    fixture's own user makes the table directories (in a warehouse made
    world-writable). It writes
    `db.flat` (two appends, read whole and at its first snapshot) and
    `db.inner.parts` (two levels; identity(s) and day(d); an append and a delete).
  - `TestIcebergRESTForPyiceberg` reads each through the fixture and holds it to
    pyiceberg's reading. `db.nope` must be an `ErrIO`.

## Left

Writing through a catalog (REST commits with requirements and updates), the Hive
and Glue protocols, and OAuth flows of ursus's own. Each is later, on request, in
`feature-gaps.md`.

Nothing ran on the laptop; CI runs it all.
