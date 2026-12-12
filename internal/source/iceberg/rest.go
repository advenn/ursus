package iceberg

import (
	"context"
	"encoding/json"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"strings"

	"github.com/advenn/ursus/internal/uerr"
)

// The REST catalog (step 573, I6): a table's metadata loaded through Iceberg's REST
// catalog protocol, over the caller's http.Client, which carries whatever
// authentication the catalog asks for. Two requests: GET /v1/config, whose prefix
// the paths take, then GET /v1/{prefix}/namespaces/{namespace}/tables/{table}, whose
// answer holds the table's metadata and where it lies. The table's files are read as
// a path's, or through the fs.FS the caller's Storage gives for its location.

// Storage is the file system a catalog's table's files are read in: given the
// table's location and the config the catalog answered with, credentials it vends
// among them, an fs.FS and the table's directory in it. An fs.FS of nil reads local
// files.
type Storage func(ctx context.Context, location string, config map[string]string) (fs.FS, string, error)

// LoadREST loads table, a dotted identifier, its last part the table's name and the
// others its namespace's levels, from the REST catalog at base, through client
// (http.DefaultClient where nil); warehouse, where set, is sent to the config
// endpoint. A table not of a local location is read through storage, and refused
// where storage is nil.
func LoadREST(ctx context.Context, client *http.Client, base, warehouse, table string, storage Storage) (*Table, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if client == nil {
		client = http.DefaultClient
	}
	levels := strings.Split(table, ".")
	for _, l := range levels {
		if l == "" {
			return nil, uerr.New(uerr.KindValue, "scan_iceberg", "%q is no table's identifier", table).
				Hint("a table of a catalog is named namespace.table, its namespace's levels dotted: db.events")
		}
	}
	if len(levels) < 2 {
		return nil, uerr.New(uerr.KindValue, "scan_iceberg", "%q names no namespace", table).
			Hint("a table of a catalog is named namespace.table, its namespace's levels dotted: db.events")
	}
	base = strings.TrimSuffix(base, "/")
	if u, err := url.Parse(base); err != nil || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, uerr.New(uerr.KindValue, "scan_iceberg", "%q is no catalog's http or https URI", base)
	}
	q := ""
	if warehouse != "" {
		q = "?warehouse=" + url.QueryEscape(warehouse)
	}
	var cfg struct {
		Defaults  map[string]string `json:"defaults"`
		Overrides map[string]string `json:"overrides"`
	}
	if err := getJSON(ctx, client, base+"/v1/config"+q, &cfg); err != nil {
		return nil, err
	}
	prefix := cfg.Defaults["prefix"]
	if p, ok := cfg.Overrides["prefix"]; ok {
		prefix = p
	}
	path := base + "/v1/"
	if p := strings.Trim(prefix, "/"); p != "" {
		path += p + "/"
	}
	// A namespace's levels are joined by the unit separator, and each part is
	// escaped as a form value, as Iceberg's Java client escapes it (RESTUtil).
	ns := url.QueryEscape(strings.Join(levels[:len(levels)-1], "\x1f"))
	path += "namespaces/" + ns + "/tables/" + url.QueryEscape(levels[len(levels)-1])
	var res struct {
		MetadataLocation string            `json:"metadata-location"`
		Metadata         json.RawMessage   `json:"metadata"`
		Config           map[string]string `json:"config"`
	}
	if err := getJSON(ctx, client, path, &res); err != nil {
		return nil, err
	}
	where := res.MetadataLocation
	if where == "" {
		where = table
	}
	if len(res.Metadata) == 0 || string(res.Metadata) == "null" {
		return nil, uerr.New(uerr.KindValue, "scan_iceberg", "the catalog's answer for %s holds no metadata", table)
	}
	t, err := parse(where, res.Metadata)
	if err != nil {
		return nil, err
	}
	loc := t.Meta.Location
	if storage == nil {
		if _, err := LocalPath(loc); err != nil {
			return nil, uerr.New(uerr.KindUnsupported, "scan_iceberg",
				"%s lies at %s, and no storage is given to read it in", table, loc).
				Hint("IcebergCatalog.Storage gives the fs.FS a table's files are read in")
		}
		return t, nil
	}
	fsys, dir, err := storage(ctx, loc, res.Config)
	if err != nil {
		return nil, uerr.Wrap(err, uerr.KindIO, "scan_iceberg", "the storage of %s, at %s", table, loc)
	}
	if fsys == nil {
		return t, nil
	}
	if !fs.ValidPath(dir) {
		return nil, uerr.New(uerr.KindValue, "scan_iceberg", "the storage of %s gave %q, no path in an fs.FS", table, dir)
	}
	t.FS, t.root = fsys, dir
	return t, nil
}

// getJSON decodes into the JSON the catalog answers a GET of u with. An answer not
// of status 2xx is an error, of the message of its error body where it has one.
func getJSON(ctx context.Context, client *http.Client, u string, into any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return uerr.Wrap(err, uerr.KindValue, "scan_iceberg", "a request of the catalog")
	}
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return uerr.Wrap(err, uerr.KindIO, "scan_iceberg", "asking the catalog for %s", req.URL.Path)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxMetadataBytes+1))
	if err != nil {
		return uerr.Wrap(err, uerr.KindIO, "scan_iceberg", "reading the catalog's answer for %s", req.URL.Path)
	}
	if len(b) > maxMetadataBytes {
		return uerr.New(uerr.KindValue, "scan_iceberg", "the catalog's answer for %s is larger than %d bytes",
			req.URL.Path, maxMetadataBytes)
	}
	if resp.StatusCode/100 != 2 {
		var e struct {
			Error struct {
				Message string `json:"message"`
				Type    string `json:"type"`
			} `json:"error"`
		}
		msg := strings.TrimSpace(string(b))
		if json.Unmarshal(b, &e) == nil && e.Error.Message != "" {
			msg = strings.TrimSpace(e.Error.Type + ": " + e.Error.Message)
		}
		if len(msg) > 300 {
			msg = strings.ToValidUTF8(msg[:300], "") + "…"
		}
		return uerr.New(uerr.KindIO, "scan_iceberg", "the catalog answered %s for %s: %s", resp.Status, req.URL.Path, msg)
	}
	if err := json.Unmarshal(b, into); err != nil {
		return uerr.Wrap(err, uerr.KindValue, "scan_iceberg", "the catalog's answer for %s", req.URL.Path)
	}
	return nil
}
