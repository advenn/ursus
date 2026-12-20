package ursus_test

// The v0.10 bar's plans (v0.10-scope.md §7, step 588): PDS-H's 22 queries, as the
// sqlcorpus holds them over its recorded tables, bind to plans with no cross join,
// whose scans read only columns the query names. A property of every plan rather
// than golden text: the bar is the absence of a cross join and of unread columns,
// and text would change with every rule that moves a node.

import (
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/advenn/ursus"
)

func TestSQLPDSHPlans(t *testing.T) {
	f := readOracleGroup(t, "testdata/oracle/sqlcorpus.json")
	word := regexp.MustCompile(`[a-z_][a-z0-9_]*`)
	n := 0
	for _, tc := range f.Cases {
		if !strings.HasPrefix(tc.Name, "pdsh_q") {
			continue
		}
		n++
		t.Run(tc.Name, func(t *testing.T) {
			query, ok := tc.Params["sql"].(string)
			if !ok {
				t.Fatalf("the case holds no sql: %v", tc.Params)
			}
			named := map[string]bool{}
			for _, w := range word.FindAllString(strings.ToLower(query), -1) {
				named[w] = true
			}
			// Each table one frame in memory, so each is one scan whose projection
			// the plan shows.
			sc := ursus.NewSQLContext()
			widths := map[int][]string{} // a table's width: the tables that wide, by name
			everyNamed := map[string]bool{}
			for name, fr := range tc.Inputs {
				df, err := oracleBuild(t, fr.Columns).Collect(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				if err := sc.Register(name, df.Lazy()); err != nil {
					t.Fatal(err)
				}
				widths[len(fr.Columns)] = append(widths[len(fr.Columns)], name)
				everyNamed[name] = true
				for _, c := range fr.Columns {
					everyNamed[name] = everyNamed[name] && named[strings.ToLower(c.Name)]
				}
			}
			lf, err := sc.Execute(t.Context(), query, sqlArgs(t, tc.Params["args"])...)
			if err != nil {
				t.Fatal(err)
			}
			plan, err := lf.Explain(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			for _, line := range strings.Split(plan, "\n") {
				s := strings.TrimSpace(line)
				switch {
				case strings.HasPrefix(s, "JOIN CROSS"):
					t.Errorf("a cross join: %s", s)
				case strings.HasPrefix(s, "projection: *"):
					// Every column read: right only for a table whose every column
					// the query names.
					k, _ := strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(s, "projection: * ("), " cols)"))
					whole := false
					for _, name := range widths[k] {
						whole = whole || everyNamed[name]
					}
					if !whole {
						t.Errorf("a scan reads all %d columns of a table: %s", k, s)
					}
				case strings.HasPrefix(s, "projection: [") || strings.HasPrefix(s, "reads: ["):
					list := s[strings.IndexByte(s, '[')+1 : strings.IndexByte(s, ']')]
					for _, c := range strings.Split(list, ", ") {
						if !named[strings.ToLower(c)] {
							t.Errorf("a scan reads %s, which the query does not name: %s", c, s)
						}
					}
				}
			}
			if t.Failed() {
				t.Logf("the plan:\n%s", plan)
			}
		})
	}
	if n != 22 {
		t.Errorf("the corpus holds %d of PDS-H's queries, not 22", n)
	}
}
