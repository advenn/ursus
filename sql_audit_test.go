package ursus_test

// The v0.10 pre-release audit (2026-12-20): suspects a recorded corpus case cannot
// show. On the audit branch only; each that fails is a finding.

import (
	"strings"
	"testing"
	"time"

	"github.com/advenn/ursus"
)

// TestAuditChainsBindInTime: a chain of % binds and runs in time. Integer % is
// x - (x // y) * y, which names x twice, and float % names it four times; an
// unshared tree would be 2^24 and 4^12 nodes; BETWEEN names its operand twice.
func TestAuditChainsBindInTime(t *testing.T) {
	between := "v"
	for range 22 {
		between = "CAST(" + between + " BETWEEN 0 AND 5 AS BIGINT)"
	}
	queries := map[string]string{
		"int %":   "SELECT v" + strings.Repeat(" % 7", 24) + " AS x FROM self",
		"float %": "SELECT CAST(v AS DOUBLE)" + strings.Repeat(" % 7", 12) + " AS x FROM self",
		"BETWEEN": "SELECT " + between + " AS x FROM self",
	}
	for name, q := range queries {
		done := make(chan error, 1)
		start := time.Now()
		go func() {
			lf, err := sqlFrame().SQL(t.Context(), q)
			if err == nil {
				_, err = lf.Collect(t.Context())
			}
			done <- err
		}()
		select {
		case err := <-done:
			t.Logf("%s: %v in %v", name, err, time.Since(start))
		case <-time.After(30 * time.Second):
			t.Errorf("%s: still binding or running after 30s", name)
		}
	}
}

// TestAuditZeroSQLContext: the zero SQLContext registers a table without a panic.
func TestAuditZeroSQLContext(t *testing.T) {
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("Register on the zero SQLContext panicked: %v", r)
		}
	}()
	var sc ursus.SQLContext
	if err := sc.Register("t", sqlFrame()); err != nil {
		t.Logf("refused: %v", err)
	}
}
