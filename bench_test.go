package leasequeue

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

func benchRegistry(b *testing.B) *Registry {
	b.Helper()
	r, _, err := NewRegistry(filepath.Join(b.TempDir(), "reservations.jsonl"))
	if err != nil {
		b.Fatal(err)
	}
	return r
}

func benchIDs(n int) []string {
	ids := make([]string, n)
	for i := range ids {
		ids[i] = fmt.Sprintf("tranche-%d", i)
	}
	return ids
}

// BenchmarkReserve measures acquiring a lease on a new item: one ledger
// append and one map insert.
func BenchmarkReserve(b *testing.B) {
	r := benchRegistry(b)
	ids := benchIDs(b.N)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := r.ReserveFenced(ids[i], "agent", time.Hour); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkRefresh measures renewing one live lease: one ledger append.
func BenchmarkRefresh(b *testing.B) {
	r := benchRegistry(b)
	res, err := r.ReserveFenced("tranche", "agent", time.Hour)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := r.RefreshFenced("tranche", res.Token, res.Fence, time.Hour); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkCancel measures releasing a lease: one ledger append and one map
// delete. The leases are taken before the timer starts.
func BenchmarkCancel(b *testing.B) {
	r := benchRegistry(b)
	ids := benchIDs(b.N)
	tokens := make([]string, b.N)
	fences := make([]uint64, b.N)
	for i, id := range ids {
		res, err := r.ReserveFenced(id, "agent", time.Hour)
		if err != nil {
			b.Fatal(err)
		}
		tokens[i], fences[i] = res.Token, res.Fence
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := r.CancelFenced(ids[i], tokens[i], fences[i]); err != nil {
			b.Fatal(err)
		}
	}
}
