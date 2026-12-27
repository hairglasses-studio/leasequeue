package leasequeue

import (
	"errors"
	"path/filepath"
	"testing"
	"time"
)

// An expired holder is replaced by a newer one; the registry is then closed
// and reopened from the ledger file. The old holder must still be refused by
// the persisted fence, and the new holder must still work.
func TestFence_StaleHolderRejectedAfterReopen(t *testing.T) {
	for _, newHolderClaimsFirst := range []bool{false, true} {
		name := "new holder live at reopen"
		if newHolderClaimsFirst {
			name = "new holder claimed before reopen"
		}
		t.Run(name, func(t *testing.T) {
			clock := newClock()
			path := filepath.Join(t.TempDir(), "reservations.jsonl")
			r := reopen(t, path, clock)

			old := mustReserve(t, r, "t1", "zombie")
			clock.Advance(2 * time.Minute)
			fresh := mustReserve(t, r, "t1", "new-holder")
			if fresh.Fence <= old.Fence {
				t.Fatalf("fresh fence %d not above old fence %d", fresh.Fence, old.Fence)
			}
			if newHolderClaimsFirst {
				if _, err := r.ClaimFenced("t1", fresh.Token, fresh.Fence); err != nil {
					t.Fatalf("new holder claim: %v", err)
				}
			}

			r2 := reopen(t, path, clock)

			if err := r2.CheckFence("t1", old.Fence); !errors.Is(err, ErrStaleFence) {
				t.Fatalf("CheckFence(old) after reopen: err = %v, want ErrStaleFence", err)
			}
			if _, err := r2.RefreshFenced("t1", old.Token, old.Fence, time.Minute); !errors.Is(err, ErrStaleFence) {
				t.Fatalf("RefreshFenced(old) after reopen: err = %v, want ErrStaleFence", err)
			}
			if _, err := r2.ClaimFenced("t1", old.Token, old.Fence); !errors.Is(err, ErrStaleFence) {
				t.Fatalf("ClaimFenced(old) after reopen: err = %v, want ErrStaleFence", err)
			}
			if err := r2.CancelFenced("t1", old.Token, old.Fence); !errors.Is(err, ErrStaleFence) {
				t.Fatalf("CancelFenced(old) after reopen: err = %v, want ErrStaleFence", err)
			}

			if newHolderClaimsFirst {
				return
			}
			if !r2.IsActive("t1") {
				t.Fatalf("stale calls after reopen must not disturb the new holder")
			}
			if err := r2.CheckFence("t1", fresh.Fence); err != nil {
				t.Fatalf("CheckFence(new) after reopen: %v", err)
			}
			if _, err := r2.ClaimFenced("t1", fresh.Token, fresh.Fence); err != nil {
				t.Fatalf("ClaimFenced(new) after reopen: %v", err)
			}
		})
	}
}
