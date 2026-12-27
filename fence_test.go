package leasequeue

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func reopen(t *testing.T, path string, clock *fakeClock) *Registry {
	t.Helper()
	r, _, err := NewRegistry(path, WithClock(clock.Now))
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	return r
}

func mustReserve(t *testing.T, r *Registry, id, agent string) *Reservation {
	t.Helper()
	res, err := r.ReserveFenced(id, agent, time.Minute)
	if err != nil {
		t.Fatalf("ReserveFenced(%s): %v", id, err)
	}
	return res
}

func TestFence_MonotonicAcrossReserveExpireReReserve(t *testing.T) {
	clock := newClock()
	r := newTestRegistry(t, clock)

	a := mustReserve(t, r, "t1", "agent-a")
	if a.Fence == 0 {
		t.Fatalf("first fence must be non-zero, got %d", a.Fence)
	}
	b := mustReserve(t, r, "t2", "agent-b")
	if b.Fence <= a.Fence {
		t.Fatalf("fence not increasing across tranches: %d then %d", a.Fence, b.Fence)
	}

	clock.Advance(2 * time.Minute)
	if n, err := r.CleanExpired(); err != nil || n != 2 {
		t.Fatalf("CleanExpired = %d, %v", n, err)
	}
	c := mustReserve(t, r, "t1", "agent-c")
	if c.Fence <= b.Fence {
		t.Fatalf("re-reserve after expiry did not increase fence: %d then %d", b.Fence, c.Fence)
	}

	if _, err := r.Claim("t1", c.Token); err != nil {
		t.Fatalf("claim: %v", err)
	}
	d := mustReserve(t, r, "t1", "agent-d")
	if d.Fence <= c.Fence {
		t.Fatalf("re-reserve after claim did not increase fence: %d then %d", c.Fence, d.Fence)
	}
}

func TestFence_SurvivesCloseAndReopen(t *testing.T) {
	clock := newClock()
	path := filepath.Join(t.TempDir(), "reservations.jsonl")
	r := reopen(t, path, clock)

	a := mustReserve(t, r, "t1", "agent-a")
	b := mustReserve(t, r, "t2", "agent-b")
	if _, err := r.Claim("t2", b.Token); err != nil {
		t.Fatalf("claim: %v", err)
	}
	if err := r.Cancel("t1", a.Token); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	// Both tranches now sit in terminal states: the next fence must still
	// come from the whole ledger, not only from live reservations.

	r2 := reopen(t, path, clock)
	c := mustReserve(t, r2, "t3", "agent-c")
	if c.Fence <= b.Fence {
		t.Fatalf("fence went backwards across reopen: %d then %d", b.Fence, c.Fence)
	}
	if err := r2.CheckFence("t1", a.Fence); err != nil {
		t.Fatalf("holder fence equal to newest must pass after reopen: %v", err)
	}
	d := mustReserve(t, r2, "t1", "agent-d")
	if err := r2.CheckFence("t1", a.Fence); !errors.Is(err, ErrStaleFence) {
		t.Fatalf("old fence for t1 after newer holder: err = %v, want ErrStaleFence", err)
	}
	if d.Fence <= c.Fence {
		t.Fatalf("fence not increasing after reopen: %d then %d", c.Fence, d.Fence)
	}
}

func TestFence_StaleHolderRejected(t *testing.T) {
	clock := newClock()
	r := newTestRegistry(t, clock)

	old := mustReserve(t, r, "t1", "zombie")
	clock.Advance(2 * time.Minute)
	fresh := mustReserve(t, r, "t1", "new-holder")

	if _, err := r.RefreshFenced("t1", old.Token, old.Fence, time.Minute); !errors.Is(err, ErrStaleFence) {
		t.Fatalf("stale refresh: err = %v, want ErrStaleFence", err)
	}
	if _, err := r.ClaimFenced("t1", old.Token, old.Fence); !errors.Is(err, ErrStaleFence) {
		t.Fatalf("stale claim: err = %v, want ErrStaleFence", err)
	}
	if err := r.CancelFenced("t1", old.Token, old.Fence); !errors.Is(err, ErrStaleFence) {
		t.Fatalf("stale cancel: err = %v, want ErrStaleFence", err)
	}
	if !r.IsActive("t1") {
		t.Fatalf("stale calls must not disturb the newer holder")
	}

	// The newer holder is unaffected, and still stale-checked once it is done.
	if _, err := r.RefreshFenced("t1", fresh.Token, fresh.Fence, time.Minute); err != nil {
		t.Fatalf("current holder refresh: %v", err)
	}
	if _, err := r.ClaimFenced("t1", fresh.Token, fresh.Fence); err != nil {
		t.Fatalf("current holder claim: %v", err)
	}
	if _, err := r.ClaimFenced("t1", old.Token, old.Fence); !errors.Is(err, ErrStaleFence) {
		t.Fatalf("stale claim after newer claim: err = %v, want ErrStaleFence", err)
	}
}

func TestFence_ConcurrentReserversSeeUniqueIncreasingFences(t *testing.T) {
	clock := newClock()
	r := newTestRegistry(t, clock)

	const workers, per = 8, 10
	var mu sync.Mutex
	seen := make(map[uint64]bool)
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			var last uint64
			for i := 0; i < per; i++ {
				res, err := r.ReserveFenced(fmt.Sprintf("t-%d-%d", w, i), "agent", time.Minute)
				if err != nil {
					errs <- err
					return
				}
				if res.Fence <= last {
					errs <- fmt.Errorf("worker %d saw fence %d after %d", w, res.Fence, last)
					return
				}
				last = res.Fence
				mu.Lock()
				if seen[res.Fence] {
					mu.Unlock()
					errs <- fmt.Errorf("duplicate fence %d", res.Fence)
					return
				}
				seen[res.Fence] = true
				mu.Unlock()
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	if len(seen) != workers*per {
		t.Fatalf("got %d distinct fences, want %d", len(seen), workers*per)
	}
}

func TestFence_OldLedgerWithoutFencesLoads(t *testing.T) {
	clock := newClock()
	path := filepath.Join(t.TempDir(), "reservations.jsonl")
	old := `{"tranche_id":"legacy","agent_id":"agent-old","token":"0123456789abcdef0123456789abcdef","created_at":"2026-05-10T12:00:00Z","expires_at":"2026-05-10T13:00:00Z","status":"reserved"}` + "\n"
	if err := os.WriteFile(path, []byte(old), 0o600); err != nil {
		t.Fatal(err)
	}

	r, recovered, err := NewRegistry(path, WithClock(clock.Now))
	if err != nil || recovered != 1 {
		t.Fatalf("NewRegistry = %d, %v; want 1 recovered", recovered, err)
	}
	if !r.IsActive("legacy") {
		t.Fatalf("legacy reservation not recovered")
	}
	if _, err := r.RefreshFenced("legacy", "0123456789abcdef0123456789abcdef", 0, time.Minute); err != nil {
		t.Fatalf("legacy holder with fence 0 must still refresh: %v", err)
	}
	next := mustReserve(t, r, "other", "agent-new")
	if next.Fence != 1 {
		t.Fatalf("first fence after an unfenced ledger = %d, want 1", next.Fence)
	}
}

func TestFenceGuard_RejectsOlderFence(t *testing.T) {
	g := NewFenceGuard()
	if err := g.CheckFence("file-a", 5); err != nil {
		t.Fatalf("first write: %v", err)
	}
	if err := g.CheckFence("file-a", 5); err != nil {
		t.Fatalf("same holder second write: %v", err)
	}
	if err := g.CheckFence("file-a", 4); !errors.Is(err, ErrStaleFence) {
		t.Fatalf("older fence: err = %v, want ErrStaleFence", err)
	}
	if err := g.CheckFence("file-b", 1); err != nil {
		t.Fatalf("fences are tracked per resource: %v", err)
	}
	if err := g.CheckFence("file-a", 9); err != nil {
		t.Fatalf("newer fence: %v", err)
	}
}

func TestReservation_Refresh_ExtendsExpiryAndKeepsFence(t *testing.T) {
	clock := newClock()
	r := newTestRegistry(t, clock)
	res := mustReserve(t, r, "t1", "agent-a")

	clock.Advance(50 * time.Second)
	refreshed, err := r.Refresh("t1", res.Token, 10*time.Minute)
	if err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	if want := clock.Now().Add(10 * time.Minute); !refreshed.ExpiresAt.Equal(want) {
		t.Fatalf("ExpiresAt = %v, want %v", refreshed.ExpiresAt, want)
	}
	if refreshed.Fence != res.Fence {
		t.Fatalf("refresh changed the fence: %d to %d", res.Fence, refreshed.Fence)
	}

	clock.Advance(2 * time.Minute)
	if !r.IsActive("t1") {
		t.Fatalf("refreshed reservation expired at the old deadline")
	}
	if _, err := r.Refresh("t1", "wrong-token", time.Minute); !errors.Is(err, ErrInvalidToken) {
		t.Fatalf("wrong token: err = %v, want ErrInvalidToken", err)
	}
	clock.Advance(20 * time.Minute)
	if _, err := r.Refresh("t1", res.Token, time.Minute); !errors.Is(err, ErrExpired) {
		t.Fatalf("expired refresh: err = %v, want ErrExpired", err)
	}
}

func TestReservation_ReReserveAfterClaim_Succeeds(t *testing.T) {
	clock := newClock()
	r := newTestRegistry(t, clock)
	first := mustReserve(t, r, "t1", "agent-a")
	if _, err := r.Claim("t1", first.Token); err != nil {
		t.Fatalf("claim: %v", err)
	}
	second, err := r.ReserveFenced("t1", "agent-b", time.Minute)
	if err != nil {
		t.Fatalf("re-reserve after claim: %v", err)
	}
	if second.Token == first.Token || second.Fence <= first.Fence {
		t.Fatalf("second holder must get a new token and a larger fence: %+v vs %+v", first, second)
	}
	if _, err := r.Claim("t1", first.Token); !errors.Is(err, ErrInvalidToken) {
		t.Fatalf("first holder token after re-reserve: err = %v, want ErrInvalidToken", err)
	}
}
