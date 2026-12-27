package main

import "testing"

func TestFencedAcceptsExactlyOneWrite(t *testing.T) {
	for _, n := range []int{1, 2, 8, 32} {
		for round := 0; round < 20; round++ {
			o, err := run(n, true, t.TempDir())
			if err != nil {
				t.Fatalf("workers=%d: %v", n, err)
			}
			if o.Accepted != 1 || o.Rejected != n-1 || o.StaleErrors != n-1 {
				t.Fatalf("workers=%d round=%d: accepted=%d rejected=%d stale=%d, want 1, %d, %d",
					n, round, o.Accepted, o.Rejected, o.StaleErrors, n-1, n-1)
			}
			if o.Overwritten != 0 || o.StaleAccepted != 0 || !o.CurrentHolderAccepted {
				t.Fatalf("workers=%d round=%d: overwritten=%d currentHolder=%t, want 0 and true",
					n, round, o.Overwritten, o.CurrentHolderAccepted)
			}
		}
	}
}

func TestUnfencedAcceptsEveryWrite(t *testing.T) {
	for _, n := range []int{2, 8, 32} {
		for round := 0; round < 20; round++ {
			o, err := run(n, false, t.TempDir())
			if err != nil {
				t.Fatalf("workers=%d: %v", n, err)
			}
			if o.Accepted != n || o.Rejected != 0 || o.Overwritten != n-1 || o.StaleAccepted != n-1 {
				t.Fatalf("workers=%d round=%d: accepted=%d rejected=%d overwritten=%d stale=%d, want %d, 0, %d, %d",
					n, round, o.Accepted, o.Rejected, o.Overwritten, o.StaleAccepted, n, n-1, n-1)
			}
		}
	}
}

func TestSingleWorkerIsTheSameEitherWay(t *testing.T) {
	for _, fenced := range []bool{false, true} {
		o, err := run(1, fenced, t.TempDir())
		if err != nil || o.Accepted != 1 || o.Overwritten != 0 {
			t.Fatalf("fenced=%t: %+v, %v", fenced, o, err)
		}
	}
}

func TestRejectsZeroWorkers(t *testing.T) {
	for _, n := range []int{0, -3} {
		if _, err := run(n, true, t.TempDir()); err == nil {
			t.Fatalf("workers=%d: want an error", n)
		}
	}
}
