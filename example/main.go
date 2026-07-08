// Command example demonstrates the basic leasequeue reserve/claim lifecycle:
// one worker reserves an item, "crashes" without claiming it, and a second
// worker recovers it once the lease expires.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/hairglasses-studio/leasequeue"
)

func main() {
	dir, err := os.MkdirTemp("", "leasequeue-example")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir)

	ledger := leasequeue.DefaultLedgerPath(dir)
	fmt.Println("ledger:", filepath.Clean(ledger))

	reg, recovered, err := leasequeue.NewRegistry(ledger)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("recovered on startup:", recovered)

	// Start the background reaper so expired reservations get cleaned up
	// even if nobody calls CleanExpired explicitly.
	reaper := leasequeue.StartReaper(context.Background(), reg, 50*time.Millisecond, slog.Default())
	defer reaper.Stop()

	// Worker A reserves item "batch-42" with the shortest allowed TTL (1s
	// is the floor Reserve clamps to), then "crashes" (never calls Claim
	// or Cancel).
	token, err := reg.Reserve("batch-42", "worker-a", time.Second)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("worker-a reserved batch-42, token:", token[:8]+"...")

	// A concurrent attempt by another worker fails immediately.
	if _, err := reg.Reserve("batch-42", "worker-b", time.Second); errors.Is(err, leasequeue.ErrAlreadyReserved) {
		fmt.Println("worker-b's early attempt correctly rejected:", err)
	}

	// Simulate worker-a's crash: nobody ever presents `token` to Claim.
	// Wait past the TTL so the lease is dead. Real callers just let the
	// reaper run in the background — this sleep exists purely so the demo
	// output above is deterministic.
	time.Sleep(1200 * time.Millisecond)

	// worker-b can now cleanly reserve and claim the same item.
	token2, err := reg.Reserve("batch-42", "worker-b", time.Second)
	if err != nil {
		log.Fatal(err)
	}
	res, err := reg.Claim("batch-42", token2)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("worker-b claimed batch-42 (status=%s, claimed_at=%s)\n", res.Status, res.ClaimedAt.Format(time.RFC3339))

	// The original (stale) token from worker-a can never claim anything —
	// it's a fencing token, not a bearer credential.
	if _, err := reg.Claim("batch-42", token); err != nil {
		fmt.Println("worker-a's stale token correctly rejected:", err)
	}
}
