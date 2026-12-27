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
	resA, err := reg.ReserveFenced("batch-42", "worker-a", time.Second)
	if err != nil {
		log.Fatal(err)
	}
	token := resA.Token
	fmt.Printf("worker-a reserved batch-42, token: %s... fence: %d\n", token[:8], resA.Fence)

	// The downstream resource (here an in-process guard) remembers the
	// highest fence it has accepted and refuses anything older.
	guard := leasequeue.NewFenceGuard()
	if err := guard.CheckFence("batch-42-output", resA.Fence); err == nil {
		fmt.Println("downstream accepted worker-a write, fence:", resA.Fence)
	}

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
	resB, err := reg.ReserveFenced("batch-42", "worker-b", time.Second)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("worker-b reserved batch-42, fence:", resB.Fence)
	if err := guard.CheckFence("batch-42-output", resB.Fence); err == nil {
		fmt.Println("downstream accepted worker-b write, fence:", resB.Fence)
	}
	res, err := reg.ClaimFenced("batch-42", resB.Token, resB.Fence)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("worker-b claimed batch-42 (status=%s, claimed_at=%s)\n", res.Status, res.ClaimedAt.Format(time.RFC3339))

	// worker-a wakes up late. The registry refuses its claim with a stale
	// fence, and the downstream resource refuses its write.
	if _, err := reg.ClaimFenced("batch-42", token, resA.Fence); errors.Is(err, leasequeue.ErrStaleFence) {
		fmt.Println("worker-a's claim correctly rejected:", err)
	}
	if err := guard.CheckFence("batch-42-output", resA.Fence); errors.Is(err, leasequeue.ErrStaleFence) {
		fmt.Println("downstream rejected worker-a write:", err)
	}
}
