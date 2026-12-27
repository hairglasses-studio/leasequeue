// Command race shows what the fence token changes when several workers act on
// one item. N workers take turns holding a lease on the same item, each one
// after the previous lease expired, so N-1 of them are stale holders. All N
// then write at once, released together by a barrier. In fenced mode each
// worker checks its fence against the registry before the write; in unfenced
// mode it does not. The storage is a mutex-guarded log, so the lost writes are
// storage-level overwrites and not data races.
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/hairglasses-studio/leasequeue"
)

const item = "batch-42"

type clock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

type write struct {
	worker int
	fence  uint64
}

// store holds the result for one item. Every accepted write replaces the
// previous result, as a plain "write output file" step would.
type store struct {
	mu     sync.Mutex
	writes []write
}

func (s *store) put(w write) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.writes = append(s.writes, w)
}

type outcome struct {
	Fenced      bool
	Workers     int
	Accepted    int
	Rejected    int
	StaleErrors int
	Overwritten int
	// StaleAccepted counts accepted writes from workers whose lease had
	// already expired and been taken over.
	StaleAccepted int
	// CurrentHolderAccepted is true when the one worker whose lease is
	// still live had its write accepted.
	CurrentHolderAccepted bool
}

func run(workers int, fenced bool, dir string) (outcome, error) {
	if workers < 1 {
		return outcome{}, errors.New("race: need at least one worker")
	}
	clk := &clock{now: time.Date(2026, 5, 10, 12, 0, 0, 0, time.UTC)}
	reg, _, err := leasequeue.NewRegistry(filepath.Join(dir, "reservations.jsonl"), leasequeue.WithClock(clk.Now))
	if err != nil {
		return outcome{}, err
	}

	const ttl = time.Second
	leases := make([]*leasequeue.Reservation, workers)
	for i := 0; i < workers; i++ {
		name := fmt.Sprintf("worker-%d", i+1)
		if i > 0 {
			// The previous holder is paused but its lease is still live.
			if _, err := reg.Reserve(item, name, ttl); !errors.Is(err, leasequeue.ErrAlreadyReserved) {
				return outcome{}, fmt.Errorf("race: %s early reserve: err = %v, want ErrAlreadyReserved", name, err)
			}
			clk.Advance(2 * ttl)
		}
		res, err := reg.ReserveFenced(item, name, ttl)
		if err != nil {
			return outcome{}, fmt.Errorf("race: %s reserve: %w", name, err)
		}
		leases[i] = res
	}

	st := &store{}
	var ready, done sync.WaitGroup
	start := make(chan struct{})
	var mu sync.Mutex
	out := outcome{Fenced: fenced, Workers: workers}
	for i := 0; i < workers; i++ {
		ready.Add(1)
		done.Add(1)
		go func(n int, res *leasequeue.Reservation) {
			defer done.Done()
			ready.Done()
			<-start
			if fenced {
				if err := reg.CheckFence(item, res.Fence); err != nil {
					mu.Lock()
					out.Rejected++
					if errors.Is(err, leasequeue.ErrStaleFence) {
						out.StaleErrors++
					}
					mu.Unlock()
					return
				}
			}
			st.put(write{worker: n, fence: res.Fence})
		}(i+1, leases[i])
	}
	ready.Wait()
	close(start)
	done.Wait()

	out.Accepted = len(st.writes)
	if out.Accepted > 0 {
		out.Overwritten = out.Accepted - 1
	}
	for _, w := range st.writes {
		if w.worker == workers {
			out.CurrentHolderAccepted = true
		} else {
			out.StaleAccepted++
		}
	}
	return out, nil
}

func report(o outcome) {
	mode := "without fence check"
	if o.Fenced {
		mode = "with fence check   "
	}
	fmt.Printf("%s: %d workers, %d writes accepted (%d from expired holders), %d rejected (%d stale-fence), %d results overwritten\n",
		mode, o.Workers, o.Accepted, o.StaleAccepted, o.Rejected, o.StaleErrors, o.Overwritten)
}

func main() {
	workers := flag.Int("workers", 8, "number of workers racing for one item")
	flag.Parse()

	dir, err := os.MkdirTemp("", "leasequeue-race")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer os.RemoveAll(dir)

	for _, fenced := range []bool{false, true} {
		sub, err := os.MkdirTemp(dir, "run")
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		o, err := run(*workers, fenced, sub)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		report(o)
	}
}
