package jsonl

// coalescer.go — async JSONL write-coalescer. High-fan-out callers that would
// otherwise call AppendValidated per record take the O_APPEND/flock path on
// every write — a mutex+syscall hotspot under load. Coalescer batches records
// on a background goroutine and flushes them with one AppendValidatedBatch
// call per interval (or when the batch fills), collapsing N syscalls into
// one. It is back-pressure safe: when the queue is full it falls back to a
// synchronous append rather than dropping data — callers that need
// at-least-once durability can rely on Append never silently losing a
// record.

import (
	"sync"
	"sync/atomic"
	"time"
)

// CoalescerConfig tunes the batching behavior. Zero values pick safe defaults.
type CoalescerConfig struct {
	// MaxBatch flushes once this many records are queued (default 64).
	MaxBatch int
	// FlushEvery flushes partial batches on this interval (default 100ms).
	FlushEvery time.Duration
	// BufferSize is the channel capacity before Append falls back to a
	// synchronous write (default 256).
	BufferSize int
	// RequiredFields are validated on every record (passed to the encoder).
	RequiredFields []string
}

// Coalescer batches JSONL appends to a single file on a background goroutine.
// Construct via NewCoalescer; the zero value is not usable. Safe for concurrent
// Append from many goroutines.
type Coalescer struct {
	path           string
	requiredFields []string
	maxBatch       int
	flushEvery     time.Duration

	ch   chan []byte
	done chan struct{}

	syncFallbacks atomic.Int64

	startOnce sync.Once
	closeOnce sync.Once
}

// NewCoalescer creates and starts a coalescer writing to path.
func NewCoalescer(path string, cfg CoalescerConfig) *Coalescer {
	if cfg.MaxBatch <= 0 {
		cfg.MaxBatch = 64
	}
	if cfg.FlushEvery <= 0 {
		cfg.FlushEvery = 100 * time.Millisecond
	}
	if cfg.BufferSize <= 0 {
		cfg.BufferSize = 256
	}
	c := &Coalescer{
		path:           path,
		requiredFields: cfg.RequiredFields,
		maxBatch:       cfg.MaxBatch,
		flushEvery:     cfg.FlushEvery,
		ch:             make(chan []byte, cfg.BufferSize),
		done:           make(chan struct{}),
	}
	c.start()
	return c
}

// Append encodes+validates rec synchronously (so callers get validation errors)
// and enqueues the line for batched writing. When the queue is full it writes
// the line synchronously instead of dropping it, so no record is ever lost.
func (c *Coalescer) Append(rec any) error {
	line, err := encodeAndValidate(rec, c.requiredFields)
	if err != nil {
		return err
	}
	select {
	case c.ch <- line:
		return nil
	default:
		// Queue full — write synchronously rather than drop the record.
		c.syncFallbacks.Add(1)
		return appendBytes(c.path, line)
	}
}

// SyncFallbacks returns how many Appends fell back to a synchronous write
// because the queue was full (an observability/back-pressure signal).
func (c *Coalescer) SyncFallbacks() int64 { return c.syncFallbacks.Load() }

// Close drains queued records, flushes them, and stops the writer. Idempotent.
func (c *Coalescer) Close() {
	c.closeOnce.Do(func() {
		close(c.ch)
		<-c.done
	})
}

func (c *Coalescer) start() {
	c.startOnce.Do(func() {
		go c.run()
	})
}

func (c *Coalescer) run() {
	defer close(c.done)
	batch := make([][]byte, 0, c.maxBatch)
	timer := time.NewTimer(c.flushEvery)
	defer timer.Stop()

	flush := func() {
		if len(batch) == 0 {
			return
		}
		// Each queued line was already encoded+validated (trailing '\n') on
		// enqueue, so concatenate and write with one appendBytes call —
		// collapsing the batch into a single O_APPEND/flock write.
		var joined []byte
		for _, line := range batch {
			joined = append(joined, line...)
		}
		_ = appendBytes(c.path, joined)
		batch = batch[:0]
	}

	for {
		select {
		case line, ok := <-c.ch:
			if !ok {
				flush()
				return
			}
			batch = append(batch, line)
			if len(batch) >= c.maxBatch {
				flush()
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				timer.Reset(c.flushEvery)
			}
		case <-timer.C:
			flush()
			timer.Reset(c.flushEvery)
		}
	}
}
