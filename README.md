# leasequeue

> **Maintenance has ended.** The [v0.1.0 release](https://github.com/hairglasses-studio/leasequeue/releases/tag/v0.1.0) and its original Go module path remain available. No further public releases or security fixes are planned.

[![ci](https://github.com/hairglasses-studio/leasequeue/actions/workflows/ci.yml/badge.svg)](https://github.com/hairglasses-studio/leasequeue/actions/workflows/ci.yml) [![Go Reference](https://pkg.go.dev/badge/github.com/hairglasses-studio/leasequeue.svg)](https://pkg.go.dev/github.com/hairglasses-studio/leasequeue) [![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

A small two-phase reservation (lease) protocol for coordinating exclusive
access to units of work across independent workers: multiple agents, worker
processes, or goroutines racing to claim items from a shared queue. Its state
survives a process crash because every change is appended to a ledger file.
It does not survive losing the end of that file: the ledger is not fsynced
(see "Guarantees and non-goals").

```go
token, err := reg.Reserve("job-42", "worker-a", 60*time.Second)
// ... do the work ...
res, err := reg.Claim("job-42", token)
```

## Why

The naive way to coordinate "only one worker touches this item at a time" is
an in-memory lock or a boolean flag on a shared record. That works fine right
up until a worker crashes, gets OOM-killed, or loses its network connection
mid-task while still holding the lock. Nothing ever releases it, and the
item is stuck forever — or worse, a second worker that never learned about
the first worker's crash picks up the same item, and now two workers are
doing the same work and racing to write results over each other.

This package is built to stop that failure. It was written for setups where
several independent worker agents run in parallel, and a stalled or dead worker
must not block an item or overwrite the next holder's output. Each behaviour
described below names the test that checks it.

The approach is to stop treating "is this held" as something only the holder's
own memory can answer, and instead make every hold:

- **explicit** — a real record, not an implicit side effect of a process
  being alive,
- **time-bounded** — a lease with a TTL, not an indefinite lock, so a dead
  holder's grip expires on its own,
- **durable and replayable** — written to an append-only ledger, so any
  process (including a freshly restarted one) can reconstruct exactly who
  holds what, and since when, without needing the crashed process to have
  said anything on its way out.

## The protocol

Two phases:

1. **`Reserve(id, agent, ttl) → token`** — place a time-bounded hold on
   `id`. If nobody else holds a live reservation on `id`, this succeeds and
   returns a secret token. Until the reservation is claimed, cancelled, or
   its TTL elapses, every other `Reserve("id", ...)` fails with
   `ErrAlreadyReserved`.
2. **`Claim(id, token) → finalize`** — convert the reservation into a
   permanent claim. The caller must present the exact token `Reserve`
   returned. Claim fails with `ErrInvalidToken` if the token doesn't match,
   or `ErrExpired` if the TTL has already elapsed — even if nobody else has
   reserved `id` in the meantime.

`token` is a random per-lease secret: it proves "I am the specific holder that
`Reserve` most recently authorized for this `id`." A worker that crashes
between `Reserve` and `Claim` simply lets the TTL drain; when it (or its
replacement) comes back, its old token is worthless and a fresh `Reserve`
starts the cycle again cleanly.

The **fencing token** is a separate value, `Fence`: a strictly increasing
integer that `ReserveFenced` returns with the token. The registry issues one
counter for all items, writes it to the ledger on every `Reserve`, and
rebuilds it from the whole ledger on startup, so a recovered registry never
issues a number less than or equal to one it issued before. A holder passes
its `Fence` to whatever it writes to, and that resource rejects anything
older than the highest fence it has seen. That is what stops a paused or
partitioned worker whose lease expired from overwriting the newer holder's
output (the standard fencing-token pattern). `ClaimFenced`, `RefreshFenced`
and `CancelFenced` apply the same check inside the registry and return
`ErrStaleFence`; `FenceGuard` is a small downstream helper for the resource
side. `Reserve`, `Claim`, `Cancel` and `Refresh` are unchanged.

Two supporting operations:

- **`Cancel(id, token)`** — release a reservation early, before the TTL
  elapses, when the holder decides not to do the work after all.
- **`Refresh(id, token, ttl)`** — extend a live reservation's TTL in place,
  for a holder still doing long-running work that would otherwise be reaped
  out from under it.

A background **reaper** (`StartReaper`) periodically calls
`Registry.CleanExpired()` so dead reservations don't accumulate; a caller
that doesn't want a background goroutine can call `CleanExpired()` directly
on whatever schedule fits.

## Crash recovery

Every state transition — reserve, claim, cancel, or reap — is appended as a
new line to a JSONL ledger file; the ledger is never rewritten in place, so
it doubles as an audit trail. On `NewRegistry(path)`, the ledger is replayed:
the most recent line per item ID wins, and only reservations that are both
still in the "reserved" state *and* still within their TTL are restored as
active. Anything claimed, cancelled, already expired, or previously reaped
is dropped — those are terminal states and don't come back.

That means a process can crash and restart (a new process opening the same
ledger path once the old one is gone) and correctly recover exactly which
reservations are still live and the highest fence issued, without any of the
participants needing to have shut down cleanly. Ledgers written before
fences existed still load: their lines carry no fence, which reads as zero,
and the first fence issued after loading one is 1.

## How it works

```mermaid
stateDiagram-v2
    [*] --> reserved: Reserve(id, agent, ttl) returns token
    reserved --> reserved: Refresh(id, token, ttl)
    reserved --> claimed: Claim(id, token)
    reserved --> cancelled: Cancel(id, token)
    reserved --> expired: ttl elapsed (checked on every call, reaped by CleanExpired)
    claimed --> [*]
    cancelled --> [*]
    expired --> [*]
```

Where the fence is issued and checked. Worker A stalls and its lease expires;
worker B takes over with a larger fence; A wakes up and its write is refused:

```mermaid
flowchart LR
    A["Worker A (stalled)"]
    B["Worker B (new holder)"]
    R["Registry: lease + fence counter"]
    L[("Ledger: append-only JSONL")]
    C{"fence >= highest seen?"}
    S["Resource (the write)"]
    X["ErrStaleFence: write refused"]
    A -->|"1. Reserve: token, fence 1"| R
    B -->|"2. Reserve after TTL: fence 2"| R
    R -->|"append every change"| L
    L -->|"replay on restart"| R
    A -->|"3. write with fence 1"| C
    B -->|"3. write with fence 2"| C
    R -.->|"highest fence"| C
    C -->|"yes"| S
    C -->|"no"| X
```

The check is `Registry.CheckFence` on the registry side or `FenceGuard` on the
resource side; the caller must make it before each write.

`Registry` (`reservations.go`) keeps an `active` map of live reservations
keyed by tranche ID behind a read-write mutex. `Reserve`, `Claim`, `Cancel`
and `Refresh` first append one validated JSON line to the ledger through
`jsonl.AppendValidated` (`internal/jsonl/jsonl.go`) and only then change the
map, so a failed write returns an error and leaves the in-memory state as it
was.

Invariants the code enforces:

- `Reserve` refuses a second live reservation on the same ID with
  `ErrAlreadyReserved`. It re-checks `ExpiresAt` under the lock, so an
  expired entry never blocks a new holder even if the reaper has not run.
- The token is 16 random bytes (`newToken`). `Claim`, `Cancel` and `Refresh`
  compare it and return `ErrInvalidToken` on a mismatch, `ErrNoReservation`
  if nothing is active, and (`Claim`, `Refresh`) `ErrExpired` past the TTL.
- A TTL under one second is raised to one second.
- `ReserveFenced` sets `Fence` to the registry-wide counter plus one and
  appends the line before raising the counter. `NewRegistry` takes the
  maximum `fence` over every ledger line, terminal ones included, and also
  keeps the maximum per tranche. The `*Fenced` calls compare the presented
  fence with that per-tranche maximum under the same lock as the mutation and
  return `ErrStaleFence` when it is smaller, before looking at the token.
  The counter is per registry rather than per tranche so one number orders
  every holder and one ledger line is enough to restore it.

Failure cases handled:

- **Holder crashes or stalls.** The TTL drains; the next `Reserve` gets a
  new token, and the old token no longer matches or finds no entry.
- **Process restarts.** `NewRegistry` replays the ledger, keeps the last
  record per ID, restores only records still `reserved` and unexpired, and
  skips malformed lines.
- **Concurrent writers.** `internal/jsonl` writes a short line with a single
  `O_APPEND` write and a long line under `flock`. Only the long-line path is
  tested under concurrency, with 50 goroutines in one process
  (`TestConcurrent_NoInterleave`); the short-line path relies on the POSIX
  append guarantee and has no concurrent test, and no test runs several
  processes. The writer never calls `fsync`, so a power loss can lose the last
  lines that the operating system had not yet flushed.

## Installation

```sh
go get github.com/hairglasses-studio/leasequeue
```

## Quickstart

From a fresh clone, with Go installed (the demo takes about 1.2 seconds):

```sh
git clone https://github.com/hairglasses-studio/leasequeue
cd leasequeue
go run ./example
```

Output from a real run (the temporary path, token and times differ per run):

```text
ledger: /tmp/leasequeue-example1749872652/.leasequeue/reservations.jsonl
recovered on startup: 0
worker-a reserved batch-42, token: a4632a8f... fence: 1
downstream accepted worker-a write, fence: 1
worker-b's early attempt correctly rejected: leasequeue: tranche already reserved: tranche=batch-42 held by agent=worker-a until 2026-12-26T22:33:18Z
2026/12/26 14:33:18 INFO leasequeue: reaper cleaned expired reservations path=/tmp/leasequeue-example173077576/.leasequeue/reservations.jsonl cleaned=1
worker-b reserved batch-42, fence: 2
downstream accepted worker-b write, fence: 2
worker-b claimed batch-42 (status=claimed, claimed_at=2026-12-26T14:33:19-08:00)
worker-a's claim correctly rejected: leasequeue: stale fence, a newer holder has taken this tranche: tranche=batch-42 fence=1 newest=2
downstream rejected worker-a write: leasequeue: stale fence, a newer holder has taken this tranche: resource=batch-42-output fence=1 highest=2
```

The checks are `./ci.sh` (`go vet ./...` and `go test -count=1 ./...`).

## Race demo: with and without the fence check

`example/race` runs N workers against one item, twice. The workers take
turns holding the lease (each takes over after the previous lease expired, on
a fake clock, so there are no sleeps), which leaves N-1 stale holders and one
current holder. A barrier then releases all N to write at once. In the fenced
run each worker calls `Registry.CheckFence` with its fence before writing; in
the unfenced run it writes without the check. The store is a mutex-guarded
log, so the lost results are overwrites in the store, not data races.

```sh
go run ./example/race
```

Output from a real run (`go version go1.27.5 linux/amd64`, default 8 workers;
the counts are the same on every run):

```text
without fence check: 8 workers, 8 writes accepted (7 from expired holders), 0 rejected (0 stale-fence), 7 results overwritten
with fence check   : 8 workers, 1 writes accepted (0 from expired holders), 7 rejected (7 stale-fence), 0 results overwritten
```

`go test -race ./example/race` asserts these counts for 2, 8 and 32 workers
(and 1 worker in the fenced test), 20 rounds each
(`TestFencedAcceptsExactlyOneWrite`, `TestUnfencedAcceptsEveryWrite`). With the fence check removed from the demo,
the fenced test fails with `accepted=2 rejected=0 stale=0, want 1, 1, 1`.

Limits: the demo checks the fence and then writes in two steps, and no new
lease is taken after the barrier, so nothing moves between the two. A real
resource needs the check and the write to be one atomic step, which is what
`FenceGuard` does. The demo runs in one process and does not test timing,
crashes or a slow disk.

## Benchmarks

`bench_test.go` times the three lease operations on a real ledger file:
`BenchmarkReserve` (acquire a new item), `BenchmarkRefresh` (renew a live
lease) and `BenchmarkCancel` (release; the leases are taken before the timer
starts). Each operation is one ledger append plus a map update, and the file is
opened and closed on every call.

```sh
go test -run '^$' -bench . -benchtime=2s -count=3 .
```

Output from one run (`go version go1.27.5 linux/amd64`, ledger in a
temporary directory on tmpfs, other jobs running on the host):

```text
cpu: AMD RYZEN AI MAX+ 395 w/ Radeon 8060S
BenchmarkReserve-8   	  148410	     15650 ns/op	    2832 B/op	      43 allocs/op
BenchmarkReserve-8   	  146757	     15668 ns/op	    2834 B/op	      43 allocs/op
BenchmarkReserve-8   	  153241	     15626 ns/op	    2826 B/op	      43 allocs/op
BenchmarkRefresh-8   	  167355	     15528 ns/op	    2364 B/op	      38 allocs/op
BenchmarkRefresh-8   	  146738	     15191 ns/op	    2363 B/op	      38 allocs/op
BenchmarkRefresh-8   	  161472	     16135 ns/op	    2365 B/op	      38 allocs/op
BenchmarkCancel-8    	  162368	     14770 ns/op	    3108 B/op	      44 allocs/op
BenchmarkCancel-8    	  167432	     13100 ns/op	    3108 B/op	      44 allocs/op
BenchmarkCancel-8    	  177490	     15109 ns/op	    3108 B/op	      44 allocs/op
```

Each operation took about 13 to 16 microseconds. The spread across the three
runs of one benchmark was at most 15 percent (`BenchmarkCancel`, 13100 to
15109 ns/op). Limits: the ledger is never fsynced, and tmpfs has no disk, so
these figures say nothing about a real disk; one registry and one goroutine
only, so there is no contention figure; one machine, one run.

## Usage

```go
package main

import (
	"context"
	"log/slog"
	"time"

	"github.com/hairglasses-studio/leasequeue"
)

func main() {
	reg, recovered, err := leasequeue.NewRegistry("/var/lib/myapp/reservations.jsonl")
	if err != nil {
		panic(err)
	}
	_ = recovered // count of reservations restored from a previous run

	// Optional: run a background reaper so expired reservations don't
	// linger in the active map.
	reaper := leasequeue.StartReaper(context.Background(), reg, 30*time.Second, slog.Default())
	defer reaper.Stop()

	token, err := reg.Reserve("job-42", "worker-a", 60*time.Second)
	if err != nil {
		// e.g. errors.Is(err, leasequeue.ErrAlreadyReserved)
		panic(err)
	}

	// ... do the work for job-42 ...

	if _, err := reg.Claim("job-42", token); err != nil {
		// e.g. errors.Is(err, leasequeue.ErrExpired) if the work ran too long
		panic(err)
	}
}
```

See [`example/main.go`](example/main.go) for a runnable demonstration of the
reserve → crash → recover → claim cycle, including a stale holder rejected by
both the registry and a downstream `FenceGuard`.

The fenced form of the usage above:

```go
res, err := reg.ReserveFenced("job-42", "worker-a", 60*time.Second)
// ... do the work, and send res.Fence with every write to the resource ...
if err := guard.CheckFence("job-42-output", res.Fence); err != nil {
	// errors.Is(err, leasequeue.ErrStaleFence): a newer holder exists, stop
}
_, err = reg.ClaimFenced("job-42", res.Token, res.Fence)
```

## Errors

| Error               | When |
|---------------------|------|
| `ErrAlreadyReserved` | `Reserve` called for an item with an existing live reservation held by someone else. |
| `ErrInvalidToken`    | `Claim`/`Cancel`/`Refresh` called with a token that doesn't match the active reservation. |
| `ErrNoReservation`   | `Claim`/`Cancel`/`Refresh` called for an item with no active reservation. |
| `ErrExpired`         | `Claim`/`Refresh` called after the reservation's TTL has already elapsed. |
| `ErrStaleFence`      | `ClaimFenced`/`RefreshFenced`/`CancelFenced`, `Registry.CheckFence` or `FenceGuard.CheckFence` called with a fence older than the newest one. |

## Design notes

- **Not a distributed lock service.** One `Registry` in one process owns the
  live state, and its ledger gives that registry durability across restarts.
  Workers reach it by calling that process. Two registries opened on one
  ledger path each keep their own memory and their own fence counter, so they
  can issue the same fence and are not supported. It is not a replacement for
  etcd/Zookeeper/Consul-style consensus across machines.
- **Ledger writes go through [`internal/jsonl`](internal/jsonl),** a small
  helper that validates each record is well-formed JSON before appending it,
  and chooses between a single atomic `O_APPEND` write (for lines at or
  under the POSIX `PIPE_BUF` guarantee) and an `flock`-guarded write (for
  longer lines), so that concurrent writers do not interleave into a
  half-written line. This holds only while one `Registry` writes the ledger
  (see the first note above).
- **The active in-memory map is just a cache of the ledger.** The ledger is
  the source of truth; `Registry` exists so callers don't pay a disk read on
  every `IsActive` check.

## Guarantees and non-goals

Each guarantee names the test that proves it (`reservations_test.go` unless
noted).

- One live holder per item: a second `Reserve` fails while the first is
  live and succeeds after the TTL: `TestReservation_DoubleReserve_FailsWhenActive`,
  `TestReservation_DoubleReserve_OkAfterExpiry`.
- Only the token holder can finish: a wrong token fails `Claim`, and an
  expired lease fails `Claim` even if nobody else reserved it:
  `TestReservation_Claim_WrongTokenFails`, `TestReservation_Claim_ExpiredFails`.
- `Cancel` frees the slot, and the reaper removes expired entries and stops
  cleanly: `TestReservation_Cancel_FreesSlot`, `TestReaper_RemovesExpired`,
  `TestReaper_Goroutine_StopsCleanly`.
- A restart restores live reservations and drops expired and claimed ones:
  `TestReservation_Crash_Recovery`,
  `TestReservation_Recovery_HonoursClaimedTerminalState`. A ledger line that is
  not valid JSON, including one cut short at the end of the file, is skipped
  and the rest is restored: `TestReplay_SkipsMalformedLines`
  (`replay_malformed_test.go`).
- Concurrent appends of long lines (over 4096 bytes, the `flock` path) do not
  interleave: `TestConcurrent_NoInterleave` (`internal/jsonl/jsonl_test.go`,
  50 goroutines, one process).
- Fences strictly increase across reserve, expiry, re-reserve and claim, and
  concurrent reservers never see a duplicate or decreasing one:
  `TestFence_MonotonicAcrossReserveExpireReReserve`,
  `TestFence_ConcurrentReserversSeeUniqueIncreasingFences` (`fence_test.go`).
- The counter survives a restart, terminal ledger lines included, and a
  ledger written before fences existed still loads:
  `TestFence_SurvivesCloseAndReopen`, `TestFence_OldLedgerWithoutFencesLoads`.
- A stale holder gets `ErrStaleFence` from fenced refresh, claim and cancel
  once a newer holder took the item, and a downstream `FenceGuard` refuses an
  older fence: `TestFence_StaleHolderRejected`,
  `TestFenceGuard_RejectsOlderFence`. The same holds after the ledger file is
  closed and reopened, whether the newer holder is still live or has already
  claimed: `TestFence_StaleHolderRejectedAfterReopen` (`fence_reopen_test.go`).
- `Refresh` extends the expiry, keeps the fence and rejects a wrong token or
  an expired lease; a claimed item can be reserved again with a new token and
  a larger fence: `TestReservation_Refresh_ExtendsExpiryAndKeepsFence`,
  `TestReservation_ReReserveAfterClaim_Succeeds`.
- Non-goal: the live state belongs to one `Registry` value. The ledger is
  read once, in `NewRegistry`, so two registries opened on the same ledger do
  not see each other later reservations and can issue the same fence; run one
  registry per ledger and have other processes go through it.
- Non-goal: the fence is checked only where the caller checks it. The
  unfenced `Claim`, `Cancel` and `Refresh` still rely on the token alone, and
  a downstream resource that never calls `CheckFence` is not protected.
- Non-goal: the ledger is not fsynced, so a power loss can drop the newest
  lines, including the newest fence. A process that restarts after that may
  reissue a fence that a downstream resource already saw; this protects
  against process crashes and stale holders, not against losing the ledger tail.
- Non-goal: `Claim` does not remember an item as done. Once claimed, the same
  ID can be reserved again; track finished work in your queue.

## Where this fits

When several agents or workers pull from one queue, an in-memory lock is lost
with the process that held it. `leasequeue` makes the hold an explicit,
expiring record in an append-only ledger, so a crashed worker cannot block an
item forever, and a resource that checks the fence can refuse a stale worker's
write after the item has been handed to someone else. It is meant to be used
alongside
[durable-recovery](https://github.com/hairglasses-studio/durable-recovery)
(resuming the crashed session),
[worktree-isolate](https://github.com/hairglasses-studio/worktree-isolate)
(a separate working copy per holder) and
[agent-consensus](https://github.com/hairglasses-studio/agent-consensus)
(quorum before a consequential action). This repository does not import or
test any of them.

## How it was built

This repository is developed with AI coding agents. The history records that
in one place: commit `6a1ab63` carries an AI co-author trailer, and no other
commit does (the only other trailer is from the dependency bot). The
organisation's
[AI policy](https://github.com/hairglasses-oss/.github/blob/main/AI_POLICY.md)
asks for disclosure in the pull request description, not in commit trailers.
The checks that count are the ones in this repository: `./ci.sh` and the
workflow in `.github/workflows`, not an agent's report that they passed.

## Status

The final public release is v0.1.0. Existing users can pin `github.com/hairglasses-studio/leasequeue@v0.1.0`.

## Related

Part of a set of small Go packages for running fleets of coding agents:

- [mcp-gateway](https://github.com/hairglasses-studio/mcp-gateway): JSON-RPC reverse proxy for MCP servers
- [hook-runner](https://github.com/hairglasses-studio/hook-runner): governed hook execution for agent tool use
- [agent-patterns](https://github.com/hairglasses-studio/agent-patterns): multi-agent coordination primitives
- [durable-recovery](https://github.com/hairglasses-studio/durable-recovery): crash recovery and resume for agent sessions
- [worktree-isolate](https://github.com/hairglasses-studio/worktree-isolate): git worktrees for parallel agents
- [agentloop](https://github.com/hairglasses-studio/agentloop): guarded control loop with budget enforcement
- [agent-consensus](https://github.com/hairglasses-studio/agent-consensus): quorum before an agent acts
- [provider-quota](https://github.com/hairglasses-studio/provider-quota): LLM rate-limit headroom signal
- [provider-shim](https://github.com/hairglasses-studio/provider-shim): one interface over the Claude, Codex and Gemini CLIs
- [browserctl](https://github.com/hairglasses-studio/browserctl): Chrome DevTools Protocol reliability facade
- [syspressure](https://github.com/hairglasses-studio/syspressure): system pressure classifier

## Contributing

The [contribution guide](CONTRIBUTING.md) is retained for reference. See [SECURITY.md](SECURITY.md) for private reporting guidance.

## License

MIT — see [LICENSE](LICENSE).
