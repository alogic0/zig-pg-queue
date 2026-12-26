# zig-pg-queue

Zero-dependency, comptime-generic PostgreSQL durable work queue and retry
backoff schedule for Zig 0.17.1.

`zig-pg-queue` depends only on the Zig standard library and parameterizes over
any duck-typed PostgreSQL pool/connection adapter at comptime, avoiding driver
dependency conflicts.

## Pool and connection contract

`Queue(Pool)` expects `Pool` to provide:

- `acquire(*Pool) !ConnHandle` (where `ConnHandle` is `*Conn` or `Conn`)
- `exec(*Pool, sql: []const u8, args: anytype) !...`
- `row(*Pool, sql: []const u8, args: anytype) !?Row`

and `Conn` to provide:

- `begin`, `commit`, `rollback`, `exec`, `row`, `release`

and `Row` to provide:

- `get(self, comptime T: type, index: usize) !T` (or `T`)
- `deinit(*Row) !void` (or `void`)

## Usage

```zig
const pg_queue = @import("pg_queue");

const q = pg_queue.init(pool, .{
    .claim = .{
        .kind_cap = .{
            .kind = "batch.chunk",
            .max_running_per_job = 2,
        },
        .job_hold = .{
            .kind = "batch.chunk",
            .state = .blocked,
            .error_code = "upstream_ip_denied",
        },
    },
});

var enqueued = try q.enqueue(allocator, .{
    .kind = "batch.chunk",
    .payload = "{\"part\":0}",
    .max_attempts = 4,
});
defer enqueued.deinit();

if (try q.claim(allocator, "worker-1", 30_000)) |*item| {
    defer item.deinit();
    try q.renewLease(item.id, "worker-1", 30_000);
    // On success:
    try q.complete(item.id, "worker-1", item.idempotency_key);
    // Or on transient failure:
    // _ = try q.retryWithSchedule(item, "worker-1", "upstream_503", pg_queue.retry.Schedule.default);
}
```

## Job-level sibling hold filters (`ClaimOptions.job_hold`)

`ClaimOptions.job_hold` accepts an optional `JobHoldFilter` that skips any job
having at least one sibling row in `work_items` matching:

- `state: WorkItemState = .blocked` — required sibling row state (`.blocked`,
  `.ready`, `.running`, `.retry`, `.completed`, or `.dead`; `WorkItemState.fromSql`
  parses SQL state strings when loading configuration dynamically).
- `kind: ?[]const u8 = null` — optional sibling work kind (`null` matches any kind).
- `error_code: ?[]const u8 = null` — optional `last_error_code` (`null` matches
  any error code, including `NULL`).

The hold predicate is bound via PostgreSQL query parameters in both single-step
claims (`kind_cap == null`) and two-step parent-lock claims (`kind_cap != null`,
evaluated when selecting the parent `queue_jobs` row and rechecked after locking
it). When `job_hold == null`, the claim queries omit the `NOT EXISTS` subquery.

## Features

- `FOR UPDATE SKIP LOCKED` claiming with optional kind filter, optional per-job per-kind concurrency cap (`FOR NO KEY UPDATE OF j SKIP LOCKED`), and optional job-level sibling hold filter (`JobHoldFilter`).
- Lease renewal (`renewLease`), atomic completion with idempotent effect recording (`complete`), transient/permanent failure transitions (`fail`, `retry`, `retryWithSchedule`, `deadLetter`), and expired-lease reclamation (`reclaimExpiredLeases` / `recoverExpired`).
- Single-item (`enqueue`) and atomic multi-item job creation (`enqueueJob`).
- Aggregate queue inspection (`hasUnfinished`, `stats`) and low-level transactional helpers (`updateComplete`, `insertEffect`, `updateFailure`, `refreshJobState`, `refreshAllJobStates`, `enqueueItemIn`) for domain transactions.
- Configurable retry schedule (`retry.Schedule`, default `[60_000, 300_000, 900_000]` ms + explicit override).
- Canonical PostgreSQL schema DDL exported as `schema_sql` (split on `-- migrate:split`).

## Validation

```sh
zig fmt --check build.zig build.zig.zon src
zig build test -j2
zig build test -Doptimize=ReleaseSafe -j2
```

License: MIT.
