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

## Features

- `FOR UPDATE SKIP LOCKED` claiming with optional kind filter and optional per-job per-kind concurrency cap (`FOR NO KEY UPDATE OF j SKIP LOCKED`).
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
