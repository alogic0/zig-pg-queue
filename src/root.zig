//! Zero-dependency, comptime-generic PostgreSQL durable work queue and retry schedule.
const std = @import("std");

const retry_mod = @import("retry.zig");
pub const retry = retry_mod;
pub const sql = @import("sql.zig");
pub const schema_sql = sql.schema_sql;

pub const max_owner_len: usize = 128;
pub const max_error_code_len: usize = 128;
pub const max_kind_len: usize = 80;
pub const max_job_id_len: usize = 64;

pub const WorkItem = struct {
    allocator: std.mem.Allocator,
    id: i64,
    job_id: []const u8,
    kind: []const u8,
    payload: []const u8,
    chunk_id: i32,
    correlation_id: []const u8,
    idempotency_key: []const u8,
    attempts: i32,
    max_attempts: i32,

    pub fn deinit(self: *WorkItem) void {
        self.allocator.free(self.job_id);
        self.allocator.free(self.kind);
        self.allocator.free(self.payload);
        self.allocator.free(self.correlation_id);
        self.allocator.free(self.idempotency_key);
        self.* = undefined;
    }
};

pub const Stats = struct {
    ready: i64,
    retry: i64,
    running: i64,
    blocked: i64,
    completed: i64,
    dead: i64,
    effects: i64,
    workers: i64,
    max_attempts_seen: i32,
    terminal_events: i64,

    pub fn unfinished(self: Stats) i64 {
        return self.blocked + self.ready + self.retry + self.running;
    }
};

pub const FailureDisposition = enum {
    retry,
    dead,
};

pub const WorkItemState = enum {
    blocked,
    ready,
    running,
    retry,
    completed,
    dead,

    pub fn asSql(self: WorkItemState) []const u8 {
        return switch (self) {
            .blocked => "blocked",
            .ready => "ready",
            .running => "running",
            .retry => "retry",
            .completed => "completed",
            .dead => "dead",
        };
    }

    pub fn fromSql(raw: []const u8) error{InvalidWorkItemState}!WorkItemState {
        if (std.mem.eql(u8, raw, "blocked")) return .blocked;
        if (std.mem.eql(u8, raw, "ready")) return .ready;
        if (std.mem.eql(u8, raw, "running")) return .running;
        if (std.mem.eql(u8, raw, "retry")) return .retry;
        if (std.mem.eql(u8, raw, "completed")) return .completed;
        if (std.mem.eql(u8, raw, "dead")) return .dead;
        return error.InvalidWorkItemState;
    }
};

pub const InitialState = enum {
    ready,
    blocked,

    pub fn asSql(self: InitialState) []const u8 {
        return switch (self) {
            .ready => "ready",
            .blocked => "blocked",
        };
    }
};

pub const KindConcurrencyCap = struct {
    kind: []const u8,
    max_running_per_job: i32,
};

/// Job-level sibling hold filter for `ClaimOptions`.
///
/// When configured, `Queue.claim` skips any job that currently has at least one
/// `work_items` row matching `state` (and, when non-null, `kind` and `error_code`).
pub const JobHoldFilter = struct {
    /// Optional holding sibling work kind. When null, any kind in `state` matches.
    kind: ?[]const u8 = null,
    /// Work item state of a holding sibling row. Defaults to `.blocked`.
    state: WorkItemState = .blocked,
    /// Optional `last_error_code` of a holding sibling row. When null, any error code matches.
    error_code: ?[]const u8 = null,
};

pub const ClaimOptions = struct {
    /// Optional work kind filter. When null, any claimable kind is eligible.
    kind: ?[]const u8 = null,
    /// Optional per-job concurrency cap for a specific work kind, enforced across
    /// processes by locking the parent `queue_jobs` row (`FOR NO KEY UPDATE SKIP LOCKED`).
    kind_cap: ?KindConcurrencyCap = null,
    /// Optional job-level sibling hold filter. When set, jobs with a matching
    /// holding sibling row are skipped during claim selection (and rechecked after
    /// locking the parent job when `kind_cap` is also set).
    job_hold: ?JobHoldFilter = null,
};

pub const Options = struct {
    claim: ClaimOptions = .{},
};

pub const EnqueueOptions = struct {
    kind: []const u8,
    payload: []const u8 = "{}",
    payload_version: i16 = 1,
    state: InitialState = .ready,
    priority: i32 = 0,
    delay_ms: i64 = 0,
    max_attempts: i32 = 5,
    chunk_id: i32 = 0,
    /// Optional existing `queue_jobs.id` UUID. When null, `enqueue` creates a single-item parent job.
    job_id: ?[]const u8 = null,
    /// Optional correlation UUID. Defaults to the parent job UUID.
    correlation_id: ?[]const u8 = null,
    /// Optional explicit idempotency key. Defaults to `<job_id>:<kind>:<chunk_id>`.
    idempotency_key: ?[]const u8 = null,
};

pub const JobItemSpec = struct {
    kind: []const u8,
    payload: []const u8 = "{}",
    payload_version: i16 = 1,
    state: InitialState = .ready,
    priority: i32 = 0,
    delay_ms: i64 = 0,
    max_attempts: i32 = 5,
    chunk_id: i32 = 0,
    correlation_id: ?[]const u8 = null,
    idempotency_key: ?[]const u8 = null,
};

pub const EnqueuedItem = struct {
    allocator: std.mem.Allocator,
    work_item_id: i64,
    job_id: []const u8,

    pub fn deinit(self: *EnqueuedItem) void {
        self.allocator.free(self.job_id);
        self.* = undefined;
    }
};

pub fn validateOwner(owner: []const u8) error{InvalidLeaseOwner}!void {
    if (owner.len == 0 or owner.len > max_owner_len) return error.InvalidLeaseOwner;
}

pub fn validateLeaseDuration(lease_ms: i64) error{InvalidLeaseDuration}!void {
    if (lease_ms <= 0) return error.InvalidLeaseDuration;
}

pub fn validateErrorCode(error_code: []const u8) error{InvalidErrorCode}!void {
    if (error_code.len == 0 or error_code.len > max_error_code_len) return error.InvalidErrorCode;
}

pub fn validateWorkKind(kind: []const u8) error{InvalidWorkKind}!void {
    if (kind.len == 0 or kind.len > max_kind_len) return error.InvalidWorkKind;
}

pub fn validateJobHoldFilter(hold: JobHoldFilter) error{ InvalidWorkKind, InvalidErrorCode }!void {
    if (hold.kind) |kind| try validateWorkKind(kind);
    if (hold.error_code) |code| try validateErrorCode(code);
}

pub fn validateClaimOptions(
    opts: ClaimOptions,
) error{ InvalidWorkKind, InvalidConcurrencyCap, InvalidErrorCode }!void {
    if (opts.kind) |kind| try validateWorkKind(kind);
    if (opts.kind_cap) |cap| {
        try validateWorkKind(cap.kind);
        if (cap.max_running_per_job <= 0) return error.InvalidConcurrencyCap;
    }
    if (opts.job_hold) |hold| try validateJobHoldFilter(hold);
}

pub fn validateEnqueueOptions(opts: EnqueueOptions) !void {
    try validateWorkKind(opts.kind);
    if (opts.payload.len == 0) return error.InvalidPayload;
    if (opts.payload_version <= 0) return error.InvalidPayloadVersion;
    if (opts.delay_ms < 0) return error.InvalidDelay;
    if (opts.max_attempts <= 0) return error.InvalidMaxAttempts;
    if (opts.chunk_id < 0) return error.InvalidChunkId;
    if (opts.job_id) |job_id| {
        if (job_id.len == 0 or job_id.len > max_job_id_len) return error.InvalidJobId;
    }
    if (opts.correlation_id) |corr| {
        if (corr.len == 0 or corr.len > max_job_id_len) return error.InvalidCorrelationId;
    }
    if (opts.idempotency_key) |key| {
        if (key.len == 0) return error.InvalidIdempotencyKey;
    }
}

pub fn validateJobItemSpec(item: JobItemSpec) !void {
    try validateEnqueueOptions(.{
        .kind = item.kind,
        .payload = item.payload,
        .payload_version = item.payload_version,
        .state = item.state,
        .priority = item.priority,
        .delay_ms = item.delay_ms,
        .max_attempts = item.max_attempts,
        .chunk_id = item.chunk_id,
        .correlation_id = item.correlation_id,
        .idempotency_key = item.idempotency_key,
    });
}

/// Generic PostgreSQL durable work queue parameterized over any duck-typed Pool.
///
/// Expected Pool methods:
///   - `acquire(*Pool) !ConnHandle` (returning `*Conn` or `Conn`)
///   - `exec(*Pool, []const u8, anytype) !...`
///   - `row(*Pool, []const u8, anytype) !?Row`
///
/// Expected Conn methods:
///   - `begin`, `commit`, `rollback`, `exec`, `row`, `release`
///
/// Expected Row methods:
///   - `get(self, comptime T: type, index: usize) !T` (or `T`)
///   - `deinit(*Row) !void` (or `void`)
pub fn Queue(comptime Pool: type) type {
    comptime assertPoolInterface(Pool);

    return struct {
        const Self = @This();

        pool: *Pool,
        options: Options = .{},

        pub fn init(pool: *Pool, options: Options) Self {
            return .{ .pool = pool, .options = options };
        }

        /// Claims the next eligible work item using `self.options.claim`.
        pub fn claim(
            self: Self,
            allocator: std.mem.Allocator,
            owner: []const u8,
            lease_ms: i64,
        ) !?WorkItem {
            return self.claimWithOptions(allocator, owner, lease_ms, self.options.claim);
        }

        /// Claims the next eligible work item using explicit `claim_opts`.
        pub fn claimWithOptions(
            self: Self,
            allocator: std.mem.Allocator,
            owner: []const u8,
            lease_ms: i64,
            claim_opts: ClaimOptions,
        ) !?WorkItem {
            try validateOwner(owner);
            try validateLeaseDuration(lease_ms);
            try validateClaimOptions(claim_opts);

            var conn = try self.pool.acquire();
            defer conn.release();
            try conn.begin();
            var committed = false;
            defer if (!committed) rollbackQuietly(&conn);

            var query_row = if (claim_opts.kind_cap) |cap| blk: {
                // Serialize decisions for a job across processes. The second statement
                // gets a fresh snapshot after the parent lock and rechecks the cap and hold.
                var job_id_buf: [max_job_id_len]u8 = undefined;
                const chosen_len = select: {
                    const parent_opt = if (claim_opts.job_hold) |hold|
                        if (claim_opts.kind) |filter_kind|
                            try conn.row(
                                sql.claim_capped_lock_parent_by_kind_with_hold,
                                .{
                                    cap.kind,
                                    @as(i64, cap.max_running_per_job),
                                    filter_kind,
                                    hold.state.asSql(),
                                    hold.kind,
                                    hold.error_code,
                                },
                            )
                        else
                            try conn.row(
                                sql.claim_capped_lock_parent_with_hold,
                                .{
                                    cap.kind,
                                    @as(i64, cap.max_running_per_job),
                                    hold.state.asSql(),
                                    hold.kind,
                                    hold.error_code,
                                },
                            )
                    else if (claim_opts.kind) |filter_kind|
                        try conn.row(
                            sql.claim_capped_lock_parent_by_kind,
                            .{ cap.kind, @as(i64, cap.max_running_per_job), filter_kind },
                        )
                    else
                        try conn.row(
                            sql.claim_capped_lock_parent,
                            .{ cap.kind, @as(i64, cap.max_running_per_job) },
                        );
                    var parent = parent_opt orelse {
                        try conn.commit();
                        committed = true;
                        return null;
                    };
                    defer deinitRow(&parent);
                    const raw_id = try readColumn(&parent, []const u8, 0);
                    if (raw_id.len == 0 or raw_id.len > max_job_id_len) return error.InvalidJobId;
                    @memcpy(job_id_buf[0..raw_id.len], raw_id);
                    break :select raw_id.len;
                };
                const chosen: []const u8 = job_id_buf[0..chosen_len];
                break :blk (if (claim_opts.job_hold) |hold|
                    if (claim_opts.kind) |filter_kind|
                        try conn.row(
                            sql.claim_capped_update_by_kind_with_hold,
                            .{
                                owner,
                                lease_ms,
                                chosen,
                                cap.kind,
                                @as(i64, cap.max_running_per_job),
                                filter_kind,
                                hold.state.asSql(),
                                hold.kind,
                                hold.error_code,
                            },
                        )
                    else
                        try conn.row(
                            sql.claim_capped_update_with_hold,
                            .{
                                owner,
                                lease_ms,
                                chosen,
                                cap.kind,
                                @as(i64, cap.max_running_per_job),
                                hold.state.asSql(),
                                hold.kind,
                                hold.error_code,
                            },
                        )
                else if (claim_opts.kind) |filter_kind|
                    try conn.row(
                        sql.claim_capped_update_by_kind,
                        .{ owner, lease_ms, chosen, cap.kind, @as(i64, cap.max_running_per_job), filter_kind },
                    )
                else
                    try conn.row(
                        sql.claim_capped_update,
                        .{ owner, lease_ms, chosen, cap.kind, @as(i64, cap.max_running_per_job) },
                    )) orelse {
                    try conn.commit();
                    committed = true;
                    return null;
                };
            } else blk: {
                break :blk (if (claim_opts.job_hold) |hold|
                    if (claim_opts.kind) |filter_kind|
                        try conn.row(
                            sql.claim_by_kind_with_hold,
                            .{
                                owner,
                                lease_ms,
                                filter_kind,
                                hold.state.asSql(),
                                hold.kind,
                                hold.error_code,
                            },
                        )
                    else
                        try conn.row(
                            sql.claim_uncapped_with_hold,
                            .{
                                owner,
                                lease_ms,
                                hold.state.asSql(),
                                hold.kind,
                                hold.error_code,
                            },
                        )
                else if (claim_opts.kind) |filter_kind|
                    try conn.row(sql.claim_by_kind, .{ owner, lease_ms, filter_kind })
                else
                    try conn.row(sql.claim_uncapped, .{ owner, lease_ms })) orelse {
                    try conn.commit();
                    committed = true;
                    return null;
                };
            };

            const work = read: {
                defer deinitRow(&query_row);
                break :read try decodeWorkItem(allocator, &query_row);
            };
            errdefer {
                var owned = work;
                owned.deinit();
            }
            try conn.commit();
            committed = true;
            return work;
        }

        /// Extends an active lease held by `owner` by `lease_ms` from now.
        pub fn renewLease(
            self: Self,
            work_item_id: i64,
            owner: []const u8,
            lease_ms: i64,
        ) !void {
            try validateOwner(owner);
            try validateLeaseDuration(lease_ms);
            const affected = affectedCount(try self.pool.exec(
                sql.renew_lease,
                .{ work_item_id, owner, lease_ms },
            ));
            if (affected != 1) return error.LeaseLost;
        }

        /// Marks a leased item completed, records its idempotency effect, and refreshes job state.
        pub fn complete(
            self: Self,
            work_item_id: i64,
            owner: []const u8,
            idempotency_key: []const u8,
        ) !void {
            try validateOwner(owner);
            if (idempotency_key.len == 0) return error.InvalidIdempotencyKey;

            var conn = try self.pool.acquire();
            defer conn.release();
            try conn.begin();
            var committed = false;
            defer if (!committed) rollbackQuietly(&conn);

            try updateComplete(&conn, work_item_id, owner);
            try insertEffect(&conn, work_item_id, idempotency_key, owner);
            try refreshJobState(&conn, work_item_id);
            try conn.commit();
            committed = true;
        }

        /// Records a leased item failure, moving it to `retry` (unless permanent or attempts exhausted)
        /// or `dead`, and refreshes job state. Returns the resulting `FailureDisposition`.
        pub fn fail(
            self: Self,
            work_item_id: i64,
            owner: []const u8,
            error_code: []const u8,
            permanent: bool,
            retry_delay_ms: i64,
        ) !FailureDisposition {
            try validateOwner(owner);
            try validateErrorCode(error_code);
            if (retry_delay_ms < 0) return error.InvalidRetryDelay;

            var conn = try self.pool.acquire();
            defer conn.release();
            try conn.begin();
            var committed = false;
            defer if (!committed) rollbackQuietly(&conn);

            const disposition = try updateFailure(
                &conn,
                work_item_id,
                owner,
                error_code,
                permanent,
                retry_delay_ms,
            );
            try refreshJobState(&conn, work_item_id);
            try conn.commit();
            committed = true;
            return disposition;
        }

        /// Fails a leased item as transient with `retry_delay_ms`, returning `.retry` or `.dead`
        /// if `attempts >= max_attempts`.
        pub fn retry(
            self: Self,
            work_item_id: i64,
            owner: []const u8,
            error_code: []const u8,
            retry_delay_ms: i64,
        ) !FailureDisposition {
            return self.fail(work_item_id, owner, error_code, false, retry_delay_ms);
        }

        /// Fails a leased item as transient using the delay computed from `schedule` and `item.attempts`.
        pub fn retryWithSchedule(
            self: Self,
            item: *const WorkItem,
            owner: []const u8,
            error_code: []const u8,
            schedule: retry_mod.Schedule,
        ) !FailureDisposition {
            try schedule.validate();
            return self.retry(item.id, owner, error_code, schedule.delayFor(item.attempts));
        }

        /// Permanently moves a leased item to the `dead` state and refreshes job state.
        pub fn deadLetter(
            self: Self,
            work_item_id: i64,
            owner: []const u8,
            error_code: []const u8,
        ) !void {
            const disposition = try self.fail(work_item_id, owner, error_code, true, 0);
            if (disposition != .dead) return error.InvalidFailureDisposition;
        }

        /// Reclaims expired `running` leases back to `ready` (or `dead` if attempts are exhausted)
        /// and refreshes job state when at least one item was reclaimed.
        pub fn reclaimExpiredLeases(self: Self) !i64 {
            var conn = try self.pool.acquire();
            defer conn.release();
            try conn.begin();
            var committed = false;
            defer if (!committed) rollbackQuietly(&conn);

            const recovered = affectedCount(try conn.exec(sql.reclaim_expired_leases, .{}));
            if (recovered > 0) try refreshAllJobStates(&conn);
            try conn.commit();
            committed = true;
            return recovered;
        }

        /// Alias for `reclaimExpiredLeases`.
        pub const recoverExpired = reclaimExpiredLeases;

        /// Enqueues one work item, creating a single-item parent `queue_jobs` row when `opts.job_id == null`.
        pub fn enqueue(
            self: Self,
            allocator: std.mem.Allocator,
            opts: EnqueueOptions,
        ) !EnqueuedItem {
            try validateEnqueueOptions(opts);

            const row_opt = if (opts.job_id) |job_id|
                try self.pool.row(sql.enqueue_for_job, .{
                    opts.kind,
                    opts.payload_version,
                    opts.payload,
                    opts.state.asSql(),
                    opts.priority,
                    opts.delay_ms,
                    opts.max_attempts,
                    job_id,
                    opts.chunk_id,
                    opts.correlation_id,
                    opts.idempotency_key,
                })
            else
                try self.pool.row(sql.enqueue_with_new_job, .{
                    opts.kind,
                    opts.payload_version,
                    opts.payload,
                    opts.state.asSql(),
                    opts.priority,
                    opts.delay_ms,
                    opts.max_attempts,
                    opts.chunk_id,
                    opts.correlation_id,
                    opts.idempotency_key,
                });

            var row = row_opt orelse return error.EnqueueFailed;
            defer deinitRow(&row);

            const work_item_id = try readColumn(&row, i64, 0);
            const raw_job_id = try readColumn(&row, []const u8, 1);
            const owned_job_id = try allocator.dupe(u8, raw_job_id);
            return .{
                .allocator = allocator,
                .work_item_id = work_item_id,
                .job_id = owned_job_id,
            };
        }

        /// Atomically creates a `queue_jobs` row and enqueues all `items` under that job ID.
        /// Caller owns the returned job ID string.
        pub fn enqueueJob(
            self: Self,
            allocator: std.mem.Allocator,
            items: []const JobItemSpec,
        ) ![]u8 {
            if (items.len == 0) return error.EmptyJob;
            const expected_items = std.math.cast(i32, items.len) orelse return error.TooManyJobItems;
            for (items) |item| try validateJobItemSpec(item);

            var conn = try self.pool.acquire();
            defer conn.release();
            try conn.begin();
            var committed = false;
            defer if (!committed) rollbackQuietly(&conn);

            const job_id = blk: {
                var job_row = (try conn.row(sql.insert_job, .{expected_items})) orelse
                    return error.JobInsertFailed;
                defer deinitRow(&job_row);
                break :blk try allocator.dupe(u8, try readColumn(&job_row, []const u8, 0));
            };
            errdefer allocator.free(job_id);

            for (items) |item| {
                _ = try enqueueItemIn(&conn, job_id, item);
            }

            try conn.commit();
            committed = true;
            return job_id;
        }

        /// Returns whether any work item is in `blocked`, `ready`, `retry`, or `running`.
        pub fn hasUnfinished(self: Self) !bool {
            var row = (try self.pool.row(sql.has_unfinished, .{})) orelse return false;
            defer deinitRow(&row);
            return try readColumn(&row, bool, 0);
        }

        /// Returns aggregate counts across `work_items`, `work_effects`, and `queue_job_terminal_events`.
        pub fn stats(self: Self) !Stats {
            var row = (try self.pool.row(sql.stats, .{})) orelse return error.StatsUnavailable;
            defer deinitRow(&row);

            return .{
                .ready = try readColumn(&row, i64, 0),
                .retry = try readColumn(&row, i64, 1),
                .running = try readColumn(&row, i64, 2),
                .blocked = try readColumn(&row, i64, 3),
                .completed = try readColumn(&row, i64, 4),
                .dead = try readColumn(&row, i64, 5),
                .effects = try readColumn(&row, i64, 6),
                .workers = try readColumn(&row, i64, 7),
                .max_attempts_seen = try readColumn(&row, i32, 8),
                .terminal_events = try readColumn(&row, i64, 9),
            };
        }

        /// Truncates the queue tables (`work_effects`, `queue_job_terminal_events`, `work_items`, `queue_jobs`).
        pub fn reset(self: Self) !void {
            _ = try self.pool.exec(sql.reset, .{});
        }
    };
}

pub fn init(pool: anytype, options: Options) Queue(PoolChild(@TypeOf(pool))) {
    return Queue(PoolChild(@TypeOf(pool))).init(pool, options);
}

/// Low-level transactional helper: marks a leased work item completed on an open connection.
pub fn updateComplete(
    conn: anytype,
    work_item_id: i64,
    owner: []const u8,
) !void {
    try validateOwner(owner);
    const affected = affectedCount(try derefConn(conn).exec(sql.update_complete, .{ work_item_id, owner }));
    if (affected != 1) return error.LeaseLost;
}

/// Low-level transactional helper: idempotently inserts a completion effect row.
pub fn insertEffect(
    conn: anytype,
    work_item_id: i64,
    idempotency_key: []const u8,
    owner: []const u8,
) !void {
    try validateOwner(owner);
    if (idempotency_key.len == 0) return error.InvalidIdempotencyKey;
    _ = try derefConn(conn).exec(sql.insert_effect, .{ work_item_id, idempotency_key, owner });
}

/// Low-level transactional helper: marks a leased work item as `retry` or `dead` on an open connection.
pub fn updateFailure(
    conn: anytype,
    work_item_id: i64,
    owner: []const u8,
    error_code: []const u8,
    permanent: bool,
    retry_delay_ms: i64,
) !FailureDisposition {
    try validateOwner(owner);
    try validateErrorCode(error_code);
    if (retry_delay_ms < 0) return error.InvalidRetryDelay;

    var row = (try derefConn(conn).row(
        sql.update_failure,
        .{ work_item_id, owner, error_code, permanent, retry_delay_ms },
    )) orelse return error.LeaseLost;
    defer deinitRow(&row);

    const state = try readColumn(&row, []const u8, 0);
    if (std.mem.eql(u8, state, "retry")) return .retry;
    if (std.mem.eql(u8, state, "dead")) return .dead;
    return error.InvalidFailureDisposition;
}

/// Low-level transactional helper: locks the parent job, refreshes its aggregate counts/state,
/// and records a terminal event when all items are finished.
pub fn refreshJobState(conn: anytype, work_item_id: i64) !void {
    // Concurrent completions for the same job must serialize before taking the
    // aggregate snapshot. Otherwise two transactions can each miss the other's
    // uncommitted item and leave an already-finished job in `running`.
    {
        var locked_job = (try derefConn(conn).row(sql.lock_parent_job_for_item, .{work_item_id})) orelse
            return error.ParentJobMissing;
        defer deinitRow(&locked_job);
        _ = try readColumn(&locked_job, []const u8, 0);
    }

    _ = try derefConn(conn).exec(sql.refresh_job_state, .{work_item_id});
    _ = try derefConn(conn).exec(sql.insert_job_terminal_event, .{work_item_id});
}

/// Low-level transactional helper: refreshes aggregate state and terminal events for all jobs.
pub fn refreshAllJobStates(conn: anytype) !void {
    _ = try derefConn(conn).exec(sql.refresh_all_job_states, .{});
    _ = try derefConn(conn).exec(sql.insert_all_terminal_events, .{});
}

/// Low-level transactional helper: inserts a work item for an existing `job_id` on an open connection.
pub fn enqueueItemIn(conn: anytype, job_id: []const u8, item: JobItemSpec) !i64 {
    if (job_id.len == 0 or job_id.len > max_job_id_len) return error.InvalidJobId;
    try validateJobItemSpec(item);

    var row = (try derefConn(conn).row(sql.enqueue_for_job, .{
        item.kind,
        item.payload_version,
        item.payload,
        item.state.asSql(),
        item.priority,
        item.delay_ms,
        item.max_attempts,
        job_id,
        item.chunk_id,
        item.correlation_id,
        item.idempotency_key,
    })) orelse return error.EnqueueFailed;
    defer deinitRow(&row);
    return try readColumn(&row, i64, 0);
}

fn decodeWorkItem(allocator: std.mem.Allocator, query_row: anytype) !WorkItem {
    const job_id = try allocator.dupe(u8, try readColumn(query_row, []const u8, 1));
    errdefer allocator.free(job_id);
    const kind = try allocator.dupe(u8, try readColumn(query_row, []const u8, 2));
    errdefer allocator.free(kind);
    const payload = try allocator.dupe(u8, try readColumn(query_row, []const u8, 3));
    errdefer allocator.free(payload);
    const correlation_id = try allocator.dupe(u8, try readColumn(query_row, []const u8, 5));
    errdefer allocator.free(correlation_id);
    const idempotency_key = try allocator.dupe(u8, try readColumn(query_row, []const u8, 6));
    errdefer allocator.free(idempotency_key);

    return .{
        .allocator = allocator,
        .id = try readColumn(query_row, i64, 0),
        .job_id = job_id,
        .kind = kind,
        .payload = payload,
        .chunk_id = try readColumn(query_row, i32, 4),
        .correlation_id = correlation_id,
        .idempotency_key = idempotency_key,
        .attempts = try readColumn(query_row, i32, 7),
        .max_attempts = try readColumn(query_row, i32, 8),
    };
}

fn PoolChild(comptime Ptr: type) type {
    return switch (@typeInfo(Ptr)) {
        .pointer => |info| if (info.size == .one) info.child else @compileError("expected *Pool pointer"),
        else => @compileError("expected *Pool pointer, found " ++ @typeName(Ptr)),
    };
}

fn assertPoolInterface(comptime Pool: type) void {
    switch (@typeInfo(Pool)) {
        .pointer => @compileError("Queue expects Pool type, not pointer; pass Pool instead of " ++ @typeName(Pool)),
        .@"struct", .@"union", .@"enum", .@"opaque" => {},
        else => @compileError("Queue expects a container Pool type, found " ++ @typeName(Pool)),
    }
    if (!@hasDecl(Pool, "acquire")) @compileError(@typeName(Pool) ++ " must declare pub fn acquire");
    if (!@hasDecl(Pool, "exec")) @compileError(@typeName(Pool) ++ " must declare pub fn exec");
    if (!@hasDecl(Pool, "row")) @compileError(@typeName(Pool) ++ " must declare pub fn row");

    const acquire_info = @typeInfo(@TypeOf(Pool.acquire)).@"fn";
    if (acquire_info.return_type) |ret_type| {
        const payload = switch (@typeInfo(ret_type)) {
            .error_union => |eu| eu.payload,
            else => ret_type,
        };
        const Conn = switch (@typeInfo(payload)) {
            .pointer => |ptr| ptr.child,
            else => payload,
        };
        if (!@hasDecl(Conn, "begin")) @compileError(@typeName(Conn) ++ " must declare pub fn begin");
        if (!@hasDecl(Conn, "commit")) @compileError(@typeName(Conn) ++ " must declare pub fn commit");
        if (!@hasDecl(Conn, "rollback")) @compileError(@typeName(Conn) ++ " must declare pub fn rollback");
        if (!@hasDecl(Conn, "exec")) @compileError(@typeName(Conn) ++ " must declare pub fn exec");
        if (!@hasDecl(Conn, "row")) @compileError(@typeName(Conn) ++ " must declare pub fn row");
        if (!@hasDecl(Conn, "release")) @compileError(@typeName(Conn) ++ " must declare pub fn release");
    }
}

fn derefConn(conn: anytype) DerefConnType(@TypeOf(conn)) {
    return switch (@typeInfo(@TypeOf(conn))) {
        .pointer => |p| switch (@typeInfo(p.child)) {
            .pointer => conn.*,
            else => conn,
        },
        else => conn,
    };
}

fn DerefConnType(comptime T: type) type {
    return switch (@typeInfo(T)) {
        .pointer => |p| switch (@typeInfo(p.child)) {
            .pointer => p.child,
            else => T,
        },
        else => T,
    };
}

fn affectedCount(result: anytype) i64 {
    const T = @TypeOf(result);
    return switch (@typeInfo(T)) {
        .optional => if (result) |v| affectedCount(v) else 0,
        .int => std.math.cast(i64, result) orelse std.math.maxInt(i64),
        else => @compileError("expected integer or optional integer from exec, found " ++ @typeName(T)),
    };
}

fn deinitRow(row: anytype) void {
    const RowType = switch (@typeInfo(@TypeOf(row))) {
        .pointer => |ptr| ptr.child,
        else => @TypeOf(row),
    };
    const ret = @typeInfo(@TypeOf(RowType.deinit)).@"fn".return_type.?;
    if (comptime @typeInfo(ret) == .error_union) {
        row.deinit() catch {};
    } else {
        row.deinit();
    }
}

fn rollbackQuietly(conn_ptr: anytype) void {
    const HandleType = @TypeOf(conn_ptr.*);
    const ConnType = switch (@typeInfo(HandleType)) {
        .pointer => |ptr| ptr.child,
        else => HandleType,
    };
    const ret = @typeInfo(@TypeOf(ConnType.rollback)).@"fn".return_type.?;
    if (comptime @typeInfo(ret) == .error_union) {
        conn_ptr.*.rollback() catch {};
    } else {
        conn_ptr.*.rollback();
    }
}

fn readColumn(row: anytype, comptime T: type, index: usize) !T {
    const val = row.get(T, index);
    if (comptime @typeInfo(@TypeOf(val)) == .error_union) {
        return try val;
    } else {
        return val;
    }
}

test "stats unfinished includes claimable, blocked, and running states" {
    const value: Stats = .{
        .ready = 2,
        .retry = 3,
        .running = 4,
        .blocked = 1,
        .completed = 5,
        .dead = 1,
        .effects = 5,
        .workers = 2,
        .max_attempts_seen = 2,
        .terminal_events = 1,
    };
    try std.testing.expectEqual(@as(i64, 10), value.unfinished());
}

test {
    std.testing.refAllDecls(@This());
    std.testing.refAllDecls(retry);
}
