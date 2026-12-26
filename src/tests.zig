const std = @import("std");
const pg_queue = @import("pg_queue");

const Cell = union(enum) {
    i64: i64,
    i32: i32,
    bool: bool,
    text: []const u8,
};

const ScriptedReply = union(enum) {
    exec_affected: ?i64,
    exec_err: anyerror,
    row_none: void,
    row_cells: []const Cell,
    row_err: anyerror,
};

const RecordedCall = struct {
    kind: enum { exec, row },
    in_tx: bool,
    sql: []const u8,
    params_summary: []u8,
};

const MockRow = struct {
    cells: []const Cell,
    deinited: bool = false,

    pub fn get(self: MockRow, comptime T: type, index: usize) !T {
        if (index >= self.cells.len) return error.ColumnOutOfBounds;
        return switch (self.cells[index]) {
            .i64 => |v| if (T == i64) v else error.TypeMismatch,
            .i32 => |v| if (T == i32) v else error.TypeMismatch,
            .bool => |v| if (T == bool) v else error.TypeMismatch,
            .text => |v| if (T == []const u8) v else error.TypeMismatch,
        };
    }

    pub fn deinit(self: *MockRow) !void {
        self.deinited = true;
    }
};

const MockPool = struct {
    allocator: std.mem.Allocator,
    script: []const ScriptedReply = &.{},
    cursor: usize = 0,
    calls: std.ArrayList(RecordedCall) = .empty,
    begins: usize = 0,
    commits: usize = 0,
    rollbacks: usize = 0,
    open_conns: usize = 0,
    fail_commit: bool = false,

    fn init(allocator: std.mem.Allocator, script: []const ScriptedReply) MockPool {
        return .{ .allocator = allocator, .script = script };
    }

    fn deinit(self: *MockPool) void {
        for (self.calls.items) |call| self.allocator.free(call.params_summary);
        self.calls.deinit(self.allocator);
    }

    pub fn acquire(self: *MockPool) !*MockConn {
        const conn = try self.allocator.create(MockConn);
        conn.* = .{ .pool = self };
        self.open_conns += 1;
        return conn;
    }

    pub fn exec(self: *MockPool, query: []const u8, args: anytype) !?i64 {
        const conn = try self.acquire();
        defer conn.release();
        return conn.exec(query, args);
    }

    pub fn row(self: *MockPool, query: []const u8, args: anytype) !?MockRow {
        const conn = try self.acquire();
        defer conn.release();
        return conn.row(query, args);
    }

    fn record(self: *MockPool, kind: @FieldType(RecordedCall, "kind"), in_tx: bool, query: []const u8, args: anytype) !void {
        const summary = try formatArgs(self.allocator, args);
        try self.calls.append(self.allocator, .{
            .kind = kind,
            .in_tx = in_tx,
            .sql = query,
            .params_summary = summary,
        });
    }

    fn nextReply(self: *MockPool) !ScriptedReply {
        if (self.cursor >= self.script.len) return error.UnexpectedDatabaseCall;
        const reply = self.script[self.cursor];
        self.cursor += 1;
        return reply;
    }
};

const MockConn = struct {
    pool: *MockPool,
    in_tx: bool = false,

    pub fn release(self: *MockConn) void {
        self.pool.open_conns -= 1;
        self.pool.allocator.destroy(self);
    }

    pub fn begin(self: *MockConn) !void {
        if (self.in_tx) return error.TransactionAlreadyOpen;
        self.in_tx = true;
        self.pool.begins += 1;
    }

    pub fn commit(self: *MockConn) !void {
        if (!self.in_tx) return error.NoTransaction;
        if (self.pool.fail_commit) return error.InjectedCommitFailure;
        self.in_tx = false;
        self.pool.commits += 1;
    }

    pub fn rollback(self: *MockConn) !void {
        if (!self.in_tx) return error.NoTransaction;
        self.in_tx = false;
        self.pool.rollbacks += 1;
    }

    pub fn exec(self: *MockConn, query: []const u8, args: anytype) !?i64 {
        try self.pool.record(.exec, self.in_tx, query, args);
        return switch (try self.pool.nextReply()) {
            .exec_affected => |v| v,
            .exec_err => |err| err,
            else => error.UnexpectedReplyKind,
        };
    }

    pub fn row(self: *MockConn, query: []const u8, args: anytype) !?MockRow {
        try self.pool.record(.row, self.in_tx, query, args);
        return switch (try self.pool.nextReply()) {
            .row_none => null,
            .row_cells => |cells| .{ .cells = cells },
            .row_err => |err| err,
            else => error.UnexpectedReplyKind,
        };
    }
};

fn formatArgs(allocator: std.mem.Allocator, args: anytype) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(allocator);
    const fields = @typeInfo(@TypeOf(args)).@"struct".field_names;
    inline for (fields, 0..) |name, i| {
        if (i > 0) try out.append(allocator, '|');
        try appendArg(allocator, &out, @field(args, name));
    }
    return out.toOwnedSlice(allocator);
}

fn appendArg(allocator: std.mem.Allocator, out: *std.ArrayList(u8), value: anytype) !void {
    const T = @TypeOf(value);
    switch (@typeInfo(T)) {
        .optional => {
            if (value) |present| {
                try appendArg(allocator, out, present);
            } else {
                try out.appendSlice(allocator, "<null>");
            }
        },
        .bool => try out.appendSlice(allocator, if (value) "true" else "false"),
        .int, .comptime_int => {
            var buf: [32]u8 = undefined;
            const text = std.fmt.bufPrint(&buf, "{d}", .{value}) catch unreachable;
            try out.appendSlice(allocator, text);
        },
        .pointer => |info| {
            if (info.size == .slice and info.child == u8) {
                try out.appendSlice(allocator, value);
            } else if (info.size == .one and @typeInfo(info.child) == .array and @typeInfo(info.child).array.child == u8) {
                try out.appendSlice(allocator, value);
            } else {
                @compileError("unsupported mock arg type: " ++ @typeName(T));
            }
        },
        else => @compileError("unsupported mock arg type: " ++ @typeName(T)),
    }
}

/// Value-handle Conn + non-error-union Row.deinit()/Conn.rollback() adapter.
const ValueConnPool = struct {
    unfinished: bool = true,
    commits: usize = 0,

    pub const Row = struct {
        flag: bool,
        pub fn get(self: Row, comptime T: type, index: usize) T {
            std.debug.assert(index == 0 and T == bool);
            return self.flag;
        }
        pub fn deinit(self: *Row) void {
            self.* = undefined;
        }
    };

    pub const Conn = struct {
        pool: *ValueConnPool,
        pub fn begin(_: *Conn) !void {}
        pub fn commit(self: *Conn) !void {
            self.pool.commits += 1;
        }
        pub fn rollback(_: *Conn) void {}
        pub fn release(_: *Conn) void {}
        pub fn exec(_: *Conn, _: []const u8, _: anytype) !usize {
            return 1;
        }
        pub fn row(self: *Conn, _: []const u8, _: anytype) !?Row {
            return .{ .flag = self.pool.unfinished };
        }
    };

    pub fn acquire(self: *ValueConnPool) !Conn {
        return .{ .pool = self };
    }
    pub fn exec(self: *ValueConnPool, query: []const u8, args: anytype) !usize {
        var c = try self.acquire();
        defer c.release();
        return c.exec(query, args);
    }
    pub fn row(self: *ValueConnPool, query: []const u8, args: anytype) !?Row {
        var c = try self.acquire();
        defer c.release();
        return c.row(query, args);
    }
};

const sample_job_id = "11111111-2222-3333-4444-555555555555";
const sample_corr_id = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";

const sample_work_cells = [_]Cell{
    .{ .i64 = 42 },
    .{ .text = sample_job_id },
    .{ .text = "email.send" },
    .{ .text = "{\"to\":\"user@example.com\"}" },
    .{ .i32 = 3 },
    .{ .text = sample_corr_id },
    .{ .text = sample_job_id ++ ":email.send:3" },
    .{ .i32 = 2 },
    .{ .i32 = 5 },
};

test "SQL constants are generic and contain no domain-specific work kinds" {
    try std.testing.expect(std.mem.indexOf(u8, pg_queue.sql.claim_uncapped, "FOR UPDATE SKIP LOCKED") != null);
    try std.testing.expect(std.mem.indexOf(u8, pg_queue.sql.claim_capped_lock_parent, "FOR NO KEY UPDATE OF j SKIP LOCKED") != null);
    try std.testing.expect(std.mem.indexOf(u8, pg_queue.sql.claim_capped_update, "FOR UPDATE SKIP LOCKED") != null);

    const hold_queries = [_]struct { sql: []const u8, max_param: u8 }{
        .{ .sql = pg_queue.sql.claim_uncapped_with_hold, .max_param = 5 },
        .{ .sql = pg_queue.sql.claim_by_kind_with_hold, .max_param = 6 },
        .{ .sql = pg_queue.sql.claim_capped_lock_parent_with_hold, .max_param = 5 },
        .{ .sql = pg_queue.sql.claim_capped_lock_parent_by_kind_with_hold, .max_param = 6 },
        .{ .sql = pg_queue.sql.claim_capped_update_with_hold, .max_param = 8 },
        .{ .sql = pg_queue.sql.claim_capped_update_by_kind_with_hold, .max_param = 9 },
    };
    for (hold_queries) |entry| {
        try std.testing.expect(std.mem.indexOf(u8, entry.sql, "NOT EXISTS") != null);
        try std.testing.expect(std.mem.indexOf(u8, entry.sql, "cleaner.chunk") == null);
        try std.testing.expect(std.mem.indexOf(u8, entry.sql, "DncIpAccessDenied") == null);
        var p: u8 = 1;
        while (p <= entry.max_param) : (p += 1) {
            var placeholder: [4]u8 = undefined;
            const tok = std.fmt.bufPrint(&placeholder, "${d}", .{p}) catch unreachable;
            try std.testing.expect(std.mem.indexOf(u8, entry.sql, tok) != null);
        }
        var extra: [4]u8 = undefined;
        const extra_tok = std.fmt.bufPrint(&extra, "${d}", .{entry.max_param + 1}) catch unreachable;
        try std.testing.expect(std.mem.indexOf(u8, entry.sql, extra_tok) == null);
    }
    try std.testing.expect(std.mem.indexOf(u8, pg_queue.sql.claim_uncapped_with_hold, "FOR UPDATE SKIP LOCKED") != null);
    try std.testing.expect(std.mem.indexOf(u8, pg_queue.sql.claim_by_kind_with_hold, "FOR UPDATE SKIP LOCKED") != null);
    try std.testing.expect(std.mem.indexOf(u8, pg_queue.sql.claim_capped_lock_parent_with_hold, "FOR NO KEY UPDATE OF j SKIP LOCKED") != null);
    try std.testing.expect(std.mem.indexOf(u8, pg_queue.sql.claim_capped_lock_parent_by_kind_with_hold, "FOR NO KEY UPDATE OF j SKIP LOCKED") != null);
    try std.testing.expect(std.mem.indexOf(u8, pg_queue.sql.claim_capped_update_with_hold, "FOR UPDATE SKIP LOCKED") != null);
    try std.testing.expect(std.mem.indexOf(u8, pg_queue.sql.claim_capped_update_by_kind_with_hold, "FOR UPDATE SKIP LOCKED") != null);

    try std.testing.expect(std.mem.indexOf(u8, pg_queue.sql.claim_capped_lock_parent, "cleaner.chunk") == null);
    try std.testing.expect(std.mem.indexOf(u8, pg_queue.sql.claim_capped_update, "cleaner.chunk") == null);
    try std.testing.expect(std.mem.indexOf(u8, pg_queue.sql.reset, "cleaner_") == null);

    var ddl_chunks: usize = 0;
    var it = std.mem.splitSequence(u8, pg_queue.schema_sql, "-- migrate:split");
    while (it.next()) |chunk| {
        if (std.mem.trim(u8, chunk, " \t\r\n").len > 0) ddl_chunks += 1;
    }
    try std.testing.expectEqual(@as(usize, 7), ddl_chunks);
}

test "WorkItemState round-trips canonical SQL states and rejects unknown values" {
    const all_states = [_]pg_queue.WorkItemState{
        .blocked,
        .ready,
        .running,
        .retry,
        .completed,
        .dead,
    };
    for (all_states) |state| {
        try std.testing.expectEqual(state, try pg_queue.WorkItemState.fromSql(state.asSql()));
    }
    try std.testing.expectError(error.InvalidWorkItemState, pg_queue.WorkItemState.fromSql(""));
    try std.testing.expectError(error.InvalidWorkItemState, pg_queue.WorkItemState.fromSql("Blocked"));
    try std.testing.expectError(error.InvalidWorkItemState, pg_queue.WorkItemState.fromSql("failed"));
    try std.testing.expectError(error.InvalidWorkItemState, pg_queue.WorkItemState.fromSql("blocked "));
}

test "input validation rejects malformed arguments before touching the pool" {
    var pool = MockPool.init(std.testing.allocator, &.{});
    defer pool.deinit();
    const q = pg_queue.init(&pool, .{});

    const too_long_owner: [129]u8 = @splat('w');
    const too_long_err: [129]u8 = @splat('e');
    const too_long_kind: [81]u8 = @splat('k');

    try std.testing.expectError(error.InvalidLeaseOwner, q.claim(std.testing.allocator, "", 1000));
    try std.testing.expectError(error.InvalidLeaseOwner, q.claim(std.testing.allocator, &too_long_owner, 1000));
    try std.testing.expectError(error.InvalidLeaseDuration, q.claim(std.testing.allocator, "worker-1", 0));
    try std.testing.expectError(error.InvalidLeaseDuration, q.claim(std.testing.allocator, "worker-1", -10));
    try std.testing.expectError(error.InvalidWorkKind, q.claimWithOptions(std.testing.allocator, "worker-1", 1000, .{ .kind = "" }));
    try std.testing.expectError(error.InvalidWorkKind, q.claimWithOptions(std.testing.allocator, "worker-1", 1000, .{ .kind = &too_long_kind }));
    try std.testing.expectError(error.InvalidWorkKind, q.claimWithOptions(std.testing.allocator, "worker-1", 1000, .{
        .kind_cap = .{ .kind = "", .max_running_per_job = 2 },
    }));
    try std.testing.expectError(error.InvalidConcurrencyCap, q.claimWithOptions(std.testing.allocator, "worker-1", 1000, .{
        .kind_cap = .{ .kind = "batch.chunk", .max_running_per_job = 0 },
    }));
    try std.testing.expectError(error.InvalidWorkKind, q.claimWithOptions(std.testing.allocator, "worker-1", 1000, .{
        .job_hold = .{ .kind = "" },
    }));
    try std.testing.expectError(error.InvalidWorkKind, q.claimWithOptions(std.testing.allocator, "worker-1", 1000, .{
        .job_hold = .{ .kind = &too_long_kind },
    }));
    try std.testing.expectError(error.InvalidErrorCode, q.claimWithOptions(std.testing.allocator, "worker-1", 1000, .{
        .job_hold = .{ .error_code = "" },
    }));
    try std.testing.expectError(error.InvalidErrorCode, q.claimWithOptions(std.testing.allocator, "worker-1", 1000, .{
        .job_hold = .{ .error_code = &too_long_err },
    }));

    try std.testing.expectError(error.InvalidLeaseOwner, q.renewLease(1, "", 1000));
    try std.testing.expectError(error.InvalidLeaseDuration, q.renewLease(1, "worker-1", 0));
    try std.testing.expectError(error.InvalidIdempotencyKey, q.complete(1, "worker-1", ""));
    try std.testing.expectError(error.InvalidErrorCode, q.fail(1, "worker-1", "", false, 100));
    try std.testing.expectError(error.InvalidErrorCode, q.fail(1, "worker-1", &too_long_err, false, 100));
    try std.testing.expectError(error.InvalidRetryDelay, q.fail(1, "worker-1", "boom", false, -1));

    try std.testing.expectError(error.InvalidWorkKind, q.enqueue(std.testing.allocator, .{ .kind = "" }));
    try std.testing.expectError(error.InvalidPayload, q.enqueue(std.testing.allocator, .{ .kind = "a", .payload = "" }));
    try std.testing.expectError(error.InvalidPayloadVersion, q.enqueue(std.testing.allocator, .{ .kind = "a", .payload_version = 0 }));
    try std.testing.expectError(error.InvalidDelay, q.enqueue(std.testing.allocator, .{ .kind = "a", .delay_ms = -5 }));
    try std.testing.expectError(error.InvalidMaxAttempts, q.enqueue(std.testing.allocator, .{ .kind = "a", .max_attempts = 0 }));
    try std.testing.expectError(error.InvalidChunkId, q.enqueue(std.testing.allocator, .{ .kind = "a", .chunk_id = -1 }));
    try std.testing.expectError(error.InvalidJobId, q.enqueue(std.testing.allocator, .{ .kind = "a", .job_id = "" }));
    try std.testing.expectError(error.InvalidCorrelationId, q.enqueue(std.testing.allocator, .{ .kind = "a", .correlation_id = "" }));
    try std.testing.expectError(error.InvalidIdempotencyKey, q.enqueue(std.testing.allocator, .{ .kind = "a", .idempotency_key = "" }));
    try std.testing.expectError(error.EmptyJob, q.enqueueJob(std.testing.allocator, &.{}));

    try std.testing.expectEqual(@as(usize, 0), pool.calls.items.len);
    try std.testing.expectEqual(@as(usize, 0), pool.open_conns);
}

test "uncapped claim returns owned WorkItem and rolls back cleanly on allocation failure" {
    const script = [_]ScriptedReply{
        .{ .row_cells = &sample_work_cells },
    };
    var pool = MockPool.init(std.testing.allocator, &script);
    defer pool.deinit();
    const q = pg_queue.Queue(MockPool).init(&pool, .{});

    var claimed = (try q.claim(std.testing.allocator, "worker-a", 30_000)).?;
    defer claimed.deinit();

    try std.testing.expectEqual(@as(i64, 42), claimed.id);
    try std.testing.expectEqualStrings(sample_job_id, claimed.job_id);
    try std.testing.expectEqualStrings("email.send", claimed.kind);
    try std.testing.expectEqualStrings("{\"to\":\"user@example.com\"}", claimed.payload);
    try std.testing.expectEqual(@as(i32, 3), claimed.chunk_id);
    try std.testing.expectEqualStrings(sample_corr_id, claimed.correlation_id);
    try std.testing.expectEqualStrings(sample_job_id ++ ":email.send:3", claimed.idempotency_key);
    try std.testing.expectEqual(@as(i32, 2), claimed.attempts);
    try std.testing.expectEqual(@as(i32, 5), claimed.max_attempts);

    try std.testing.expectEqual(@as(usize, 1), pool.calls.items.len);
    try std.testing.expectEqualStrings(pg_queue.sql.claim_uncapped, pool.calls.items[0].sql);
    try std.testing.expectEqualStrings("worker-a|30000", pool.calls.items[0].params_summary);
    try std.testing.expectEqual(@as(usize, 1), pool.commits);
    try std.testing.expectEqual(@as(usize, 0), pool.rollbacks);
    try std.testing.expectEqual(@as(usize, 0), pool.open_conns);

    // Inject allocation failure at every step of WorkItem decoding (5 string dupes)
    // to verify zero leaks and automatic transaction rollback.
    for (0..5) |fail_idx| {
        var oom_pool = MockPool.init(std.testing.allocator, &script);
        defer oom_pool.deinit();
        var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = fail_idx });
        const oom_q = pg_queue.init(&oom_pool, .{});

        try std.testing.expectError(
            error.OutOfMemory,
            oom_q.claim(failing.allocator(), "worker-a", 30_000),
        );
        try std.testing.expectEqual(@as(usize, 0), oom_pool.commits);
        try std.testing.expectEqual(@as(usize, 1), oom_pool.rollbacks);
        try std.testing.expectEqual(@as(usize, 0), oom_pool.open_conns);
    }

    // Commit failure after decoding WorkItem must free owned strings and roll back.
    var commit_fail_pool = MockPool.init(std.testing.allocator, &script);
    defer commit_fail_pool.deinit();
    commit_fail_pool.fail_commit = true;
    const commit_fail_q = pg_queue.init(&commit_fail_pool, .{});
    try std.testing.expectError(
        error.InjectedCommitFailure,
        commit_fail_q.claim(std.testing.allocator, "worker-a", 30_000),
    );
    try std.testing.expectEqual(@as(usize, 0), commit_fail_pool.commits);
    try std.testing.expectEqual(@as(usize, 1), commit_fail_pool.rollbacks);
    try std.testing.expectEqual(@as(usize, 0), commit_fail_pool.open_conns);
}

test "claim with kind filter and per-kind concurrency cap uses parameterized parent lock" {
    const parent_cells = [_]Cell{.{ .text = sample_job_id }};
    const script = [_]ScriptedReply{
        // 1. Capped claim without kind filter
        .{ .row_cells = &parent_cells },
        .{ .row_cells = &sample_work_cells },
        // 2. Capped claim with kind filter where parent lock succeeds but recheck returns empty
        .{ .row_cells = &parent_cells },
        .{ .row_none = {} },
        // 3. Capped claim where no eligible parent job exists
        .{ .row_none = {} },
        // 4. Uncapped claim with kind filter
        .{ .row_cells = &sample_work_cells },
    };
    var pool = MockPool.init(std.testing.allocator, &script);
    defer pool.deinit();

    const q = pg_queue.Queue(MockPool).init(&pool, .{
        .claim = .{
            .kind_cap = .{ .kind = "batch.chunk", .max_running_per_job = 3 },
        },
    });

    var item1 = (try q.claim(std.testing.allocator, "worker-1", 15_000)).?;
    defer item1.deinit();
    try std.testing.expectEqualStrings(pg_queue.sql.claim_capped_lock_parent, pool.calls.items[0].sql);
    try std.testing.expectEqualStrings("batch.chunk|3", pool.calls.items[0].params_summary);
    try std.testing.expectEqualStrings(pg_queue.sql.claim_capped_update, pool.calls.items[1].sql);
    try std.testing.expectEqualStrings("worker-1|15000|" ++ sample_job_id ++ "|batch.chunk|3", pool.calls.items[1].params_summary);

    const item2 = try q.claimWithOptions(std.testing.allocator, "worker-1", 15_000, .{
        .kind = "batch.chunk",
        .kind_cap = .{ .kind = "batch.chunk", .max_running_per_job = 2 },
    });
    try std.testing.expect(item2 == null);
    try std.testing.expectEqualStrings(pg_queue.sql.claim_capped_lock_parent_by_kind, pool.calls.items[2].sql);
    try std.testing.expectEqualStrings("batch.chunk|2|batch.chunk", pool.calls.items[2].params_summary);
    try std.testing.expectEqualStrings(pg_queue.sql.claim_capped_update_by_kind, pool.calls.items[3].sql);
    try std.testing.expectEqualStrings("worker-1|15000|" ++ sample_job_id ++ "|batch.chunk|2|batch.chunk", pool.calls.items[3].params_summary);

    const item3 = try q.claim(std.testing.allocator, "worker-1", 15_000);
    try std.testing.expect(item3 == null);

    var item4 = (try q.claimWithOptions(std.testing.allocator, "worker-1", 15_000, .{ .kind = "email.send" })).?;
    defer item4.deinit();
    try std.testing.expectEqualStrings(pg_queue.sql.claim_by_kind, pool.calls.items[5].sql);
    try std.testing.expectEqualStrings("worker-1|15000|email.send", pool.calls.items[5].params_summary);

    try std.testing.expectEqual(@as(usize, 4), pool.commits);
    try std.testing.expectEqual(@as(usize, 0), pool.rollbacks);
    try std.testing.expectEqual(@as(usize, 0), pool.open_conns);
}

test "renewLease, complete, fail, retry, retryWithSchedule, and deadLetter semantics" {
    const parent_job = [_]Cell{.{ .text = sample_job_id }};
    const retry_state = [_]Cell{.{ .text = "retry" }};
    const dead_state = [_]Cell{.{ .text = "dead" }};

    const script = [_]ScriptedReply{
        // renewLease ok
        .{ .exec_affected = 1 },
        // renewLease lost
        .{ .exec_affected = 0 },
        // complete ok (updateComplete + insertEffect + lock parent + refresh + terminal)
        .{ .exec_affected = 1 },
        .{ .exec_affected = 1 },
        .{ .row_cells = &parent_job },
        .{ .exec_affected = 1 },
        .{ .exec_affected = 1 },
        // complete lease lost -> rollback
        .{ .exec_affected = 0 },
        // retry -> .retry
        .{ .row_cells = &retry_state },
        .{ .row_cells = &parent_job },
        .{ .exec_affected = 1 },
        .{ .exec_affected = 0 },
        // retryWithSchedule -> .retry with 300_000 ms for attempt 2
        .{ .row_cells = &retry_state },
        .{ .row_cells = &parent_job },
        .{ .exec_affected = 1 },
        .{ .exec_affected = 0 },
        // deadLetter -> .dead
        .{ .row_cells = &dead_state },
        .{ .row_cells = &parent_job },
        .{ .exec_affected = 1 },
        .{ .exec_affected = 1 },
    };

    var pool = MockPool.init(std.testing.allocator, &script);
    defer pool.deinit();
    const q = pg_queue.init(&pool, .{});

    try q.renewLease(42, "worker-1", 5000);
    try std.testing.expectError(error.LeaseLost, q.renewLease(42, "worker-1", 5000));

    try q.complete(42, "worker-1", "idem-42");
    try std.testing.expectError(error.LeaseLost, q.complete(42, "worker-1", "idem-42"));
    try std.testing.expectEqual(@as(usize, 1), pool.rollbacks);

    const disp1 = try q.retry(42, "worker-1", "upstream_503", 12_000);
    try std.testing.expectEqual(pg_queue.FailureDisposition.retry, disp1);

    const dummy_item: pg_queue.WorkItem = .{
        .allocator = std.testing.allocator,
        .id = 42,
        .job_id = sample_job_id,
        .kind = "email.send",
        .payload = "{}",
        .chunk_id = 0,
        .correlation_id = sample_corr_id,
        .idempotency_key = "idem-42",
        .attempts = 2,
        .max_attempts = 4,
    };
    const disp2 = try q.retryWithSchedule(&dummy_item, "worker-1", "rate_limited", pg_queue.retry.Schedule.default);
    try std.testing.expectEqual(pg_queue.FailureDisposition.retry, disp2);
    // Verify delay 300_000 ms was bound on the updateFailure call (call index 12).
    try std.testing.expectEqualStrings("42|worker-1|rate_limited|false|300000", pool.calls.items[12].params_summary);

    try q.deadLetter(42, "worker-1", "invalid_payload");
    try std.testing.expectEqualStrings("42|worker-1|invalid_payload|true|0", pool.calls.items[16].params_summary);

    try std.testing.expectEqual(@as(usize, 4), pool.commits);
    try std.testing.expectEqual(@as(usize, 1), pool.rollbacks);
    try std.testing.expectEqual(@as(usize, 0), pool.open_conns);
}

test "reclaimExpiredLeases refreshes job states only when leases are reclaimed" {
    const script = [_]ScriptedReply{
        // First pass: 0 expired
        .{ .exec_affected = 0 },
        // Second pass: 3 expired -> refreshAllJobStates (2 statements)
        .{ .exec_affected = 3 },
        .{ .exec_affected = 2 },
        .{ .exec_affected = 1 },
    };
    var pool = MockPool.init(std.testing.allocator, &script);
    defer pool.deinit();
    const q = pg_queue.init(&pool, .{});

    try std.testing.expectEqual(@as(i64, 0), try q.reclaimExpiredLeases());
    try std.testing.expectEqual(@as(usize, 1), pool.calls.items.len);

    try std.testing.expectEqual(@as(i64, 3), try q.recoverExpired());
    try std.testing.expectEqual(@as(usize, 4), pool.calls.items.len);
    try std.testing.expectEqualStrings(pg_queue.sql.refresh_all_job_states, pool.calls.items[2].sql);
    try std.testing.expectEqualStrings(pg_queue.sql.insert_all_terminal_events, pool.calls.items[3].sql);
    try std.testing.expectEqual(@as(usize, 2), pool.commits);
    try std.testing.expectEqual(@as(usize, 0), pool.open_conns);
}

test "enqueue, enqueueJob, hasUnfinished, stats, and reset" {
    const enq_row = [_]Cell{ .{ .i64 = 101 }, .{ .text = sample_job_id } };
    const job_row = [_]Cell{.{ .text = sample_job_id }};
    const item_row_a = [_]Cell{ .{ .i64 = 201 }, .{ .text = sample_job_id } };
    const item_row_b = [_]Cell{ .{ .i64 = 202 }, .{ .text = sample_job_id } };
    const true_row = [_]Cell{.{ .bool = true }};
    const stats_row = [_]Cell{
        .{ .i64 = 4 },  .{ .i64 = 1 }, .{ .i64 = 2 }, .{ .i64 = 3 },
        .{ .i64 = 10 }, .{ .i64 = 1 }, .{ .i64 = 9 }, .{ .i64 = 3 },
        .{ .i32 = 4 },  .{ .i64 = 2 },
    };

    const script = [_]ScriptedReply{
        // enqueue creating a new job
        .{ .row_cells = &enq_row },
        // enqueue attaching to existing job
        .{ .row_cells = &enq_row },
        // enqueueJob (insert_job + 2 items)
        .{ .row_cells = &job_row },
        .{ .row_cells = &item_row_a },
        .{ .row_cells = &item_row_b },
        // hasUnfinished
        .{ .row_cells = &true_row },
        // stats
        .{ .row_cells = &stats_row },
        // reset
        .{ .exec_affected = null },
    };
    var pool = MockPool.init(std.testing.allocator, &script);
    defer pool.deinit();
    const q = pg_queue.init(&pool, .{});

    var single = try q.enqueue(std.testing.allocator, .{
        .kind = "email.send",
        .payload = "{\"id\":1}",
        .priority = 5,
        .delay_ms = 250,
    });
    defer single.deinit();
    try std.testing.expectEqual(@as(i64, 101), single.work_item_id);
    try std.testing.expectEqualStrings(sample_job_id, single.job_id);
    try std.testing.expectEqualStrings(pg_queue.sql.enqueue_with_new_job, pool.calls.items[0].sql);

    var attached = try q.enqueue(std.testing.allocator, .{
        .kind = "email.finalize",
        .state = .blocked,
        .job_id = sample_job_id,
        .chunk_id = 1,
        .idempotency_key = "custom-key",
    });
    defer attached.deinit();
    try std.testing.expectEqualStrings(pg_queue.sql.enqueue_for_job, pool.calls.items[1].sql);

    const job_id = try q.enqueueJob(std.testing.allocator, &.{
        .{ .kind = "batch.chunk", .chunk_id = 0, .payload = "{\"part\":0}" },
        .{ .kind = "batch.finalize", .chunk_id = 1, .state = .blocked },
    });
    defer std.testing.allocator.free(job_id);
    try std.testing.expectEqualStrings(sample_job_id, job_id);
    try std.testing.expectEqualStrings("2", pool.calls.items[2].params_summary);
    try std.testing.expectEqual(@as(usize, 1), pool.commits);

    try std.testing.expect(try q.hasUnfinished());

    const s = try q.stats();
    try std.testing.expectEqual(@as(i64, 10), s.unfinished());
    try std.testing.expectEqual(@as(i64, 10), s.completed);
    try std.testing.expectEqual(@as(i64, 1), s.dead);
    try std.testing.expectEqual(@as(i64, 9), s.effects);
    try std.testing.expectEqual(@as(i64, 3), s.workers);
    try std.testing.expectEqual(@as(i32, 4), s.max_attempts_seen);
    try std.testing.expectEqual(@as(i64, 2), s.terminal_events);

    try q.reset();
    try std.testing.expectEqualStrings(pg_queue.sql.reset, pool.calls.items[7].sql);
    try std.testing.expectEqual(@as(usize, 0), pool.open_conns);
}

test "enqueueJob rolls back and frees job_id if mid-batch item insert fails" {
    const job_row = [_]Cell{.{ .text = sample_job_id }};
    const item_row_a = [_]Cell{ .{ .i64 = 201 }, .{ .text = sample_job_id } };
    const script = [_]ScriptedReply{
        .{ .row_cells = &job_row },
        .{ .row_cells = &item_row_a },
        .{ .row_err = error.UniqueViolation },
    };
    var pool = MockPool.init(std.testing.allocator, &script);
    defer pool.deinit();
    const q = pg_queue.init(&pool, .{});

    try std.testing.expectError(error.UniqueViolation, q.enqueueJob(std.testing.allocator, &.{
        .{ .kind = "batch.chunk", .chunk_id = 0 },
        .{ .kind = "batch.chunk", .chunk_id = 0 },
    }));
    try std.testing.expectEqual(@as(usize, 0), pool.commits);
    try std.testing.expectEqual(@as(usize, 1), pool.rollbacks);
    try std.testing.expectEqual(@as(usize, 0), pool.open_conns);
}

test "low-level transactional helpers work directly on caller-owned connections" {
    const parent_job = [_]Cell{.{ .text = sample_job_id }};
    const script = [_]ScriptedReply{
        .{ .exec_affected = 1 },
        .{ .exec_affected = 1 },
        .{ .row_cells = &parent_job },
        .{ .exec_affected = 1 },
        .{ .exec_affected = 1 },
    };
    var pool = MockPool.init(std.testing.allocator, &script);
    defer pool.deinit();

    const conn = try pool.acquire();
    defer conn.release();
    try conn.begin();
    try pg_queue.updateComplete(conn, 7, "worker-direct");
    try pg_queue.insertEffect(conn, 7, "idem-7", "worker-direct");
    try pg_queue.refreshJobState(conn, 7);
    try conn.commit();

    try std.testing.expectEqual(@as(usize, 1), pool.commits);
    try std.testing.expectEqual(@as(usize, 5), pool.calls.items.len);
}

test "duck typing supports value Conn and non-error Row.deinit adapters" {
    var pool: ValueConnPool = .{ .unfinished = true };
    const q = pg_queue.Queue(ValueConnPool).init(&pool, .{});
    try std.testing.expect(try q.hasUnfinished());
    try q.renewLease(9, "worker-v", 1000);
    try std.testing.expectEqual(@as(i64, 1), try q.reclaimExpiredLeases());
    try std.testing.expectEqual(@as(usize, 1), pool.commits);
    var conn = try pool.acquire();
    defer conn.release();
    try pg_queue.updateComplete(&conn, 9, "worker-v");
}

test "retry.Schedule handles defaults, custom schedules, overrides, clamping, and validation" {
    const def = pg_queue.retry.Schedule.default;
    try def.validate();
    try std.testing.expectEqual(@as(usize, 3), def.maxRetries());
    try std.testing.expectEqual(@as(i64, 60_000), def.delayFor(-5));
    try std.testing.expectEqual(@as(i64, 60_000), def.delayFor(0));
    try std.testing.expectEqual(@as(i64, 60_000), def.delayFor(1));
    try std.testing.expectEqual(@as(i64, 300_000), def.delayFor(2));
    try std.testing.expectEqual(@as(i64, 900_000), def.delayFor(3));
    try std.testing.expectEqual(@as(i64, 900_000), def.delayFor(99));
    try std.testing.expectEqual(@as(i64, 50), def.delayWithOverride(2, 50));
    try std.testing.expectEqual(@as(i64, 1), def.delayWithOverride(2, 0));

    const custom: pg_queue.retry.Schedule = .{
        .delays_ms = &.{ 500, 2_000, 10_000, 30_000 },
        .min_delay_ms = 100,
    };
    try custom.validate();
    try std.testing.expectEqual(@as(i64, 500), custom.delayFor(1));
    try std.testing.expectEqual(@as(i64, 2_000), custom.delayFor(2));
    try std.testing.expectEqual(@as(i64, 10_000), custom.delayFor(3));
    try std.testing.expectEqual(@as(i64, 30_000), custom.delayFor(4));
    try std.testing.expectEqual(@as(i64, 30_000), custom.delayFor(8));
    try std.testing.expectEqual(@as(i64, 100), custom.delayWithOverride(1, 25));

    const overridden: pg_queue.retry.Schedule = .{
        .delays_ms = &.{},
        .override_ms = 250,
    };
    try overridden.validate();
    try std.testing.expectEqual(@as(i64, 250), overridden.delayFor(1));

    try std.testing.expectError(
        error.EmptyRetrySchedule,
        (pg_queue.retry.Schedule{ .delays_ms = &.{} }).validate(),
    );
    try std.testing.expectError(
        error.InvalidMinDelay,
        (pg_queue.retry.Schedule{ .min_delay_ms = -1 }).validate(),
    );
    try std.testing.expectError(
        error.InvalidRetryDelay,
        (pg_queue.retry.Schedule{ .delays_ms = &.{ 100, -5 } }).validate(),
    );
    try std.testing.expectError(
        error.InvalidRetryDelay,
        (pg_queue.retry.Schedule{ .override_ms = -10 }).validate(),
    );
}

test "validateClaimOptions accepts valid job_hold filters and rejects malformed ones" {
    const max_kind: [pg_queue.max_kind_len]u8 = @splat('k');
    const max_err: [pg_queue.max_error_code_len]u8 = @splat('e');
    const too_long_kind: [pg_queue.max_kind_len + 1]u8 = @splat('k');
    const too_long_err: [pg_queue.max_error_code_len + 1]u8 = @splat('e');

    try pg_queue.validateClaimOptions(.{});
    try pg_queue.validateClaimOptions(.{ .job_hold = .{} });
    try pg_queue.validateClaimOptions(.{
        .job_hold = .{
            .kind = "batch.chunk",
            .state = .blocked,
            .error_code = "upstream_ip_denied",
        },
    });
    try pg_queue.validateClaimOptions(.{
        .kind = "batch.chunk",
        .kind_cap = .{ .kind = "batch.chunk", .max_running_per_job = 2 },
        .job_hold = .{
            .kind = &max_kind,
            .state = .dead,
            .error_code = &max_err,
        },
    });
    try pg_queue.validateClaimOptions(.{
        .job_hold = .{ .kind = null, .state = .retry, .error_code = null },
    });

    try pg_queue.validateJobHoldFilter(.{});
    try std.testing.expectError(error.InvalidWorkKind, pg_queue.validateJobHoldFilter(.{ .kind = "" }));
    try std.testing.expectError(error.InvalidWorkKind, pg_queue.validateJobHoldFilter(.{ .kind = &too_long_kind }));
    try std.testing.expectError(error.InvalidErrorCode, pg_queue.validateJobHoldFilter(.{ .error_code = "" }));
    try std.testing.expectError(error.InvalidErrorCode, pg_queue.validateJobHoldFilter(.{ .error_code = &too_long_err }));

    try std.testing.expectError(error.InvalidWorkKind, pg_queue.validateClaimOptions(.{
        .job_hold = .{ .kind = "", .state = .blocked, .error_code = "ok" },
    }));
    try std.testing.expectError(error.InvalidWorkKind, pg_queue.validateClaimOptions(.{
        .job_hold = .{ .kind = &too_long_kind, .state = .blocked, .error_code = "ok" },
    }));
    try std.testing.expectError(error.InvalidErrorCode, pg_queue.validateClaimOptions(.{
        .job_hold = .{ .kind = "batch.chunk", .state = .blocked, .error_code = "" },
    }));
    try std.testing.expectError(error.InvalidErrorCode, pg_queue.validateClaimOptions(.{
        .job_hold = .{ .kind = "batch.chunk", .state = .blocked, .error_code = &too_long_err },
    }));
}

test "claim matrix covers all kind_cap x job_hold x kind combinations with exact SQL and bound params" {
    const parent_cells = [_]Cell{.{ .text = sample_job_id }};
    const script = [_]ScriptedReply{
        // 1. kind_cap = null, job_hold = null, kind = null
        .{ .row_cells = &sample_work_cells },
        // 2. kind_cap = null, job_hold = null, kind = set
        .{ .row_cells = &sample_work_cells },
        // 3. kind_cap = null, job_hold = full, kind = null
        .{ .row_cells = &sample_work_cells },
        // 4. kind_cap = null, job_hold = wildcards (kind=null, error_code=null), kind = null
        .{ .row_cells = &sample_work_cells },
        // 5. kind_cap = null, job_hold = full, kind = set
        .{ .row_cells = &sample_work_cells },
        // 6. kind_cap = set, job_hold = null, kind = null
        .{ .row_cells = &parent_cells },
        .{ .row_cells = &sample_work_cells },
        // 7. kind_cap = set, job_hold = null, kind = set
        .{ .row_cells = &parent_cells },
        .{ .row_cells = &sample_work_cells },
        // 8. kind_cap = set, job_hold = full, kind = null
        .{ .row_cells = &parent_cells },
        .{ .row_cells = &sample_work_cells },
        // 9. kind_cap = set, job_hold = full, kind = set
        .{ .row_cells = &parent_cells },
        .{ .row_cells = &sample_work_cells },
        // 10. kind_cap = set, job_hold = partial (kind=null), kind = null -> post-lock recheck empty
        .{ .row_cells = &parent_cells },
        .{ .row_none = {} },
        // 11. kind_cap = set, job_hold = full, kind = null -> parent lock empty
        .{ .row_none = {} },
    };

    var pool = MockPool.init(std.testing.allocator, &script);
    defer pool.deinit();
    const q = pg_queue.init(&pool, .{});

    const full_hold: pg_queue.JobHoldFilter = .{
        .kind = "batch.chunk",
        .state = .blocked,
        .error_code = "upstream_ip_denied",
    };
    const cap: pg_queue.KindConcurrencyCap = .{
        .kind = "batch.chunk",
        .max_running_per_job = 2,
    };

    // 1. uncapped, no hold, any kind
    {
        var item = (try q.claimWithOptions(std.testing.allocator, "w1", 10_000, .{})).?;
        defer item.deinit();
        try std.testing.expectEqualStrings(pg_queue.sql.claim_uncapped, pool.calls.items[0].sql);
        try std.testing.expectEqualStrings("w1|10000", pool.calls.items[0].params_summary);
    }

    // 2. uncapped, no hold, filtered kind
    {
        var item = (try q.claimWithOptions(std.testing.allocator, "w1", 10_000, .{
            .kind = "batch.chunk",
        })).?;
        defer item.deinit();
        try std.testing.expectEqualStrings(pg_queue.sql.claim_by_kind, pool.calls.items[1].sql);
        try std.testing.expectEqualStrings("w1|10000|batch.chunk", pool.calls.items[1].params_summary);
    }

    // 3. uncapped, full hold, any kind
    {
        var item = (try q.claimWithOptions(std.testing.allocator, "w1", 10_000, .{
            .job_hold = full_hold,
        })).?;
        defer item.deinit();
        try std.testing.expectEqualStrings(pg_queue.sql.claim_uncapped_with_hold, pool.calls.items[2].sql);
        try std.testing.expectEqualStrings("w1|10000|blocked|batch.chunk|upstream_ip_denied", pool.calls.items[2].params_summary);
    }

    // 4. uncapped, wildcard hold (state=.dead, kind=null, error_code=null), any kind
    {
        var item = (try q.claimWithOptions(std.testing.allocator, "w1", 10_000, .{
            .job_hold = .{ .state = .dead },
        })).?;
        defer item.deinit();
        try std.testing.expectEqualStrings(pg_queue.sql.claim_uncapped_with_hold, pool.calls.items[3].sql);
        try std.testing.expectEqualStrings("w1|10000|dead|<null>|<null>", pool.calls.items[3].params_summary);
    }

    // 5. uncapped, full hold, filtered kind
    {
        var item = (try q.claimWithOptions(std.testing.allocator, "w1", 10_000, .{
            .kind = "batch.finalize",
            .job_hold = full_hold,
        })).?;
        defer item.deinit();
        try std.testing.expectEqualStrings(pg_queue.sql.claim_by_kind_with_hold, pool.calls.items[4].sql);
        try std.testing.expectEqualStrings("w1|10000|batch.finalize|blocked|batch.chunk|upstream_ip_denied", pool.calls.items[4].params_summary);
    }

    // 6. capped, no hold, any kind
    {
        var item = (try q.claimWithOptions(std.testing.allocator, "w1", 10_000, .{
            .kind_cap = cap,
        })).?;
        defer item.deinit();
        try std.testing.expectEqualStrings(pg_queue.sql.claim_capped_lock_parent, pool.calls.items[5].sql);
        try std.testing.expectEqualStrings("batch.chunk|2", pool.calls.items[5].params_summary);
        try std.testing.expectEqualStrings(pg_queue.sql.claim_capped_update, pool.calls.items[6].sql);
        try std.testing.expectEqualStrings("w1|10000|" ++ sample_job_id ++ "|batch.chunk|2", pool.calls.items[6].params_summary);
    }

    // 7. capped, no hold, filtered kind
    {
        var item = (try q.claimWithOptions(std.testing.allocator, "w1", 10_000, .{
            .kind = "batch.chunk",
            .kind_cap = cap,
        })).?;
        defer item.deinit();
        try std.testing.expectEqualStrings(pg_queue.sql.claim_capped_lock_parent_by_kind, pool.calls.items[7].sql);
        try std.testing.expectEqualStrings("batch.chunk|2|batch.chunk", pool.calls.items[7].params_summary);
        try std.testing.expectEqualStrings(pg_queue.sql.claim_capped_update_by_kind, pool.calls.items[8].sql);
        try std.testing.expectEqualStrings("w1|10000|" ++ sample_job_id ++ "|batch.chunk|2|batch.chunk", pool.calls.items[8].params_summary);
    }

    // 8. capped, full hold, any kind (configured via Queue options)
    {
        const configured_q = pg_queue.init(&pool, .{
            .claim = .{
                .kind_cap = cap,
                .job_hold = full_hold,
            },
        });
        var item = (try configured_q.claim(std.testing.allocator, "w1", 10_000)).?;
        defer item.deinit();
        try std.testing.expectEqualStrings(pg_queue.sql.claim_capped_lock_parent_with_hold, pool.calls.items[9].sql);
        try std.testing.expectEqualStrings("batch.chunk|2|blocked|batch.chunk|upstream_ip_denied", pool.calls.items[9].params_summary);
        try std.testing.expectEqualStrings(pg_queue.sql.claim_capped_update_with_hold, pool.calls.items[10].sql);
        try std.testing.expectEqualStrings("w1|10000|" ++ sample_job_id ++ "|batch.chunk|2|blocked|batch.chunk|upstream_ip_denied", pool.calls.items[10].params_summary);
    }

    // 9. capped, full hold, filtered kind
    {
        var item = (try q.claimWithOptions(std.testing.allocator, "w1", 10_000, .{
            .kind = "batch.chunk",
            .kind_cap = cap,
            .job_hold = full_hold,
        })).?;
        defer item.deinit();
        try std.testing.expectEqualStrings(pg_queue.sql.claim_capped_lock_parent_by_kind_with_hold, pool.calls.items[11].sql);
        try std.testing.expectEqualStrings("batch.chunk|2|batch.chunk|blocked|batch.chunk|upstream_ip_denied", pool.calls.items[11].params_summary);
        try std.testing.expectEqualStrings(pg_queue.sql.claim_capped_update_by_kind_with_hold, pool.calls.items[12].sql);
        try std.testing.expectEqualStrings("w1|10000|" ++ sample_job_id ++ "|batch.chunk|2|batch.chunk|blocked|batch.chunk|upstream_ip_denied", pool.calls.items[12].params_summary);
    }

    // 10. capped, partial hold (kind=null), recheck returns null after parent lock
    {
        const item = try q.claimWithOptions(std.testing.allocator, "w1", 10_000, .{
            .kind_cap = cap,
            .job_hold = .{ .kind = null, .state = .blocked, .error_code = "rate_limited" },
        });
        try std.testing.expect(item == null);
        try std.testing.expectEqualStrings(pg_queue.sql.claim_capped_lock_parent_with_hold, pool.calls.items[13].sql);
        try std.testing.expectEqualStrings("batch.chunk|2|blocked|<null>|rate_limited", pool.calls.items[13].params_summary);
        try std.testing.expectEqualStrings(pg_queue.sql.claim_capped_update_with_hold, pool.calls.items[14].sql);
        try std.testing.expectEqualStrings("w1|10000|" ++ sample_job_id ++ "|batch.chunk|2|blocked|<null>|rate_limited", pool.calls.items[14].params_summary);
    }

    // 11. capped, full hold, parent lock returns null
    {
        const item = try q.claimWithOptions(std.testing.allocator, "w1", 10_000, .{
            .kind_cap = cap,
            .job_hold = full_hold,
        });
        try std.testing.expect(item == null);
        try std.testing.expectEqualStrings(pg_queue.sql.claim_capped_lock_parent_with_hold, pool.calls.items[15].sql);
    }

    try std.testing.expectEqual(@as(usize, 11), pool.commits);
    try std.testing.expectEqual(@as(usize, 0), pool.rollbacks);
    try std.testing.expectEqual(@as(usize, 0), pool.open_conns);
}

const SimWorkItem = struct {
    id: i64,
    job_id: []const u8,
    kind: []const u8,
    state: pg_queue.WorkItemState,
    priority: i32 = 0,
    attempts: i32 = 0,
    max_attempts: i32 = 5,
    chunk_id: i32 = 0,
    last_error_code: ?[]const u8 = null,
    idempotency_key: []const u8,
};

const SimHoldSpec = struct {
    state: []const u8,
    kind: ?[]const u8,
    error_code: ?[]const u8,
};

/// In-memory queue evaluator implementing the Pool/Conn/Row interface to test
/// job-level sibling hold semantics end-to-end through `Queue.claim`.
const SimulatedQueuePool = struct {
    items: []SimWorkItem,
    after_parent_lock: ?*const fn ([]SimWorkItem) void = null,
    commits: usize = 0,

    pub const Row = struct {
        kind: union(enum) {
            job_id: []const u8,
            item: *const SimWorkItem,
        },

        pub fn get(self: Row, comptime T: type, index: usize) !T {
            return switch (self.kind) {
                .job_id => |jid| if (index == 0 and T == []const u8) jid else error.ColumnOutOfBounds,
                .item => |it| switch (index) {
                    0 => if (T == i64) it.id else error.TypeMismatch,
                    1 => if (T == []const u8) it.job_id else error.TypeMismatch,
                    2 => if (T == []const u8) it.kind else error.TypeMismatch,
                    3 => if (T == []const u8) "{}" else error.TypeMismatch,
                    4 => if (T == i32) it.chunk_id else error.TypeMismatch,
                    5 => if (T == []const u8) it.job_id else error.TypeMismatch,
                    6 => if (T == []const u8) it.idempotency_key else error.TypeMismatch,
                    7 => if (T == i32) it.attempts else error.TypeMismatch,
                    8 => if (T == i32) it.max_attempts else error.TypeMismatch,
                    else => error.ColumnOutOfBounds,
                },
            };
        }

        pub fn deinit(_: *Row) void {}
    };

    pub const Conn = struct {
        pool: *SimulatedQueuePool,

        pub fn begin(_: *Conn) !void {}
        pub fn commit(self: *Conn) !void {
            self.pool.commits += 1;
        }
        pub fn rollback(_: *Conn) void {}
        pub fn release(_: *Conn) void {}
        pub fn exec(_: *Conn, _: []const u8, _: anytype) !?i64 {
            return 0;
        }

        pub fn row(self: *Conn, query: []const u8, args: anytype) !?Row {
            if (std.mem.eql(u8, query, pg_queue.sql.claim_uncapped)) {
                return self.pool.claimItem(null, null, null, null, null);
            } else if (std.mem.eql(u8, query, pg_queue.sql.claim_by_kind)) {
                return self.pool.claimItem(null, expectText(args, 2), null, null, null);
            } else if (std.mem.eql(u8, query, pg_queue.sql.claim_uncapped_with_hold)) {
                return self.pool.claimItem(null, null, null, null, .{
                    .state = expectText(args, 2),
                    .kind = expectOptText(args, 3),
                    .error_code = expectOptText(args, 4),
                });
            } else if (std.mem.eql(u8, query, pg_queue.sql.claim_by_kind_with_hold)) {
                return self.pool.claimItem(null, expectText(args, 2), null, null, .{
                    .state = expectText(args, 3),
                    .kind = expectOptText(args, 4),
                    .error_code = expectOptText(args, 5),
                });
            } else if (std.mem.eql(u8, query, pg_queue.sql.claim_capped_lock_parent)) {
                return self.pool.selectParentJob(expectText(args, 0), expectI64(args, 1), null, null);
            } else if (std.mem.eql(u8, query, pg_queue.sql.claim_capped_lock_parent_by_kind)) {
                return self.pool.selectParentJob(expectText(args, 0), expectI64(args, 1), expectText(args, 2), null);
            } else if (std.mem.eql(u8, query, pg_queue.sql.claim_capped_lock_parent_with_hold)) {
                return self.pool.selectParentJob(expectText(args, 0), expectI64(args, 1), null, .{
                    .state = expectText(args, 2),
                    .kind = expectOptText(args, 3),
                    .error_code = expectOptText(args, 4),
                });
            } else if (std.mem.eql(u8, query, pg_queue.sql.claim_capped_lock_parent_by_kind_with_hold)) {
                return self.pool.selectParentJob(expectText(args, 0), expectI64(args, 1), expectText(args, 2), .{
                    .state = expectText(args, 3),
                    .kind = expectOptText(args, 4),
                    .error_code = expectOptText(args, 5),
                });
            } else if (std.mem.eql(u8, query, pg_queue.sql.claim_capped_update)) {
                return self.pool.claimItem(expectText(args, 2), null, expectText(args, 3), expectI64(args, 4), null);
            } else if (std.mem.eql(u8, query, pg_queue.sql.claim_capped_update_by_kind)) {
                return self.pool.claimItem(expectText(args, 2), expectText(args, 5), expectText(args, 3), expectI64(args, 4), null);
            } else if (std.mem.eql(u8, query, pg_queue.sql.claim_capped_update_with_hold)) {
                return self.pool.claimItem(expectText(args, 2), null, expectText(args, 3), expectI64(args, 4), .{
                    .state = expectText(args, 5),
                    .kind = expectOptText(args, 6),
                    .error_code = expectOptText(args, 7),
                });
            } else if (std.mem.eql(u8, query, pg_queue.sql.claim_capped_update_by_kind_with_hold)) {
                return self.pool.claimItem(expectText(args, 2), expectText(args, 5), expectText(args, 3), expectI64(args, 4), .{
                    .state = expectText(args, 6),
                    .kind = expectOptText(args, 7),
                    .error_code = expectOptText(args, 8),
                });
            }
            return error.UnsupportedQuery;
        }
    };

    pub fn acquire(self: *SimulatedQueuePool) !Conn {
        return .{ .pool = self };
    }
    pub fn exec(self: *SimulatedQueuePool, query: []const u8, args: anytype) !?i64 {
        var c = try self.acquire();
        return c.exec(query, args);
    }
    pub fn row(self: *SimulatedQueuePool, query: []const u8, args: anytype) !?Row {
        var c = try self.acquire();
        return c.row(query, args);
    }

    fn runningCount(self: *const SimulatedQueuePool, job_id: []const u8, cap_kind: []const u8) i64 {
        var count: i64 = 0;
        for (self.items) |it| {
            if (std.mem.eql(u8, it.job_id, job_id) and
                std.mem.eql(u8, it.kind, cap_kind) and
                it.state == .running)
            {
                count += 1;
            }
        }
        return count;
    }

    fn jobIsHeld(self: *const SimulatedQueuePool, job_id: []const u8, hold: SimHoldSpec) bool {
        for (self.items) |sibling| {
            if (!std.mem.eql(u8, sibling.job_id, job_id)) continue;
            if (!std.mem.eql(u8, sibling.state.asSql(), hold.state)) continue;
            if (hold.kind) |k| {
                if (!std.mem.eql(u8, sibling.kind, k)) continue;
            }
            if (hold.error_code) |code| {
                const sibling_err = sibling.last_error_code orelse continue;
                if (!std.mem.eql(u8, sibling_err, code)) continue;
            }
            return true;
        }
        return false;
    }

    fn isEligible(
        self: *const SimulatedQueuePool,
        it: SimWorkItem,
        job_filter: ?[]const u8,
        kind_filter: ?[]const u8,
        cap_kind: ?[]const u8,
        cap_limit: ?i64,
        hold: ?SimHoldSpec,
    ) bool {
        if (job_filter) |jf| {
            if (!std.mem.eql(u8, it.job_id, jf)) return false;
        }
        if (it.state != .ready and it.state != .retry) return false;
        if (it.attempts >= it.max_attempts) return false;
        if (kind_filter) |kf| {
            if (!std.mem.eql(u8, it.kind, kf)) return false;
        }
        if (hold) |h| {
            if (self.jobIsHeld(it.job_id, h)) return false;
        }
        if (cap_kind) |ck| {
            if (std.mem.eql(u8, it.kind, ck) and self.runningCount(it.job_id, ck) >= cap_limit.?) {
                return false;
            }
        }
        return true;
    }

    fn selectParentJob(
        self: *SimulatedQueuePool,
        cap_kind: []const u8,
        cap_limit: i64,
        kind_filter: ?[]const u8,
        hold: ?SimHoldSpec,
    ) ?Row {
        var best_idx: ?usize = null;
        for (self.items, 0..) |it, idx| {
            if (!self.isEligible(it, null, kind_filter, cap_kind, cap_limit, hold)) continue;
            if (best_idx) |bi| {
                const best = self.items[bi];
                const it_running = self.runningCount(it.job_id, cap_kind);
                const best_running = self.runningCount(best.job_id, cap_kind);
                const better = (it.priority > best.priority) or
                    (it.priority == best.priority and it_running < best_running) or
                    (it.priority == best.priority and it_running == best_running and it.id < best.id);
                if (better) best_idx = idx;
            } else {
                best_idx = idx;
            }
        }
        const chosen_idx = best_idx orelse return null;
        const job_id = self.items[chosen_idx].job_id;
        if (self.after_parent_lock) |hook| {
            hook(self.items);
        }
        return .{ .kind = .{ .job_id = job_id } };
    }

    fn claimItem(
        self: *SimulatedQueuePool,
        job_filter: ?[]const u8,
        kind_filter: ?[]const u8,
        cap_kind: ?[]const u8,
        cap_limit: ?i64,
        hold: ?SimHoldSpec,
    ) ?Row {
        var best_idx: ?usize = null;
        for (self.items, 0..) |it, idx| {
            if (!self.isEligible(it, job_filter, kind_filter, cap_kind, cap_limit, hold)) continue;
            if (best_idx) |bi| {
                const best = self.items[bi];
                const better = (it.priority > best.priority) or
                    (it.priority == best.priority and it.id < best.id);
                if (better) best_idx = idx;
            } else {
                best_idx = idx;
            }
        }
        const chosen_idx = best_idx orelse return null;
        self.items[chosen_idx].state = .running;
        self.items[chosen_idx].attempts += 1;
        return .{ .kind = .{ .item = &self.items[chosen_idx] } };
    }

    fn expectText(args: anytype, comptime idx: usize) []const u8 {
        const fields = @typeInfo(@TypeOf(args)).@"struct".field_names;
        if (idx >= fields.len) unreachable;
        const val = @field(args, fields[idx]);
        const T = @TypeOf(val);
        switch (@typeInfo(T)) {
            .pointer => |info| {
                if (info.size == .slice and info.child == u8) return val;
                if (info.size == .one and @typeInfo(info.child) == .array and @typeInfo(info.child).array.child == u8) {
                    return val;
                }
            },
            else => {},
        }
        unreachable;
    }

    fn expectOptText(args: anytype, comptime idx: usize) ?[]const u8 {
        const fields = @typeInfo(@TypeOf(args)).@"struct".field_names;
        if (idx >= fields.len) unreachable;
        const val = @field(args, fields[idx]);
        if (@TypeOf(val) == ?[]const u8) return val;
        unreachable;
    }

    fn expectI64(args: anytype, comptime idx: usize) i64 {
        const fields = @typeInfo(@TypeOf(args)).@"struct".field_names;
        if (idx >= fields.len) unreachable;
        const val = @field(args, fields[idx]);
        if (@TypeOf(val) == i64) return val;
        unreachable;
    }
};

fn flipJobAToBlocked(items: []SimWorkItem) void {
    items[0].state = .blocked;
    items[0].last_error_code = "upstream_ip_denied";
}

test "job_hold prevents claiming sibling items in held jobs while allowing other jobs" {
    const job_a = "11111111-1111-1111-1111-111111111111";
    const job_b = "22222222-2222-2222-2222-222222222222";
    const job_c = "33333333-3333-3333-3333-333333333333";

    // Capped two-step claim with specific (kind, state, error_code) hold:
    // Job A has highest priority (10) and both matching-kind and other-kind ready items,
    // but its blocked sibling with error_code="upstream_ip_denied" holds all of Job A.
    // Job C has a blocked sibling with a different error_code, so Job C remains claimable.
    // Job B has no blocked sibling, so Job B remains claimable.
    {
        var rows = [_]SimWorkItem{
            .{ .id = 1, .job_id = job_a, .kind = "batch.chunk", .state = .blocked, .priority = 10, .chunk_id = 0, .last_error_code = "upstream_ip_denied", .idempotency_key = "a:0" },
            .{ .id = 2, .job_id = job_a, .kind = "batch.chunk", .state = .ready, .priority = 10, .chunk_id = 1, .idempotency_key = "a:1" },
            .{ .id = 3, .job_id = job_a, .kind = "batch.finalize", .state = .ready, .priority = 10, .chunk_id = 2, .idempotency_key = "a:2" },
            .{ .id = 4, .job_id = job_b, .kind = "batch.chunk", .state = .ready, .priority = 5, .chunk_id = 0, .idempotency_key = "b:0" },
            .{ .id = 5, .job_id = job_c, .kind = "batch.chunk", .state = .blocked, .priority = 8, .chunk_id = 0, .last_error_code = "other_error", .idempotency_key = "c:0" },
            .{ .id = 6, .job_id = job_c, .kind = "batch.chunk", .state = .ready, .priority = 8, .chunk_id = 1, .idempotency_key = "c:1" },
        };
        var sim: SimulatedQueuePool = .{ .items = &rows };
        const q = pg_queue.init(&sim, .{
            .claim = .{
                .kind_cap = .{ .kind = "batch.chunk", .max_running_per_job = 2 },
                .job_hold = .{
                    .kind = "batch.chunk",
                    .state = .blocked,
                    .error_code = "upstream_ip_denied",
                },
            },
        });

        var first = (try q.claim(std.testing.allocator, "worker-1", 30_000)).?;
        defer first.deinit();
        try std.testing.expectEqual(@as(i64, 6), first.id);
        try std.testing.expectEqualStrings(job_c, first.job_id);

        var second = (try q.claim(std.testing.allocator, "worker-1", 30_000)).?;
        defer second.deinit();
        try std.testing.expectEqual(@as(i64, 4), second.id);
        try std.testing.expectEqualStrings(job_b, second.job_id);

        // Only Job A has ready items left (ids 2 and 3), and both are skipped due to the hold.
        try std.testing.expect((try q.claim(std.testing.allocator, "worker-1", 30_000)) == null);

        // Once the holding sibling is no longer blocked, Job A becomes claimable again.
        rows[0].state = .completed;
        var third = (try q.claim(std.testing.allocator, "worker-1", 30_000)).?;
        defer third.deinit();
        try std.testing.expectEqual(@as(i64, 2), third.id);
        try std.testing.expectEqualStrings(job_a, third.job_id);
    }

    // Uncapped single-step claim with wildcard error_code=null and wildcard kind=null:
    {
        var rows = [_]SimWorkItem{
            .{ .id = 10, .job_id = job_a, .kind = "batch.chunk", .state = .blocked, .priority = 10, .last_error_code = "upstream_ip_denied", .idempotency_key = "a:10" },
            .{ .id = 11, .job_id = job_a, .kind = "batch.chunk", .state = .ready, .priority = 10, .idempotency_key = "a:11" },
            .{ .id = 12, .job_id = job_c, .kind = "batch.setup", .state = .blocked, .priority = 8, .last_error_code = null, .idempotency_key = "c:12" },
            .{ .id = 13, .job_id = job_c, .kind = "batch.chunk", .state = .ready, .priority = 8, .idempotency_key = "c:13" },
            .{ .id = 14, .job_id = job_b, .kind = "batch.chunk", .state = .ready, .priority = 5, .idempotency_key = "b:14" },
        };
        var sim: SimulatedQueuePool = .{ .items = &rows };
        const q = pg_queue.init(&sim, .{});

        // Both Job A (error_code set) and Job C (kind="batch.setup", error_code=null) are held
        // when kind=null and error_code=null, leaving only Job B claimable.
        var claimed = (try q.claimWithOptions(std.testing.allocator, "worker-1", 30_000, .{
            .kind = "batch.chunk",
            .job_hold = .{ .kind = null, .state = .blocked, .error_code = null },
        })).?;
        defer claimed.deinit();
        try std.testing.expectEqual(@as(i64, 14), claimed.id);
        try std.testing.expectEqualStrings(job_b, claimed.job_id);

        try std.testing.expect((try q.claimWithOptions(std.testing.allocator, "worker-1", 30_000, .{
            .kind = "batch.chunk",
            .job_hold = .{ .kind = null, .state = .blocked, .error_code = null },
        })) == null);

        // Without job_hold, highest-priority Job A item 11 is immediately claimable.
        var unheld = (try q.claimWithOptions(std.testing.allocator, "worker-1", 30_000, .{
            .kind = "batch.chunk",
            .job_hold = null,
        })).?;
        defer unheld.deinit();
        try std.testing.expectEqual(@as(i64, 11), unheld.id);
        try std.testing.expectEqualStrings(job_a, unheld.job_id);
    }

    // Two-step capped claim rechecks job_hold after locking the parent job:
    // If a sibling transitions to blocked between step 1 and step 2, step 2 returns null.
    {
        var rows = [_]SimWorkItem{
            .{ .id = 20, .job_id = job_a, .kind = "batch.chunk", .state = .running, .priority = 10, .idempotency_key = "a:20" },
            .{ .id = 21, .job_id = job_a, .kind = "batch.chunk", .state = .ready, .priority = 10, .idempotency_key = "a:21" },
        };
        var sim: SimulatedQueuePool = .{
            .items = &rows,
            .after_parent_lock = flipJobAToBlocked,
        };
        const q = pg_queue.init(&sim, .{
            .claim = .{
                .kind_cap = .{ .kind = "batch.chunk", .max_running_per_job = 2 },
                .job_hold = .{
                    .kind = "batch.chunk",
                    .state = .blocked,
                    .error_code = "upstream_ip_denied",
                },
            },
        });

        try std.testing.expect((try q.claim(std.testing.allocator, "worker-1", 30_000)) == null);
        try std.testing.expectEqual(pg_queue.WorkItemState.ready, rows[1].state);
    }

    // Non-default hold state (.dead) holds jobs with a dead sibling while allowing other jobs.
    {
        var rows = [_]SimWorkItem{
            .{ .id = 30, .job_id = job_a, .kind = "batch.chunk", .state = .dead, .priority = 10, .last_error_code = "fatal_schema", .idempotency_key = "a:30" },
            .{ .id = 31, .job_id = job_a, .kind = "batch.chunk", .state = .ready, .priority = 10, .idempotency_key = "a:31" },
            .{ .id = 32, .job_id = job_b, .kind = "batch.chunk", .state = .ready, .priority = 1, .idempotency_key = "b:32" },
        };
        var sim: SimulatedQueuePool = .{ .items = &rows };
        const q = pg_queue.init(&sim, .{});

        var claimed = (try q.claimWithOptions(std.testing.allocator, "worker-1", 30_000, .{
            .job_hold = .{ .state = .dead },
        })).?;
        defer claimed.deinit();
        try std.testing.expectEqual(@as(i64, 32), claimed.id);
        try std.testing.expectEqualStrings(job_b, claimed.job_id);
        try std.testing.expect((try q.claimWithOptions(std.testing.allocator, "worker-1", 30_000, .{
            .job_hold = .{ .state = .dead },
        })) == null);
    }
}
