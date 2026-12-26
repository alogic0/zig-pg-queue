//! Configurable durable retry backoff schedule.
const std = @import("std");

/// Default durable retry delays in milliseconds: 1 minute, 5 minutes, 15 minutes.
pub const default_delays_ms = [_]i64{ 60_000, 300_000, 900_000 };

pub const Schedule = struct {
    /// Ordered retry delays (milliseconds) indexed by 1-based failed attempt number.
    /// Attempts past the last entry clamp to the final delay.
    delays_ms: []const i64 = &default_delays_ms,
    /// Optional explicit override delay (milliseconds) applied to all retries.
    override_ms: ?i64 = null,
    /// Lower bound applied to computed and overridden delays.
    min_delay_ms: i64 = 1,

    pub const default: Schedule = .{};

    /// Returns the retry delay in milliseconds for 1-based `attempt`.
    pub fn delayFor(self: Schedule, attempt: i32) i64 {
        return self.delayWithOverride(attempt, self.override_ms);
    }

    /// Returns the retry delay in milliseconds for 1-based `attempt`, preferring `override_ms` if set.
    pub fn delayWithOverride(self: Schedule, attempt: i32, override_ms: ?i64) i64 {
        const floor = @max(self.min_delay_ms, 0);
        if (override_ms) |value| return @max(value, floor);
        if (self.delays_ms.len == 0) return floor;
        const clamped_attempt: i64 = @max(@as(i64, attempt) - 1, 0);
        const max_index: i64 = @intCast(self.delays_ms.len - 1);
        const index: usize = @intCast(@min(clamped_attempt, max_index));
        return @max(self.delays_ms[index], floor);
    }

    /// Returns the number of configured retry steps in `delays_ms`.
    pub fn maxRetries(self: Schedule) usize {
        return self.delays_ms.len;
    }

    /// Validates schedule bounds and entries.
    pub fn validate(self: Schedule) error{ InvalidMinDelay, EmptyRetrySchedule, InvalidRetryDelay }!void {
        if (self.min_delay_ms < 0) return error.InvalidMinDelay;
        if (self.override_ms) |value| {
            if (value < 0) return error.InvalidRetryDelay;
        } else if (self.delays_ms.len == 0) {
            return error.EmptyRetrySchedule;
        }
        for (self.delays_ms) |entry| {
            if (entry < 0) return error.InvalidRetryDelay;
        }
    }
};

/// Computes the retry delay for `attempt` using the default `[60_000, 300_000, 900_000]` ms schedule,
/// or `override_ms` (clamped to at least 1 ms) when provided.
pub fn delay(attempt: i32, override_ms: ?i64) i64 {
    return Schedule.default.delayWithOverride(attempt, override_ms);
}

test "default retry schedule delays at one, five, and fifteen minutes" {
    try std.testing.expectEqual(@as(i64, 60_000), delay(1, null));
    try std.testing.expectEqual(@as(i64, 300_000), delay(2, null));
    try std.testing.expectEqual(@as(i64, 900_000), delay(3, null));
    try std.testing.expectEqual(@as(i64, 900_000), delay(7, null));
    try std.testing.expectEqual(@as(i64, 30), delay(3, 30));
    try std.testing.expectEqual(@as(i64, 1), delay(1, 0));
}
