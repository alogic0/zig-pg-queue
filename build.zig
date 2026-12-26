const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    const pg_queue = b.addModule("pg_queue", .{
        .root_source_file = b.path("src/root.zig"),
        .target = target,
        .optimize = optimize,
    });

    const lib_tests = b.addTest(.{
        .name = "pg-queue-unit-tests",
        .root_module = pg_queue,
    });
    const suite_tests = b.addTest(.{
        .name = "pg-queue-tests",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/tests.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{.{ .name = "pg_queue", .module = pg_queue }},
        }),
    });

    const check = b.step("check", "Compile the pg_queue module and test suites");
    const obj = b.addObject(.{
        .name = "pg_queue",
        .root_module = pg_queue,
    });
    check.dependOn(&obj.step);
    check.dependOn(&lib_tests.step);
    check.dependOn(&suite_tests.step);
    b.default_step = check;

    const test_step = b.step("test", "Run offline pg_queue unit tests");
    test_step.dependOn(&b.addRunArtifact(lib_tests).step);
    test_step.dependOn(&b.addRunArtifact(suite_tests).step);
}
