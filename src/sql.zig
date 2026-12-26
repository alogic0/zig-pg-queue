//! Canonical SQL statements and DDL schema for the PostgreSQL durable work queue.

/// PostgreSQL schema DDL separated with `-- migrate:split` for use with `pg_migrate` or psql.
pub const schema_sql =
    \\CREATE TABLE IF NOT EXISTS queue_jobs (
    \\    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    \\    state text NOT NULL DEFAULT 'pending'
    \\        CHECK (state IN ('pending', 'running', 'completed', 'completed_with_errors')),
    \\    expected_items integer NOT NULL CHECK (expected_items > 0),
    \\    completed_items integer NOT NULL DEFAULT 0 CHECK (completed_items >= 0),
    \\    dead_items integer NOT NULL DEFAULT 0 CHECK (dead_items >= 0),
    \\    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    \\    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    \\    completed_at timestamptz
    \\);
    \\
    \\-- migrate:split
    \\
    \\CREATE TABLE IF NOT EXISTS work_items (
    \\    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    \\    kind text NOT NULL CHECK (length(kind) BETWEEN 1 AND 80),
    \\    payload_version smallint NOT NULL DEFAULT 1 CHECK (payload_version > 0),
    \\    payload jsonb NOT NULL DEFAULT '{}'::jsonb,
    \\    state text NOT NULL DEFAULT 'ready'
    \\        CHECK (state IN ('blocked', 'ready', 'running', 'retry', 'completed', 'dead')),
    \\    priority integer NOT NULL DEFAULT 0,
    \\    available_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    \\    lease_owner text,
    \\    lease_expires_at timestamptz,
    \\    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    \\    max_attempts integer NOT NULL DEFAULT 5 CHECK (max_attempts > 0),
    \\    last_error_code text,
    \\    job_id uuid NOT NULL REFERENCES queue_jobs(id) ON DELETE CASCADE,
    \\    chunk_id integer NOT NULL CHECK (chunk_id >= 0),
    \\    correlation_id uuid NOT NULL,
    \\    idempotency_key text NOT NULL UNIQUE,
    \\    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    \\    started_at timestamptz,
    \\    completed_at timestamptz,
    \\    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    \\    CONSTRAINT work_items_job_kind_chunk_unique UNIQUE (job_id, kind, chunk_id),
    \\    CONSTRAINT work_items_lease_shape CHECK (
    \\        (state = 'running' AND lease_owner IS NOT NULL AND lease_expires_at IS NOT NULL)
    \\        OR
    \\        (state <> 'running' AND lease_owner IS NULL AND lease_expires_at IS NULL)
    \\    )
    \\);
    \\
    \\-- migrate:split
    \\
    \\CREATE TABLE IF NOT EXISTS work_effects (
    \\    work_item_id bigint PRIMARY KEY REFERENCES work_items(id) ON DELETE CASCADE,
    \\    idempotency_key text NOT NULL UNIQUE,
    \\    completed_by text NOT NULL,
    \\    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
    \\);
    \\
    \\-- migrate:split
    \\
    \\CREATE TABLE IF NOT EXISTS queue_job_terminal_events (
    \\    job_id uuid PRIMARY KEY REFERENCES queue_jobs(id) ON DELETE CASCADE,
    \\    final_state text NOT NULL CHECK (final_state IN ('completed', 'completed_with_errors')),
    \\    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
    \\);
    \\
    \\-- migrate:split
    \\
    \\CREATE INDEX IF NOT EXISTS work_items_claimable_idx
    \\    ON work_items (priority DESC, available_at, id)
    \\    WHERE state IN ('ready', 'retry');
    \\
    \\-- migrate:split
    \\
    \\CREATE INDEX IF NOT EXISTS work_items_expired_lease_idx
    \\    ON work_items (lease_expires_at, id)
    \\    WHERE state = 'running';
    \\
    \\-- migrate:split
    \\
    \\CREATE INDEX IF NOT EXISTS work_items_job_state_idx
    \\    ON work_items (job_id, state);
;

pub const claim_uncapped =
    \\WITH candidate AS (
    \\    SELECT id
    \\    FROM work_items
    \\    WHERE state IN ('ready', 'retry')
    \\      AND available_at <= clock_timestamp()
    \\      AND attempts < max_attempts
    \\    ORDER BY priority DESC, available_at, id
    \\    FOR UPDATE SKIP LOCKED
    \\    LIMIT 1
    \\)
    \\UPDATE work_items AS item
    \\SET state = 'running',
    \\    lease_owner = $1,
    \\    lease_expires_at = clock_timestamp() + ($2::bigint * interval '1 millisecond'),
    \\    attempts = item.attempts + 1,
    \\    started_at = COALESCE(item.started_at, clock_timestamp()),
    \\    updated_at = clock_timestamp()
    \\FROM candidate
    \\WHERE item.id = candidate.id
    \\RETURNING item.id,
    \\          item.job_id::text,
    \\          item.kind,
    \\          item.payload::text,
    \\          item.chunk_id,
    \\          item.correlation_id::text,
    \\          item.idempotency_key,
    \\          item.attempts,
    \\          item.max_attempts
;

pub const claim_by_kind =
    \\WITH candidate AS (
    \\    SELECT id
    \\    FROM work_items
    \\    WHERE state IN ('ready', 'retry')
    \\      AND available_at <= clock_timestamp()
    \\      AND attempts < max_attempts
    \\      AND kind = $3
    \\    ORDER BY priority DESC, available_at, id
    \\    FOR UPDATE SKIP LOCKED
    \\    LIMIT 1
    \\)
    \\UPDATE work_items AS item
    \\SET state = 'running',
    \\    lease_owner = $1,
    \\    lease_expires_at = clock_timestamp() + ($2::bigint * interval '1 millisecond'),
    \\    attempts = item.attempts + 1,
    \\    started_at = COALESCE(item.started_at, clock_timestamp()),
    \\    updated_at = clock_timestamp()
    \\FROM candidate
    \\WHERE item.id = candidate.id
    \\RETURNING item.id,
    \\          item.job_id::text,
    \\          item.kind,
    \\          item.payload::text,
    \\          item.chunk_id,
    \\          item.correlation_id::text,
    \\          item.idempotency_key,
    \\          item.attempts,
    \\          item.max_attempts
;

pub const claim_uncapped_with_hold =
    \\WITH candidate AS (
    \\    SELECT w.id
    \\    FROM work_items AS w
    \\    WHERE w.state IN ('ready', 'retry')
    \\      AND w.available_at <= clock_timestamp()
    \\      AND w.attempts < w.max_attempts
    \\      AND NOT EXISTS (
    \\          SELECT 1
    \\          FROM work_items AS hold
    \\          WHERE hold.job_id = w.job_id
    \\            AND hold.state = $3::text
    \\            AND ($4::text IS NULL OR hold.kind = $4::text)
    \\            AND ($5::text IS NULL OR hold.last_error_code = $5::text)
    \\      )
    \\    ORDER BY w.priority DESC, w.available_at, w.id
    \\    FOR UPDATE SKIP LOCKED
    \\    LIMIT 1
    \\)
    \\UPDATE work_items AS item
    \\SET state = 'running',
    \\    lease_owner = $1,
    \\    lease_expires_at = clock_timestamp() + ($2::bigint * interval '1 millisecond'),
    \\    attempts = item.attempts + 1,
    \\    started_at = COALESCE(item.started_at, clock_timestamp()),
    \\    updated_at = clock_timestamp()
    \\FROM candidate
    \\WHERE item.id = candidate.id
    \\RETURNING item.id,
    \\          item.job_id::text,
    \\          item.kind,
    \\          item.payload::text,
    \\          item.chunk_id,
    \\          item.correlation_id::text,
    \\          item.idempotency_key,
    \\          item.attempts,
    \\          item.max_attempts
;

pub const claim_by_kind_with_hold =
    \\WITH candidate AS (
    \\    SELECT w.id
    \\    FROM work_items AS w
    \\    WHERE w.state IN ('ready', 'retry')
    \\      AND w.available_at <= clock_timestamp()
    \\      AND w.attempts < w.max_attempts
    \\      AND w.kind = $3
    \\      AND NOT EXISTS (
    \\          SELECT 1
    \\          FROM work_items AS hold
    \\          WHERE hold.job_id = w.job_id
    \\            AND hold.state = $4::text
    \\            AND ($5::text IS NULL OR hold.kind = $5::text)
    \\            AND ($6::text IS NULL OR hold.last_error_code = $6::text)
    \\      )
    \\    ORDER BY w.priority DESC, w.available_at, w.id
    \\    FOR UPDATE SKIP LOCKED
    \\    LIMIT 1
    \\)
    \\UPDATE work_items AS item
    \\SET state = 'running',
    \\    lease_owner = $1,
    \\    lease_expires_at = clock_timestamp() + ($2::bigint * interval '1 millisecond'),
    \\    attempts = item.attempts + 1,
    \\    started_at = COALESCE(item.started_at, clock_timestamp()),
    \\    updated_at = clock_timestamp()
    \\FROM candidate
    \\WHERE item.id = candidate.id
    \\RETURNING item.id,
    \\          item.job_id::text,
    \\          item.kind,
    \\          item.payload::text,
    \\          item.chunk_id,
    \\          item.correlation_id::text,
    \\          item.idempotency_key,
    \\          item.attempts,
    \\          item.max_attempts
;

pub const claim_capped_lock_parent =
    \\SELECT j.id::text
    \\FROM work_items w
    \\JOIN queue_jobs j ON j.id = w.job_id
    \\CROSS JOIN LATERAL (
    \\    SELECT count(*) AS running
    \\    FROM work_items r
    \\    WHERE r.job_id = w.job_id
    \\      AND r.kind = $1
    \\      AND r.state = 'running'
    \\) active
    \\WHERE w.state IN ('ready', 'retry')
    \\  AND w.available_at <= clock_timestamp()
    \\  AND w.attempts < w.max_attempts
    \\  AND (w.kind <> $1 OR active.running < $2::bigint)
    \\ORDER BY w.priority DESC, active.running, w.available_at, w.id
    \\LIMIT 1
    \\FOR NO KEY UPDATE OF j SKIP LOCKED
;

pub const claim_capped_lock_parent_by_kind =
    \\SELECT j.id::text
    \\FROM work_items w
    \\JOIN queue_jobs j ON j.id = w.job_id
    \\CROSS JOIN LATERAL (
    \\    SELECT count(*) AS running
    \\    FROM work_items r
    \\    WHERE r.job_id = w.job_id
    \\      AND r.kind = $1
    \\      AND r.state = 'running'
    \\) active
    \\WHERE w.state IN ('ready', 'retry')
    \\  AND w.available_at <= clock_timestamp()
    \\  AND w.attempts < w.max_attempts
    \\  AND w.kind = $3
    \\  AND (w.kind <> $1 OR active.running < $2::bigint)
    \\ORDER BY w.priority DESC, active.running, w.available_at, w.id
    \\LIMIT 1
    \\FOR NO KEY UPDATE OF j SKIP LOCKED
;

pub const claim_capped_lock_parent_with_hold =
    \\SELECT j.id::text
    \\FROM work_items w
    \\JOIN queue_jobs j ON j.id = w.job_id
    \\CROSS JOIN LATERAL (
    \\    SELECT count(*) AS running
    \\    FROM work_items r
    \\    WHERE r.job_id = w.job_id
    \\      AND r.kind = $1
    \\      AND r.state = 'running'
    \\) active
    \\WHERE w.state IN ('ready', 'retry')
    \\  AND w.available_at <= clock_timestamp()
    \\  AND w.attempts < w.max_attempts
    \\  AND NOT EXISTS (
    \\      SELECT 1
    \\      FROM work_items AS hold
    \\      WHERE hold.job_id = w.job_id
    \\        AND hold.state = $3::text
    \\        AND ($4::text IS NULL OR hold.kind = $4::text)
    \\        AND ($5::text IS NULL OR hold.last_error_code = $5::text)
    \\  )
    \\  AND (w.kind <> $1 OR active.running < $2::bigint)
    \\ORDER BY w.priority DESC, active.running, w.available_at, w.id
    \\LIMIT 1
    \\FOR NO KEY UPDATE OF j SKIP LOCKED
;

pub const claim_capped_lock_parent_by_kind_with_hold =
    \\SELECT j.id::text
    \\FROM work_items w
    \\JOIN queue_jobs j ON j.id = w.job_id
    \\CROSS JOIN LATERAL (
    \\    SELECT count(*) AS running
    \\    FROM work_items r
    \\    WHERE r.job_id = w.job_id
    \\      AND r.kind = $1
    \\      AND r.state = 'running'
    \\) active
    \\WHERE w.state IN ('ready', 'retry')
    \\  AND w.available_at <= clock_timestamp()
    \\  AND w.attempts < w.max_attempts
    \\  AND w.kind = $3
    \\  AND NOT EXISTS (
    \\      SELECT 1
    \\      FROM work_items AS hold
    \\      WHERE hold.job_id = w.job_id
    \\        AND hold.state = $4::text
    \\        AND ($5::text IS NULL OR hold.kind = $5::text)
    \\        AND ($6::text IS NULL OR hold.last_error_code = $6::text)
    \\  )
    \\  AND (w.kind <> $1 OR active.running < $2::bigint)
    \\ORDER BY w.priority DESC, active.running, w.available_at, w.id
    \\LIMIT 1
    \\FOR NO KEY UPDATE OF j SKIP LOCKED
;

pub const claim_capped_update =
    \\WITH candidate AS (
    \\    SELECT id
    \\    FROM work_items
    \\    WHERE job_id = $3::uuid
    \\      AND state IN ('ready', 'retry')
    \\      AND available_at <= clock_timestamp()
    \\      AND attempts < max_attempts
    \\      AND (
    \\          kind <> $4
    \\          OR (
    \\              SELECT count(*)
    \\              FROM work_items
    \\              WHERE job_id = $3::uuid
    \\                AND kind = $4
    \\                AND state = 'running'
    \\          ) < $5::bigint
    \\      )
    \\    ORDER BY priority DESC, available_at, id
    \\    FOR UPDATE SKIP LOCKED
    \\    LIMIT 1
    \\)
    \\UPDATE work_items AS item
    \\SET state = 'running',
    \\    lease_owner = $1,
    \\    lease_expires_at = clock_timestamp() + ($2::bigint * interval '1 millisecond'),
    \\    attempts = item.attempts + 1,
    \\    started_at = COALESCE(item.started_at, clock_timestamp()),
    \\    updated_at = clock_timestamp()
    \\FROM candidate
    \\WHERE item.id = candidate.id
    \\RETURNING item.id,
    \\          item.job_id::text,
    \\          item.kind,
    \\          item.payload::text,
    \\          item.chunk_id,
    \\          item.correlation_id::text,
    \\          item.idempotency_key,
    \\          item.attempts,
    \\          item.max_attempts
;

pub const claim_capped_update_by_kind =
    \\WITH candidate AS (
    \\    SELECT id
    \\    FROM work_items
    \\    WHERE job_id = $3::uuid
    \\      AND state IN ('ready', 'retry')
    \\      AND available_at <= clock_timestamp()
    \\      AND attempts < max_attempts
    \\      AND kind = $6
    \\      AND (
    \\          kind <> $4
    \\          OR (
    \\              SELECT count(*)
    \\              FROM work_items
    \\              WHERE job_id = $3::uuid
    \\                AND kind = $4
    \\                AND state = 'running'
    \\          ) < $5::bigint
    \\      )
    \\    ORDER BY priority DESC, available_at, id
    \\    FOR UPDATE SKIP LOCKED
    \\    LIMIT 1
    \\)
    \\UPDATE work_items AS item
    \\SET state = 'running',
    \\    lease_owner = $1,
    \\    lease_expires_at = clock_timestamp() + ($2::bigint * interval '1 millisecond'),
    \\    attempts = item.attempts + 1,
    \\    started_at = COALESCE(item.started_at, clock_timestamp()),
    \\    updated_at = clock_timestamp()
    \\FROM candidate
    \\WHERE item.id = candidate.id
    \\RETURNING item.id,
    \\          item.job_id::text,
    \\          item.kind,
    \\          item.payload::text,
    \\          item.chunk_id,
    \\          item.correlation_id::text,
    \\          item.idempotency_key,
    \\          item.attempts,
    \\          item.max_attempts
;

pub const claim_capped_update_with_hold =
    \\WITH candidate AS (
    \\    SELECT id
    \\    FROM work_items
    \\    WHERE job_id = $3::uuid
    \\      AND state IN ('ready', 'retry')
    \\      AND available_at <= clock_timestamp()
    \\      AND attempts < max_attempts
    \\      AND NOT EXISTS (
    \\          SELECT 1
    \\          FROM work_items AS hold
    \\          WHERE hold.job_id = $3::uuid
    \\            AND hold.state = $6::text
    \\            AND ($7::text IS NULL OR hold.kind = $7::text)
    \\            AND ($8::text IS NULL OR hold.last_error_code = $8::text)
    \\      )
    \\      AND (
    \\          kind <> $4
    \\          OR (
    \\              SELECT count(*)
    \\              FROM work_items
    \\              WHERE job_id = $3::uuid
    \\                AND kind = $4
    \\                AND state = 'running'
    \\          ) < $5::bigint
    \\      )
    \\    ORDER BY priority DESC, available_at, id
    \\    FOR UPDATE SKIP LOCKED
    \\    LIMIT 1
    \\)
    \\UPDATE work_items AS item
    \\SET state = 'running',
    \\    lease_owner = $1,
    \\    lease_expires_at = clock_timestamp() + ($2::bigint * interval '1 millisecond'),
    \\    attempts = item.attempts + 1,
    \\    started_at = COALESCE(item.started_at, clock_timestamp()),
    \\    updated_at = clock_timestamp()
    \\FROM candidate
    \\WHERE item.id = candidate.id
    \\RETURNING item.id,
    \\          item.job_id::text,
    \\          item.kind,
    \\          item.payload::text,
    \\          item.chunk_id,
    \\          item.correlation_id::text,
    \\          item.idempotency_key,
    \\          item.attempts,
    \\          item.max_attempts
;

pub const claim_capped_update_by_kind_with_hold =
    \\WITH candidate AS (
    \\    SELECT id
    \\    FROM work_items
    \\    WHERE job_id = $3::uuid
    \\      AND state IN ('ready', 'retry')
    \\      AND available_at <= clock_timestamp()
    \\      AND attempts < max_attempts
    \\      AND kind = $6
    \\      AND NOT EXISTS (
    \\          SELECT 1
    \\          FROM work_items AS hold
    \\          WHERE hold.job_id = $3::uuid
    \\            AND hold.state = $7::text
    \\            AND ($8::text IS NULL OR hold.kind = $8::text)
    \\            AND ($9::text IS NULL OR hold.last_error_code = $9::text)
    \\      )
    \\      AND (
    \\          kind <> $4
    \\          OR (
    \\              SELECT count(*)
    \\              FROM work_items
    \\              WHERE job_id = $3::uuid
    \\                AND kind = $4
    \\                AND state = 'running'
    \\          ) < $5::bigint
    \\      )
    \\    ORDER BY priority DESC, available_at, id
    \\    FOR UPDATE SKIP LOCKED
    \\    LIMIT 1
    \\)
    \\UPDATE work_items AS item
    \\SET state = 'running',
    \\    lease_owner = $1,
    \\    lease_expires_at = clock_timestamp() + ($2::bigint * interval '1 millisecond'),
    \\    attempts = item.attempts + 1,
    \\    started_at = COALESCE(item.started_at, clock_timestamp()),
    \\    updated_at = clock_timestamp()
    \\FROM candidate
    \\WHERE item.id = candidate.id
    \\RETURNING item.id,
    \\          item.job_id::text,
    \\          item.kind,
    \\          item.payload::text,
    \\          item.chunk_id,
    \\          item.correlation_id::text,
    \\          item.idempotency_key,
    \\          item.attempts,
    \\          item.max_attempts
;

pub const renew_lease =
    \\UPDATE work_items
    \\SET lease_expires_at = clock_timestamp() + ($3::bigint * interval '1 millisecond'),
    \\    updated_at = clock_timestamp()
    \\WHERE id = $1
    \\  AND state = 'running'
    \\  AND lease_owner = $2
    \\  AND lease_expires_at > clock_timestamp()
;

pub const update_complete =
    \\UPDATE work_items
    \\SET state = 'completed',
    \\    lease_owner = NULL,
    \\    lease_expires_at = NULL,
    \\    completed_at = clock_timestamp(),
    \\    last_error_code = NULL,
    \\    updated_at = clock_timestamp()
    \\WHERE id = $1
    \\  AND state = 'running'
    \\  AND lease_owner = $2
    \\  AND lease_expires_at > clock_timestamp()
;

pub const insert_effect =
    \\INSERT INTO work_effects (work_item_id, idempotency_key, completed_by)
    \\VALUES ($1, $2, $3)
    \\ON CONFLICT (work_item_id) DO NOTHING
;

pub const update_failure =
    \\UPDATE work_items
    \\SET state = CASE
    \\        WHEN $4 OR attempts >= max_attempts THEN 'dead'
    \\        ELSE 'retry'
    \\    END,
    \\    available_at = CASE
    \\        WHEN $4 OR attempts >= max_attempts THEN available_at
    \\        ELSE clock_timestamp() + ($5::bigint * interval '1 millisecond')
    \\    END,
    \\    lease_owner = NULL,
    \\    lease_expires_at = NULL,
    \\    completed_at = CASE
    \\        WHEN $4 OR attempts >= max_attempts THEN clock_timestamp()
    \\        ELSE NULL
    \\    END,
    \\    last_error_code = $3,
    \\    updated_at = clock_timestamp()
    \\WHERE id = $1
    \\  AND state = 'running'
    \\  AND lease_owner = $2
    \\  AND lease_expires_at > clock_timestamp()
    \\RETURNING state
;

pub const lock_parent_job_for_item =
    \\SELECT job.id::text
    \\FROM queue_jobs AS job
    \\JOIN work_items AS item ON item.job_id = job.id
    \\WHERE item.id = $1
    \\FOR UPDATE OF job
;

pub const refresh_job_state =
    \\WITH target AS (
    \\    SELECT job_id FROM work_items WHERE id = $1
    \\),
    \\counts AS (
    \\    SELECT item.job_id,
    \\           count(*) FILTER (WHERE item.state = 'completed')::integer AS completed,
    \\           count(*) FILTER (WHERE item.state = 'dead')::integer AS dead,
    \\           count(*) FILTER (
    \\               WHERE item.state IN ('blocked', 'ready', 'retry', 'running')
    \\           )::integer AS unfinished
    \\    FROM work_items AS item
    \\    JOIN target ON target.job_id = item.job_id
    \\    GROUP BY item.job_id
    \\)
    \\UPDATE queue_jobs AS job
    \\SET completed_items = counts.completed,
    \\    dead_items = counts.dead,
    \\    state = CASE
    \\        WHEN counts.unfinished = 0 AND counts.dead = 0 THEN 'completed'
    \\        WHEN counts.unfinished = 0 THEN 'completed_with_errors'
    \\        ELSE 'running'
    \\    END,
    \\    completed_at = CASE
    \\        WHEN counts.unfinished = 0 THEN COALESCE(job.completed_at, clock_timestamp())
    \\        ELSE NULL
    \\    END,
    \\    updated_at = clock_timestamp()
    \\FROM counts
    \\WHERE job.id = counts.job_id
;

pub const insert_job_terminal_event =
    \\INSERT INTO queue_job_terminal_events (job_id, final_state)
    \\SELECT job.id, job.state
    \\FROM queue_jobs AS job
    \\JOIN work_items AS item ON item.job_id = job.id
    \\WHERE item.id = $1
    \\  AND job.state IN ('completed', 'completed_with_errors')
    \\ON CONFLICT (job_id) DO NOTHING
;

pub const reclaim_expired_leases =
    \\UPDATE work_items
    \\SET state = CASE
    \\        WHEN attempts >= max_attempts THEN 'dead'
    \\        ELSE 'ready'
    \\    END,
    \\    available_at = clock_timestamp(),
    \\    lease_owner = NULL,
    \\    lease_expires_at = NULL,
    \\    completed_at = CASE
    \\        WHEN attempts >= max_attempts THEN clock_timestamp()
    \\        ELSE NULL
    \\    END,
    \\    last_error_code = CASE
    \\        WHEN attempts >= max_attempts THEN 'lease_expired_exhausted'
    \\        ELSE 'lease_expired'
    \\    END,
    \\    updated_at = clock_timestamp()
    \\WHERE state = 'running'
    \\  AND lease_expires_at <= clock_timestamp()
;

pub const refresh_all_job_states =
    \\WITH counts AS (
    \\    SELECT item.job_id,
    \\           count(*) FILTER (WHERE item.state = 'completed')::integer AS completed,
    \\           count(*) FILTER (WHERE item.state = 'dead')::integer AS dead,
    \\           count(*) FILTER (
    \\               WHERE item.state IN ('blocked', 'ready', 'retry', 'running')
    \\           )::integer AS unfinished
    \\    FROM work_items AS item
    \\    GROUP BY item.job_id
    \\)
    \\UPDATE queue_jobs AS job
    \\SET completed_items = counts.completed,
    \\    dead_items = counts.dead,
    \\    state = CASE
    \\        WHEN counts.unfinished = 0 AND counts.dead = 0 THEN 'completed'
    \\        WHEN counts.unfinished = 0 THEN 'completed_with_errors'
    \\        ELSE 'running'
    \\    END,
    \\    completed_at = CASE
    \\        WHEN counts.unfinished = 0 THEN COALESCE(job.completed_at, clock_timestamp())
    \\        ELSE NULL
    \\    END,
    \\    updated_at = clock_timestamp()
    \\FROM counts
    \\WHERE job.id = counts.job_id
;

pub const insert_all_terminal_events =
    \\INSERT INTO queue_job_terminal_events (job_id, final_state)
    \\SELECT id, state
    \\FROM queue_jobs
    \\WHERE state IN ('completed', 'completed_with_errors')
    \\ON CONFLICT (job_id) DO NOTHING
;

pub const enqueue_with_new_job =
    \\WITH new_job AS (
    \\    INSERT INTO queue_jobs (expected_items)
    \\    VALUES (1)
    \\    RETURNING id
    \\),
    \\inserted AS (
    \\    INSERT INTO work_items (
    \\        kind, payload_version, payload, state, priority,
    \\        available_at, max_attempts, job_id, chunk_id,
    \\        correlation_id, idempotency_key
    \\    )
    \\    SELECT $1::text,
    \\           $2::smallint,
    \\           $3::jsonb,
    \\           $4::text,
    \\           $5::integer,
    \\           clock_timestamp() + ($6::bigint * interval '1 millisecond'),
    \\           $7::integer,
    \\           new_job.id,
    \\           $8::integer,
    \\           COALESCE($9::uuid, new_job.id),
    \\           COALESCE($10::text, new_job.id::text || ':' || $1::text || ':' || ($8::integer)::text)
    \\    FROM new_job
    \\    RETURNING id, job_id::text
    \\)
    \\SELECT id, job_id FROM inserted
;

pub const enqueue_for_job =
    \\INSERT INTO work_items (
    \\    kind, payload_version, payload, state, priority,
    \\    available_at, max_attempts, job_id, chunk_id,
    \\    correlation_id, idempotency_key
    \\)
    \\VALUES (
    \\    $1::text,
    \\    $2::smallint,
    \\    $3::jsonb,
    \\    $4::text,
    \\    $5::integer,
    \\    clock_timestamp() + ($6::bigint * interval '1 millisecond'),
    \\    $7::integer,
    \\    $8::uuid,
    \\    $9::integer,
    \\    COALESCE($10::uuid, $8::uuid),
    \\    COALESCE($11::text, ($8::uuid)::text || ':' || $1::text || ':' || ($9::integer)::text)
    \\)
    \\RETURNING id, job_id::text
;

pub const insert_job =
    \\INSERT INTO queue_jobs (expected_items)
    \\VALUES ($1::integer)
    \\RETURNING id::text
;

pub const has_unfinished =
    \\SELECT EXISTS (
    \\    SELECT 1
    \\    FROM work_items
    \\    WHERE state IN ('blocked', 'ready', 'retry', 'running')
    \\)
;

pub const stats =
    \\SELECT
    \\    count(*) FILTER (WHERE item.state = 'ready')::bigint,
    \\    count(*) FILTER (WHERE item.state = 'retry')::bigint,
    \\    count(*) FILTER (WHERE item.state = 'running')::bigint,
    \\    count(*) FILTER (WHERE item.state = 'blocked')::bigint,
    \\    count(*) FILTER (WHERE item.state = 'completed')::bigint,
    \\    count(*) FILTER (WHERE item.state = 'dead')::bigint,
    \\    count(effect.work_item_id)::bigint,
    \\    count(DISTINCT effect.completed_by)::bigint,
    \\    COALESCE(max(item.attempts), 0)::integer,
    \\    (SELECT count(*)::bigint FROM queue_job_terminal_events)
    \\FROM work_items AS item
    \\LEFT JOIN work_effects AS effect ON effect.work_item_id = item.id
;

pub const reset =
    \\TRUNCATE work_effects,
    \\         queue_job_terminal_events,
    \\         work_items,
    \\         queue_jobs
    \\RESTART IDENTITY CASCADE
;
