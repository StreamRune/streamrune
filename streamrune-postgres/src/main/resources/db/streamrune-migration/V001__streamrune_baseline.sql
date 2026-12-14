-- StreamRune event-store schema.
--
-- Applied by PostgresEventStoreFactory.initializeSchema() from classpath:db/streamrune-migration and
-- recorded in its own Flyway history table, flyway_schema_history_streamrune, so it never shares a
-- version namespace with the application's own migrations. Every object is created UNQUALIFIED: it
-- lands in the connection's current schema, which is what lets a store run in a non-default schema
-- (currentSchema / search_path).
--
-- Once released this file is frozen; later schema changes ship as new versioned migrations.


-- ===========================================================================================
-- event_stream — the append-only event log, the single source of truth.
-- ===========================================================================================
CREATE TABLE event_stream (
    -- Gapless, commit-ordered position in the global stream. No DEFAULT on purpose: the append
    -- takes the global write lane (streamrune_take_offsets, below) and numbers its events after
    -- the highest stored offset inside its own transaction, so a rolled-back append never leaves
    -- a hole.
    global_offset  BIGINT       PRIMARY KEY,
    -- The stream key: the aggregate type the decider was registered under and the id the command's
    -- extractor returned, verbatim. No column stores the composed stream id; Java, JSON and logs
    -- show the pair as "<aggregate_type>:<aggregate_id>".
    aggregate_type VARCHAR(32)  NOT NULL,
    aggregate_id   VARCHAR(255) NOT NULL,
    version        BIGINT       NOT NULL,   -- per-stream version (optimistic concurrency)
    event_type     VARCHAR(255) NOT NULL,
    payload        JSONB        NOT NULL,   -- @Encrypted fields are ciphertext here
    metadata       JSONB        NOT NULL,
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    schema_version INT          NOT NULL DEFAULT 1,   -- event schema version read by upcasting
    -- One event per (stream, version): a concurrent append at the same version fails here. Its
    -- leading column also serves every per-type scan as an index prefix.
    CONSTRAINT event_stream_stream_version_key UNIQUE (aggregate_type, aggregate_id, version),
    CONSTRAINT event_stream_aggregate_type_syntax CHECK (aggregate_type ~ '^[a-z][a-z0-9_]{0,31}$')
);


-- ===========================================================================================
-- global_offset_lock — the global write lane: one row that every append locks, never updates.
-- ===========================================================================================
-- An append locks the row with SELECT ... FOR UPDATE (streamrune_take_offsets, at the end of this
-- file) and holds the lock until it commits, so appends take their offsets one after the other in
-- commit order. A row lock writes the locker into the row in place: the row gains no version, and
-- a long-running snapshot elsewhere in the database does not slow the next append. The row is
-- frozen once after this migration (PostgresEventStoreFactory.initializeSchema), because the
-- appends queued on it keep its page pinned and an anti-wraparound vacuum could only freeze it
-- when the lane is idle.
CREATE TABLE global_offset_lock (
    id smallint PRIMARY KEY DEFAULT 1 CHECK (id = 1)   -- exactly one row; locked, never updated
);

-- The row must exist before the first append.
INSERT INTO global_offset_lock (id) VALUES (1);


-- ===========================================================================================
-- snapshot_store — the latest aggregate snapshot per stream.
-- A purged stream keeps its row without a state (state_type and state_payload NULL): the row
-- carries purge_generation, which a snapshot save compares with the generation its load saw.
-- ===========================================================================================
CREATE TABLE snapshot_store (
    aggregate_type   VARCHAR(32)  NOT NULL,
    aggregate_id     VARCHAR(255) NOT NULL,
    version          BIGINT       NOT NULL,   -- stream version the snapshot was taken at
    state_type       VARCHAR(255),            -- NULL once the snapshot is purged
    state_payload    JSONB,                   -- NULL once the snapshot is purged
    created_at       TIMESTAMPTZ  DEFAULT NOW(),
    -- Snapshot schema version: a snapshot whose version differs from the configured one is
    -- migrated on load or discarded and rebuilt from events.
    snapshot_version INT          NOT NULL DEFAULT 1,
    -- How many times PostgresSnapshotStorePurger has purged this stream's snapshot. A snapshot
    -- save writes only while the row still has the generation the command's load saw, so a
    -- state loaded before a purge is never stored after it.
    purge_generation BIGINT       NOT NULL DEFAULT 0,
    CONSTRAINT snapshot_store_pkey PRIMARY KEY (aggregate_type, aggregate_id),
    CONSTRAINT snapshot_store_aggregate_type_syntax CHECK (aggregate_type ~ '^[a-z][a-z0-9_]{0,31}$'),
    CONSTRAINT snapshot_store_state_present CHECK ((state_type IS NULL) = (state_payload IS NULL))
);


-- ===========================================================================================
-- subscription_checkpoint — each projection's / subscription's checkpoint in the global stream.
-- ===========================================================================================
CREATE TABLE subscription_checkpoint (
    projection_name VARCHAR(255) PRIMARY KEY,
    last_offset     BIGINT       NOT NULL,
    updated_at      TIMESTAMPTZ  DEFAULT NOW(),
    -- Fencing token of the lease holder that last committed. A checkpoint commit carrying a lower
    -- epoch is rejected; 0 = unfenced (single-node, no leadership).
    epoch           BIGINT       NOT NULL DEFAULT 0
);


-- ===========================================================================================
-- subscription_leases — DB-clocked, epoch-fenced leadership leases (one leader per consumer).
-- ===========================================================================================
CREATE TABLE subscription_leases (
    consumer_name TEXT PRIMARY KEY,
    holder_id     TEXT        NOT NULL,   -- unique per replica process (UUID at startup)
    epoch         BIGINT      NOT NULL,   -- monotonic fencing token, +1 on every takeover
    lease_until   TIMESTAMPTZ NOT NULL    -- expiry, on the database clock
);


-- ===========================================================================================
-- projection_dead_letters — event batches a projection could not apply after its retries.
-- ===========================================================================================
CREATE TABLE projection_dead_letters (
    projection_name VARCHAR(255) NOT NULL,
    from_offset     BIGINT NOT NULL,
    to_offset       BIGINT NOT NULL,
    batch_size      INT NOT NULL,
    error_type      TEXT         NOT NULL,
    error_message   TEXT,
    attempts        INT NOT NULL,
    failed_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (projection_name, from_offset)
);


-- ===========================================================================================
-- command_inbox — idempotency record per IdempotencyKey: a repeated key returns the recorded
-- result instead of re-running the command.
-- ===========================================================================================
CREATE TABLE command_inbox (
    idempotency_key VARCHAR(512) PRIMARY KEY,
    command_type    VARCHAR(255) NOT NULL,
    -- The stream the key is bound to.
    aggregate_type  VARCHAR(32)  NOT NULL,
    aggregate_id    VARCHAR(255) NOT NULL,
    final_version   BIGINT       NOT NULL,
    -- How many events the command appended: the versions (final_version - event_count,
    -- final_version] of its stream. Their global offsets are read from event_stream.
    event_count     INT          NOT NULL CHECK (event_count >= 0),
    processed_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    CONSTRAINT command_inbox_aggregate_type_syntax CHECK (aggregate_type ~ '^[a-z][a-z0-9_]{0,31}$')
);

-- Serves the retention sweep (prune by age).
CREATE INDEX idx_command_inbox_processed_at ON command_inbox (processed_at);


-- ===========================================================================================
-- dead_letter_queue — commands that failed after their retries, kept for the DLQ retry runner.
-- ===========================================================================================
CREATE TABLE dead_letter_queue (
    command_id       VARCHAR(255) PRIMARY KEY,   -- CommandId values are strings, not UUIDs
    command_type     VARCHAR(255) NOT NULL,
    payload          JSONB       NOT NULL,
    -- The stream the command targeted; both NULL when it had none.
    aggregate_type   VARCHAR(32),
    aggregate_id     VARCHAR(255),
    error_type       TEXT        NOT NULL,
    error_message    TEXT,
    attempts         INT         NOT NULL,   -- attempts before the command was dead-lettered
    first_attempt_at TIMESTAMPTZ NOT NULL,
    published_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    dlq_attempts     INT         NOT NULL DEFAULT 0,  -- replay attempts made by the retry runner
    last_attempt_at  TIMESTAMPTZ,
    -- Request context of the original command, rebound on replay (NULL = none was bound): events
    -- keep their correlation and authorization re-evaluates as the original user.
    correlation_id   TEXT,
    user_id          TEXT,
    trace_id         TEXT,
    -- The original IdempotencyKey, so a replay and the client's own redelivery dedup on the same
    -- inbox row. NULL for commands that ran unkeyed (replayed under a synthetic key).
    idempotency_key  VARCHAR(512),
    CONSTRAINT dead_letter_queue_stream_both_or_neither CHECK ((aggregate_type IS NULL) = (aggregate_id IS NULL)),
    CONSTRAINT dead_letter_queue_aggregate_type_syntax CHECK (aggregate_type ~ '^[a-z][a-z0-9_]{0,31}$')
);

CREATE INDEX idx_dlq_published_at ON dead_letter_queue (published_at DESC);
-- One entry per command name under a key. A command is its stored name and its stream, what the
-- command inbox matches a key's row against. During a rename two replicas can store one command
-- under its two names; both entries replay under the key and the inbox deduplicates them.
-- PostgresDeadLetterQueue inserts with ON CONFLICT DO NOTHING on this
-- index, so two replicas that dead-letter the same keyed command at once store one row; it also
-- serves the command bus's lookup of the entries stored under a key.
CREATE UNIQUE INDEX idx_dlq_idempotency_key
    ON dead_letter_queue (idempotency_key, command_type, aggregate_type, aggregate_id)
    NULLS NOT DISTINCT
    WHERE idempotency_key IS NOT NULL;


-- ===========================================================================================
-- audit_log — append-only record of command executions and audited queries.
-- ===========================================================================================
CREATE TABLE audit_log (
    id             BIGSERIAL   PRIMARY KEY,
    command_id     TEXT,         -- NULL for query-origin entries; not unique (a retry adds a row)
    command_type   TEXT        NOT NULL,
    aggregate_id   TEXT,         -- NULL for query-origin entries
    -- NULL for query-origin entries and for subject entries, whose aggregate_id is a subject hash.
    aggregate_type VARCHAR(32),
    user_id        TEXT,
    occurred_at    TIMESTAMPTZ NOT NULL,
    outcome        TEXT        NOT NULL,
    error_message  TEXT,
    event_count    INT         NOT NULL DEFAULT 0,
    correlation_id TEXT,         -- ties the entry back to the originating request flow
    CONSTRAINT audit_log_aggregate_type_syntax CHECK (aggregate_type ~ '^[a-z][a-z0-9_]{0,31}$')
);

CREATE INDEX idx_audit_command_id     ON audit_log (command_id);
CREATE INDEX idx_audit_aggregate      ON audit_log (aggregate_type, aggregate_id) WHERE aggregate_id IS NOT NULL;
CREATE INDEX idx_audit_user_id        ON audit_log (user_id) WHERE user_id IS NOT NULL;
-- (occurred_at, id) is the order of the paged audit reads: the id breaks ties between equal timestamps.
CREATE INDEX idx_audit_occurred_at    ON audit_log (occurred_at, id);
CREATE INDEX idx_audit_correlation_id ON audit_log (correlation_id) WHERE correlation_id IS NOT NULL;


-- ===========================================================================================
-- event_audit_log — opt-in, append-only record of every persisted event with its causation
-- metadata (streamrune.event-audit.enabled).
-- ===========================================================================================
CREATE TABLE event_audit_log (
    id              BIGSERIAL    PRIMARY KEY,
    event_id        TEXT         NOT NULL UNIQUE,
    event_type      TEXT         NOT NULL,
    aggregate_type  VARCHAR(32)  NOT NULL,
    aggregate_id    VARCHAR(255) NOT NULL,
    version         BIGINT       NOT NULL,
    command_id      TEXT         NOT NULL,
    correlation_id  TEXT         NOT NULL,
    causation_id    TEXT,
    user_id         TEXT,
    occurred_at     TIMESTAMPTZ  NOT NULL,
    CONSTRAINT event_audit_log_aggregate_type_syntax CHECK (aggregate_type ~ '^[a-z][a-z0-9_]{0,31}$')
);

CREATE INDEX idx_event_audit_command_id     ON event_audit_log (command_id);
CREATE INDEX idx_event_audit_correlation_id ON event_audit_log (correlation_id);
CREATE INDEX idx_event_audit_causation_id   ON event_audit_log (causation_id) WHERE causation_id IS NOT NULL;
CREATE INDEX idx_event_audit_stream         ON event_audit_log (aggregate_type, aggregate_id, occurred_at, id);
CREATE INDEX idx_event_audit_user_id        ON event_audit_log (user_id) WHERE user_id IS NOT NULL;
-- (occurred_at, id) is the order of the audit reads: the id breaks ties between equal timestamps.
CREATE INDEX idx_event_audit_occurred_at    ON event_audit_log (occurred_at, id);


-- ===========================================================================================
-- outbox_events — transactional outbox: messages written in the append transaction and
-- delivered to external systems by competing relay instances.
-- Status: PENDING -> IN_PROGRESS (claimed) -> DELIVERED | FAILED (retries exhausted; unresolved
-- until an operator replays it back to PENDING or skips it) -> SKIPPED (operator decision, audited).
-- Ordering mode is a property of the relay channel (OutboxOrderingMode on the store), not of the
-- row: in STRICT_PER_AGGREGATE a FAILED head blocks its stream's later rows in the claim query.
-- ===========================================================================================
CREATE TABLE outbox_events (
    entry_id      VARCHAR(255) NOT NULL PRIMARY KEY,
    payload       JSONB        NOT NULL,
    payload_type  VARCHAR(255) NOT NULL,
    status        VARCHAR(50)  NOT NULL DEFAULT 'PENDING',
    attempts      INT          NOT NULL DEFAULT 0,
    last_error    TEXT,
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    processed_at  TIMESTAMPTZ,   -- stamped on DELIVERED / FAILED; drives DELIVERED retention and the blockage-age gauge
    next_retry_at TIMESTAMPTZ,   -- backoff: NULL = deliverable now, future = skip until then
    seq           BIGSERIAL,     -- strict claim order (created_at ties within one transaction)
    -- The stream whose delivery order the consumer depends on (normally the event's own stream);
    -- both columns set, or both NULL. Mandatory on a STRICT_PER_AGGREGATE channel (enforced by
    -- the store). NULL-stream entries carry no ordering constraint.
    aggregate_type VARCHAR(32),
    aggregate_id  VARCHAR(255),
    claimed_at    TIMESTAMPTZ,   -- lease bookkeeping of an IN_PROGRESS claim; stale claims are
    claimed_by    VARCHAR(255),  -- reset to PENDING by other relays
    skipped_at    TIMESTAMPTZ,   -- audited operator skip (FAILED -> SKIPPED): all three are set
    skipped_by    VARCHAR(255),  -- together in one statement and are non-null iff status = 'SKIPPED'
    skip_reason   TEXT,
    -- The span of the command whose append wrote the entry, from the source event's metadata, so
    -- the relay's outbox/publish span links to that command's trace. Both set (W3C ids: 32 and 16
    -- lowercase hex characters) or both NULL; the store writes only valid ids and reads a malformed
    -- value back as no link.
    trace_id      VARCHAR(32),
    span_id       VARCHAR(16),
    CONSTRAINT outbox_events_stream_both_or_neither CHECK ((aggregate_type IS NULL) = (aggregate_id IS NULL)),
    CONSTRAINT outbox_events_aggregate_type_syntax CHECK (aggregate_type ~ '^[a-z][a-z0-9_]{0,31}$')
);

CREATE INDEX idx_outbox_pending     ON outbox_events (seq)          WHERE status = 'PENDING';
CREATE INDEX idx_outbox_in_progress ON outbox_events (claimed_at)   WHERE status = 'IN_PROGRESS';
CREATE INDEX idx_outbox_delivered   ON outbox_events (processed_at) WHERE status = 'DELIVERED';
-- Unresolved failures: the blockage gauges (count(DISTINCT (aggregate_type, aggregate_id))
-- FILTER (WHERE aggregate_id IS NOT NULL) — the filter keeps legacy (NULL, NULL) rows out of the
-- blocked-stream count, since a row value of NULLs is a non-null composite — min(processed_at),
-- count(*) FILTER (WHERE aggregate_id IS NULL)) as one index-only scan, and operator
-- enumeration. FAILED rows are never swept by retention.
CREATE INDEX idx_outbox_failed      ON outbox_events (processed_at) INCLUDE (aggregate_type, aggregate_id) WHERE status = 'FAILED';
-- SKIPPED retention sweep.
CREATE INDEX idx_outbox_skipped     ON outbox_events (skipped_at)   WHERE status = 'SKIPPED';
-- Per-stream claim gate: the lowest-seq head per stream. Partial over the two statuses a head can
-- have (PENDING; FAILED in strict mode) so both claim statements read it in
-- (aggregate_type, aggregate_id, seq) order with no sort; DELIVERED/SKIPPED rows are not in it.
-- The in-flight probe is served by ux_outbox_one_inflight_per_stream. NULL-stream entries are
-- claimed through idx_outbox_pending.
CREATE INDEX idx_outbox_stream_seq ON outbox_events (aggregate_type, aggregate_id, seq)
    WHERE aggregate_id IS NOT NULL AND status IN ('PENDING', 'FAILED');
-- At most one IN_PROGRESS entry per stream, enforced by the database. Also the IN_PROGRESS probe
-- index of the claim's NOT EXISTS.
CREATE UNIQUE INDEX ux_outbox_one_inflight_per_stream ON outbox_events (aggregate_type, aggregate_id)
    WHERE status = 'IN_PROGRESS' AND aggregate_id IS NOT NULL;


-- ===========================================================================================
-- saga_state — one row per saga instance: its evolved state plus the recorded recovery facts
-- the saga runtime reads (it never infers them from row shape).
-- ===========================================================================================
CREATE TABLE saga_state (
    saga_id              VARCHAR(255) NOT NULL PRIMARY KEY,
    -- The name the saga declares (sagaType()): the syntax SagaType applies.
    saga_type            VARCHAR(100) NOT NULL,
    status               VARCHAR(50)  NOT NULL,   -- SagaStatus
    state_json           JSONB        NOT NULL,
    version              BIGINT       NOT NULL DEFAULT 1,   -- compare-and-set version
    created_at           TIMESTAMPTZ  NOT NULL DEFAULT NOW(),   -- when the row was created
    -- The instant the forward timeout is measured from: the creation, reset to NOW() by the write
    -- that takes the row from FAULTED back to STARTED or RUNNING (a replayed quarantine), left by
    -- every other write.
    deadline_from        TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at           TIMESTAMPTZ  NOT NULL DEFAULT NOW(),   -- last activity: compensation timeout
    -- Durable identity of the compensation episode: the row version at which the saga entered
    -- COMPENSATING (a claim, or a forward write persisting an evolved COMPENSATING status), and
    -- when. Written by that one entering statement, untouched by fault / unfault / terminal writes,
    -- so a replayed resume re-derives the same compensation idempotency keys and the key-age guards
    -- measure from the same instant. NULL = never entered a compensation episode.
    episode_version      BIGINT,
    episode_claimed_at   TIMESTAMPTZ,
    -- The id of the event that opened the compensation episode, written by the statement that
    -- stamps the two columns above and by no other. NULL when the episode was opened with no
    -- event in hand (a timeout claim, an operator's compensation) and on a row that never entered
    -- one. Every compensation command of the episode carries it as its causation id, whichever
    -- path dispatches it. TEXT like event_audit_log.event_id: an event id is a non-blank string
    -- of any shape.
    episode_cause_event_id TEXT,
    -- TRUE once the start event's forward step (evolve -> handle -> dispatch loop) committed;
    -- FALSE from the create-first write until then.
    genesis_applied      BOOLEAN      NOT NULL DEFAULT FALSE,
    -- The status a fault replaced. NULL unless status = 'FAULTED', and NULL on a genesis-pending
    -- fault (a replay re-evolves from the initial state).
    pre_fault_status     VARCHAR(50),
    -- The shield: the saga owns at least one dead-letter entry (named, or as the resolved target
    -- of a null-saga entry); live correlated events are held while TRUE.
    dead_letter_pending  BOOLEAN      NOT NULL DEFAULT FALSE,
    last_applied_offset  BIGINT,      -- highest global offset ever applied (live redelivery dedup)
    last_replayed_offset BIGINT,      -- last offset applied by a dead-letter replay feed
    -- The episode stamp rule: both halves of the stamp are written together or not at
    -- all, and a row in a compensation episode — COMPENSATING, or FAULTED out of COMPENSATING —
    -- carries them. The saga runtime derives the compensation idempotency keys and the key-age
    -- anchors from these two columns with no fallback and refuses a row that lacks them; this
    -- constraint makes such a row impossible to write in the first place. The cause belongs to the
    -- stamp: a row names one only where it carries a stamp.
    CONSTRAINT saga_state_episode_stamped CHECK (
        (episode_version IS NULL) = (episode_claimed_at IS NULL)
        AND (episode_version IS NOT NULL
             OR (status <> 'COMPENSATING' AND pre_fault_status IS DISTINCT FROM 'COMPENSATING'))
        AND (episode_cause_event_id IS NULL OR episode_version IS NOT NULL)
    ),
    CONSTRAINT saga_state_saga_type_syntax CHECK (saga_type ~ '^[a-z][a-z0-9._-]{0,99}$')
);

-- Lookups by status, and by type and status.
CREATE INDEX idx_saga_status ON saga_state (status);
CREATE INDEX idx_saga_type_status ON saga_state (saga_type, status);
CREATE INDEX idx_saga_type_status_updated
    ON saga_state (saga_type, status, updated_at);
-- Timeout scan, forward branch (STARTED/RUNNING, on the deadline start). The status set must
-- match the query's predicate exactly for the planner to use this partial index. The scan's
-- COMPENSATING re-pick branch is served by idx_saga_type_status_updated.
CREATE INDEX idx_saga_state_deadline_timeout
    ON saga_state (saga_type, deadline_from)
    WHERE status IN ('STARTED', 'RUNNING');


-- ===========================================================================================
-- saga_dead_letters — quarantine for poison saga events, so one bad event does not block the
-- subscription. Metadata only: the event payload is deliberately NOT copied here — event_stream
-- stays the single crypto-governed, shreddable copy; read it at event_offset.
-- ===========================================================================================
CREATE TABLE saga_dead_letters (
    saga_id                 VARCHAR(255),   -- NULL when the event could not be routed to a saga
    saga_type               VARCHAR(100) NOT NULL,   -- the quarantining runner's saga type
    event_offset            BIGINT       NOT NULL,
    event_type              VARCHAR(255) NOT NULL,
    error_type              TEXT         NOT NULL,
    error_message           TEXT,
    faulted_at              TIMESTAMPTZ  NOT NULL DEFAULT NOW(),   -- refreshed by every re-quarantine
    -- First quarantine of this (saga_id, saga_type, event_offset): kept by the re-quarantine
    -- upsert; anchors retention.
    first_faulted_at        TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    -- Resolved target saga of a null-saga entry, stamped by the replayer or, for a start that met
    -- another saga type's row, by the runner; lets retention protect the entry. Kept by the re-quarantine upsert.
    target_saga_id          VARCHAR(255),
    -- The earliest instant a forward command of the triggering event can have been keyed: the
    -- event's timestamp for a poison raised after the step dispatched, else the first replay
    -- attempt (written once, establish-only). Kept by the re-quarantine upsert; anchors the
    -- replayer's command-inbox key-age guard.
    first_replay_started_at TIMESTAMPTZ,
    -- Idempotent re-quarantine upsert key. The saga type is part of it: two saga types deriving the
    -- same saga id keep one entry each at an offset. SQL NULL semantics: null-saga rows at one
    -- offset are distinct, so a re-quarantine of a router's poison adds a row of the same entry
    -- (the reads treat them as one). A start that meets another saga type's row is recorded once:
    -- the runner looks for its entry before it writes one.
    CONSTRAINT saga_dead_letters_uniq UNIQUE (saga_id, saga_type, event_offset),
    CONSTRAINT saga_dead_letters_saga_type_syntax CHECK (saga_type ~ '^[a-z][a-z0-9._-]{0,99}$')
);

CREATE INDEX idx_saga_dead_letters_saga
    ON saga_dead_letters (saga_id)
    WHERE saga_id IS NOT NULL;
-- findAll / findBySaga order by faulted_at DESC.
CREATE INDEX idx_saga_dead_letters_faulted_at
    ON saga_dead_letters (faulted_at DESC);
-- Retention sweep: prunes and orders by the first-fault anchor.
CREATE INDEX idx_saga_dead_letters_retention
    ON saga_dead_letters (first_faulted_at);
-- The stored saga types, read one type at a time by the startup check and its health watch.
CREATE INDEX idx_saga_dead_letters_type
    ON saga_dead_letters (saga_type);


-- ===========================================================================================
-- streamrune_raise — raises a server error with a chosen SQLSTATE, message and detail.
-- ===========================================================================================
-- The append sends its checks and its inserts as one multi-statement text; a failed check has to
-- abort that text with a state the client can tell apart, which plain SQL cannot do. Called as
-- SELECT streamrune_raise(...) from a statement that evaluates it only when the check fails. It
-- never returns: the boolean result only lets it stand wherever a boolean is expected. A NULL detail is left
-- out of the error. Created unqualified, like the tables, so it lands in the connection's current
-- schema and is found through the same search_path.
CREATE FUNCTION streamrune_raise(p_state text, p_message text, p_detail text)
    RETURNS boolean
    LANGUAGE plpgsql
    VOLATILE
AS $$
BEGIN
    IF p_detail IS NULL THEN
        RAISE EXCEPTION USING ERRCODE = p_state, MESSAGE = p_message;
    END IF;
    RAISE EXCEPTION USING ERRCODE = p_state, MESSAGE = p_message, DETAIL = p_detail;
END;
$$;


-- ===========================================================================================
-- streamrune_take_offsets — takes the global write lane and numbers a block of offsets.
-- ===========================================================================================
-- Locks the row of global_offset_lock, then reads the highest stored offset and returns the last
-- offset of a block of p_count offsets after it (after 0 when no offset above 0 is stored); the
-- lock is held until the transaction ends. The caller inserts the block's events in the same
-- statement. Preconditions:
--   * READ COMMITTED: each statement of a VOLATILE function then takes its own snapshot, so the
--     max is read AFTER the lock is granted and sees the previous holder's commit. Any other
--     isolation level is refused (SR415): its snapshot predates the grant.
--   * Called ONCE per statement, from a CTE, and the statement inserts exactly p_count rows from
--     its result: WITH c AS (SELECT streamrune_take_offsets(n) AS last) INSERT ... SELECT
--     c.last - n + i ... FROM c, .... A call per row commits gaps.
-- SET enable_seqscan = off: the max must read event_stream_pkey whatever the statistics say;
-- plpgsql keeps the plan of its statement for the whole session, and a plan made while the table
-- looked empty would otherwise scan the whole table on every call, inside the lane. A missing row
-- is refused (SR414). Created unqualified and SECURITY INVOKER, like the tables: it resolves them
-- through the caller's search_path and runs with the caller's privileges, which need SELECT and
-- UPDATE on global_offset_lock (FOR UPDATE checks both) and SELECT on event_stream.
CREATE FUNCTION streamrune_take_offsets(p_count integer)
    RETURNS bigint
    LANGUAGE plpgsql
    VOLATILE
    SET enable_seqscan = off
AS $$
DECLARE v_max bigint;
BEGIN
    IF p_count IS NULL OR p_count < 1 THEN
        RAISE EXCEPTION USING ERRCODE = 'SR415', MESSAGE = 'streamrune_take_offsets needs a count of at least 1';
    END IF;
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION USING ERRCODE = 'SR415', MESSAGE = 'streamrune_take_offsets needs READ COMMITTED';
    END IF;
    PERFORM 1 FROM global_offset_lock WHERE id = 1 FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE = 'SR414', MESSAGE = 'global_offset_lock row missing';
    END IF;
    SELECT COALESCE(max(global_offset), 0) INTO v_max FROM event_stream;
    -- Offsets start at 1 whatever rows below 1 a hand-written insert left: readers read above 0.
    RETURN GREATEST(v_max, 0) + p_count;
END;
$$;
