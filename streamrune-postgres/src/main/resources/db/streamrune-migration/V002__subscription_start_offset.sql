-- StreamRune event-store schema: where a subscription began.
--
-- start_offset is the offset a subscription's start was recorded at: it began after that offset.
-- NULL means no start is recorded, which last_offset alone cannot say: a row at 0 is also what a
-- takeover stamp and the seed of a first batch leave behind, and a checkpoint reset by 1.0.0.
--
-- The column is nullable and has no default, so a build that does not know it keeps working on this
-- schema: its writes leave the column as it is.
--
-- Once released this file is frozen; later schema changes ship as new versioned migrations.

-- ALTER TABLE waits for every open transaction that has used the table, such as a projection batch,
-- and every later statement on the table waits behind it. So the wait is bounded: after 10 s the
-- script fails and changes nothing, and it can be run again. One DO block is one transaction also
-- for a client that commits every statement, and SET LOCAL ends with it.
--
-- A row that exists belongs to a subscription that exists, and every one of those began at the
-- first event, also one whose checkpoint is at 0: a rebuild, or a halt on the first event.

DO $$
BEGIN
  SET LOCAL lock_timeout = '10s';
  BEGIN
    ALTER TABLE subscription_checkpoint ADD COLUMN start_offset BIGINT;
  EXCEPTION WHEN lock_not_available THEN
    RAISE EXCEPTION USING
      ERRCODE = 'lock_not_available',
      MESSAGE = 'V002 got no lock on subscription_checkpoint within 10 s and changed nothing: '
        'another transaction holds the table, such as an open projection batch. '
        'Start the application, or run the migration, again.';
  END;
  UPDATE subscription_checkpoint SET start_offset = 0;
END
$$;
