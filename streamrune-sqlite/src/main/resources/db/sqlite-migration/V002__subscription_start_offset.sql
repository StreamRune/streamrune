-- StreamRune event-store schema for SQLite: where a subscription began.
--
-- start_offset is the offset a subscription's start was recorded at: it began after that offset.
-- NULL means no start is recorded, which last_offset alone cannot say: a row at 0 is also what a
-- takeover stamp and the seed of a first batch leave behind, and a checkpoint reset by 1.0.0.
--
-- The column is nullable and has no default, so a build that does not know it keeps working on this
-- schema: its writes leave the column as it is.
--
-- Once released this file is frozen; later schema changes ship as new versioned migrations.

ALTER TABLE subscription_checkpoint ADD COLUMN start_offset INTEGER;

-- A row that exists belongs to a subscription that exists, and every one of those began at the
-- first event, also one whose checkpoint is at 0: a rebuild, or a halt on the first event.
UPDATE subscription_checkpoint SET start_offset = 0;
