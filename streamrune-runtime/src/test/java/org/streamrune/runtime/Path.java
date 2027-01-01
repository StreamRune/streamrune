package org.streamrune.runtime;

/** The four ways a projection runner reads events and hands them on. */
enum Path {
  /** The continuous runner reads what was stored before it started, on the thread of its caller. */
  CATCH_UP,
  /** The continuous runner has caught up and reads what is appended after that. */
  LIVE,
  /** The scheduled runner drains the stream at a fire of its cron. */
  SCHEDULED,
  /** One {@code run} of the polling runner, which returns at the end of the stream. */
  POLLING
}
