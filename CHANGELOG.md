# Changelog

All notable changes to StreamRune are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

The unsigned preview of the next release is a `-SNAPSHOT` version published from `main` (the
[Preview builds](README.md#preview-builds) section of the README on `main` names it): it is rebuilt
each time the Build workflow passes there and goes only to the Maven Central snapshot repository
(`https://central.sonatype.com/repository/maven-snapshots/`), never to Maven Central itself. What it
adds since the last release can change in any later snapshot without a migration path. From `1.0.0`
on, a migration a release has shipped never changes, and a schema change is a new versioned
migration; a migration that no release has shipped yet can still change between snapshots, so a
database created by an earlier snapshot can fail Flyway's checksum validation: recreate it (with
Docker Compose, `docker compose down -v`) when you move to a newer snapshot.

## [Unreleased]

### Added

- **`streamrune.background.stop-timeout`** (default `30s`) for Spring Boot, Quarkus and Micronaut:
  how long a stop waits for the work a background loop has in flight. One value for the outbox
  relay, the dead-letter retry, the saga timeouts, the compensation retry and the four retention
  sweepers; a value below `1ms` fails the start.
  [Stopping an application](docs/guide/production.md#stopping-an-application) says how long a
  shutdown can take, and what the platform's grace period has to cover.
- **`stopTimeout(Duration)`** on the builders of `OutboxPoller`, `DeadLetterRetryRunner`,
  `SagaTimeoutRunner` and `SagaCompensationRetrySweeper`, as on that of `MultiProjectionRunner`, and
  a constructor with a stop timeout for each of the four retention sweepers.
- **`ProjectionDeadLetterStore.discard(ProjectionDeadLetterEntry)`** removes the entry of a batch
  that was replayed, unless the entry has grown to a longer range since it was read. The dead-letter
  replay uses it. The default reads the entry again and then calls `discard(projectionName,
  fromOffset)`, which an entry that grows between the two does not survive. A store of your own
  should override it with one conditional delete, and a decorator has to forward it.
- **`EventStore.readGlobalStream(afterOffset, maxCount, partition)`** reads one partition of the
  global stream. A `StreamPartition(count, index)` holds whole event streams, spread by a hash of
  the stream id that never changes, so one reader per partition reads the events in parallel and
  each still sees the events of a stream in version order. The returned `PartitionPage` says how far
  the store looked and whether it came to the end. `PostgresEventStore` filters in the database; the
  default, which `SqliteEventStore` and a store of your own keep, reads every event and filters in
  Java. A decorator has to forward it.
- **`PartitionedReadContract`** in `streamrune-test` checks that read on a store of your own, beside
  `EventStoreContract`.

### Fixed

- **A retention sweeper that something other than `close()` interrupts says so.** Its thread ends
  and the health entry reads `DOWN`, as in `1.1.0`, and a `WARN` names the thread and says that it
  was not a stop. This concerns the four sweepers: `InboxRetentionSweeper`,
  `OutboxRetentionSweeper`, `DeadLetterRetentionSweeper` and `SagaDeadLetterRetentionSweeper`.
- **The `WARN` of a retention sweeper's `close()` gives the right reason when the closing thread is
  interrupted.** It says that an interrupt ended the wait, where `1.1.0` says that the sweep did not
  end within 30000 ms.
- **A `close()` of a retention sweeper that meets a `start()` leaves no sweep thread behind.** It
  waits for the start and ends the thread, where `1.1.0` can return with the thread running.
- **An outbox relay that something other than `close()` interrupts says so.** Its thread ends and the
  health entry reads `DOWN`, as in `1.1.0`, and a `WARN` names the thread and says that it was not a
  stop. A publisher that leaves the thread's interrupt flag set without a stop does this.
- **Closing an outbox relay whose publisher throws on the interrupt neither waits for a retry nor
  logs the interruption as an error.** `1.1.0` logs an `ERROR` that announces a retry and sleeps the
  backoff first, up to 60 seconds after several failures. The entries of that batch stay claimed
  until the claim lease expires, as in `1.1.0`. This concerns a custom publisher whose
  `publishBatch` throws and clears the interrupt flag; the exception is logged at `INFO` when its
  cause chain holds the interruption, and at `ERROR`, without a retry, when it does not.
- **A `close()` of an outbox relay from inside a publish or a store call returns at once also while
  another `close()` waits.** In `1.1.0` the two wait for each other for 30 seconds, and a `WARN`
  reports a stuck relay.
- **The `WARN` of an outbox relay's `close()` gives the right reason when the closing thread is
  interrupted.** It says that an interrupt ended the wait, where `1.1.0` says that the poll thread
  did not stop within 30000 ms.
- **A dead-letter retry runner that a replayed command closes and starts again goes on.** In `1.1.0`
  the end of the old poll thread stops the new one and gives back its lease: the runner replays
  nothing, the health entry reads `DOWN`, and nothing in the log says why. The new thread begins
  once that command has returned. If the command hangs, the restarted runner replays nothing, and a
  `WARN` says so after 30 seconds.
- **No other instance replays dead letters beside a command that has outlasted the `close()` of its
  `DeadLetterRetryRunner`.** The runner keeps its lease until that command returns, and gives it back
  then. `1.1.0` gives the lease back when `close()` stops waiting, so another instance can replay the
  same entry at the same time. If the command never returns, the other instances take over when the
  application closes its `SubscriptionLeadership`, as the integrations do at shutdown, or ends.
- **A `close()` of a dead-letter retry runner that meets a `start()` leaves no poll thread behind.**
  In `1.1.0` the runner can read as stopped with a thread running, and take a second start.
- **A dead-letter retry runner that something other than `close()` interrupts says so.** Its thread
  ends, the lease is given back and the health entry reads `DOWN`, as in `1.1.0`, and a `WARN` names
  the thread and says that it was not a stop. A replayed command that leaves the thread's interrupt
  flag set does this.
- **A `close()` of a dead-letter retry runner from inside a replayed command returns at once also
  while another `close()` waits.** In `1.1.0` the two wait for each other for 30 seconds, and a
  `WARN` reports a stuck poll thread.
- **The `WARN` of a dead-letter retry runner's `close()` gives the right reason when the closing
  thread is interrupted.** It says that an interrupt ended the wait, where `1.1.0` says that the poll
  thread did not stop within 30000 ms.
- **Closing a dead-letter retry runner during its start-up check logs no `WARN` about a failed
  read.** The check reads the stored command types, and `1.1.0` reports the read that the stop cuts
  short.
- **A compensation retry sweeper that dies lets another instance take over.** Its thread ends on an
  `Error`, or on an interrupt that is no stop, and gives the sweeper's own lease back. In `1.1.0` the
  dead sweeper of a process that goes on keeps the lease, so no instance retries the compensations of
  that saga type. A sweeper that follows the lease of its saga's subscription has no lease of its own
  to give back. This and the entries below concern `SagaCompensationRetrySweeper`.
- **A compensation retry sweeper that a compensation command closes and starts again goes on.** In
  `1.1.0` the end of the old thread stops the new one: the sweeper retries nothing and keeps its
  lease, the health entry reads `DOWN`, and nothing in the log says why. The new thread begins once
  that command has returned. If the command hangs, the restarted sweeper retries nothing, and a
  `WARN` says so after 30 seconds.
- **No other instance retries a compensation beside a command that has outlasted the `close()` of its
  sweeper.** A sweeper with a lease of its own keeps it until that command returns, and gives it back
  then. `1.1.0` gives the lease back when `close()` stops waiting. If the command never returns, the
  other instances take over when the application closes its `SubscriptionLeadership`, as the
  integrations do at shutdown, or ends.
- **A `close()` of a compensation retry sweeper that meets a `start()` leaves no sweep thread
  behind.** In `1.1.0` the sweeper can, in a very short window, read as stopped with a thread running.
- **A compensation retry sweeper that something other than `close()` interrupts says so.** Its thread
  ends and the health entry reads `DOWN`, as in `1.1.0`, and a `WARN` names the thread and says that
  it was not a stop. A compensation command that leaves the thread's interrupt flag set does this.
- **A `close()` of a compensation retry sweeper from inside a compensation command returns at once
  also while another `close()` waits.** In `1.1.0` the two wait for each other for 30 seconds, and a
  `WARN` reports a stuck sweep.
- **The `WARN` of a compensation retry sweeper's `close()` gives the right reason when the closing
  thread is interrupted.** It says that an interrupt ended the wait, where `1.1.0` says that the
  thread did not stop within 30000 ms.
- **A compensation command can close the `SagaTimeoutRunner` that runs it, and start it again.** The
  `close()` returns at once, the runner reads as stopped, and the new poll thread begins once that
  command has returned. In `1.1.0` such a `close()` on a claim worker logs a `WARN` about a stuck
  poll thread, the health entry reads `DOWN`, and `start()` throws an `IllegalStateException` until
  the runner is closed once more. A claim runs on the poll thread when the parallelism is 1 or a
  single saga is due: there `1.1.0` starts the new thread at once, and the old one polls on beside it
  when the command has cleared the interrupt flag. If the command hangs, the restarted runner claims
  nothing, and a `WARN` says so after 30 seconds. This and the entries below concern
  `SagaTimeoutRunner`.
- **A `close()` of a saga timeout runner from inside a compensation command returns at once also
  while another `close()` waits.** In `1.1.0` the two wait for each other for 30 seconds, and a
  `WARN` reports a stuck poll thread.
- **A saga timeout runner that something other than `close()` interrupts says so.** Its poll thread
  ends and the health entry reads `DOWN`, as in `1.1.0`, and a `WARN` names the thread and says that
  it was not a stop. A compensation command on the poll thread that leaves the thread's interrupt
  flag set does this. The runner goes on when such a command runs on a claim worker.
- **A `close()` of a saga timeout runner that meets a `start()` leaves no poll thread behind.** In
  `1.1.0` the runner can, in a very short window, read as stopped with a thread running.
- **The `WARN` of a saga timeout runner's `close()` gives the right reason when the closing thread is
  interrupted.** It says that an interrupt ended the wait, where `1.1.0` says that the poll thread
  did not stop within 30000 ms.
- **A `close()` of a saga timeout runner interrupts no thread whose `pollOnce()` has returned.** In
  `1.1.0` the interrupt can, in a very short window, reach what the caller's thread does next.
- **A stop during the acquire of a lease leaves the lease free on PostgreSQL.** In `1.1.0` the
  interrupt of a stop can end the acquire on the client while the server still commits it, after the
  lease was resigned. Nobody leads under that name then until the lease time to live has passed (15
  seconds by default). This concerns everything that takes a lease: the projection runners, the
  leased subscriptions, the dead-letter retry and the compensation retry. The instance gives back
  what such an acquire was granted, and no lease that was taken since. A stop waits for the acquire
  for one second at most per lease, and not at all when the resign fails. The acquire keeps its pool
  connection until the database answers it, so on a pool with no other connection free the resign
  waits for one, up to the pool's connection timeout.
- **Closing a leased `PostgresNotificationSubscription` that is ending by itself leaves its lease
  free.** After an unrecoverable error the subscription gives its lease back. In `1.1.0` the
  interrupt of a `close()` that comes meanwhile can break that statement. A `WARN` says so, and
  nobody leads under that name then until the lease time to live has passed.
- **A health check during the start of a background loop does not read `DOWN`.** This concerns the
  outbox relay, the dead-letter retry, the saga timeouts, the compensation retry and the retention
  sweepers. `1.1.0` can take a thread that is being started, or one that has
  ended for a `close()`, for one that has died. A thread that ends by itself still reads `DOWN`.
- **A stop does not end a continuous projection in `ERROR`.** A batch that fails while the
  projection is being stopped is left for the next start under `HALT` too, also when it is the last
  try before the halt. An INFO line says so, and `run()` returns.
- **A lost lease does not halt a continuous projection.** When the lease is gone by the time the
  last try of a batch fails, the runner stands by, and whoever leads next tries the batch again. A
  commit that is rejected again at the same checkpoint does not halt it then either.
- **A checked exception of a live or a scheduled projection meets the error strategy.** Kotlin and
  Scala code can throw one without declaring it. The batch is retried, skipped or dead-lettered as
  after any other failure, where `1.1.0` ends the projection in `ERROR` at the first one.
  `streamrune.projections.failed` counts it, while a projection catches up too.
- **A continuous projection that has halted commits nothing more.** Its live subscription runs for
  up to a second after the halt and delivers the batch again. The batch is not processed, so the
  checkpoint stays where the halt left it, and the next start reads from there.
- **An error handler that throws does not keep the error strategy from a failed batch.** What the
  handler of `ContinuousProjectionRunner.Builder.errorHandler` throws is logged at `WARN`, and the
  error strategy is applied to the failed batch as without a handler. The failure counts in the
  health entry and towards the bound of the retries.
- **A catch-up waits for a held checkpoint row when it skips or dead-letters a batch**, as it does
  before any other batch and as a live projection does: it logs one `WARN` without a stack trace,
  and the health entry counts the wait until it is over.
- **A catch-up under `DLQ` says that it dead-letters a batch only when it does**, as a live
  projection does. The `WARN` follows the look at the lease and at the stop, so a runner that lost
  its lease or is being stopped does not log it. When the lease or the run ends after that line,
  the next one says so.
- **A batch that ends after its run leaves the health entry of the next run alone.** A live batch
  can outlast the 30 seconds a stop waits for it. Its result is not counted for a run of the same
  projection that has started since.
- **`state()` of a continuous projection that is run again is the state of the new run.** It reads
  `PENDING` until the projection stands by or catches up, where `1.1.0` still reads the `STOPPED`
  or `ERROR` of the run before.
- **A live batch that outlasts its lease or its run decides nothing for what follows.** When its
  runner leads again under a newer lease, a late batch that fails is neither skipped nor
  dead-lettered and does not halt the projection: the runner has read its events again. The same
  holds after the run has ended: the next start reads the events again. This includes a lease or a
  run that ends while the failure is being handled, for example in a slow log appender or in a
  leadership of your own that throws. A late batch of a run that has ended logs no `ERROR` about a
  halt.
- **What a write that has begun can still do.** A late batch finishes the store call it is in. A move
  of the checkpoint is rejected once a newer lease has stamped its epoch on the row. Without a
  leadership, or under the same epoch, nothing in the database tells the two apart. A dead letter
  has no epoch and is always written, so an entry can stand for a batch that is read again. If that
  batch fails again, the entry is refreshed. If it goes through, the entry stays, and a replay applies
  the batch once more.
- **A dead letter written late does not lose events.** A leader that loses its lease while it writes
  a dead letter can finish after the next leader has given up a longer batch from the same offset and
  moved the checkpoint past it. In `1.1.1` the late write shortens the entry, and a replay then
  reports success without the events at its end. The entry keeps the longer range, in PostgreSQL,
  SQLite and the in-memory store, and a replay leaves an entry in place that has grown meanwhile.
  This holds once every instance runs this version. **A `ProjectionDeadLetterStore` of your own has
  to change too:** its `save` keeps the longer range, where the contract of `1.1.1` asks for the new
  one, and it implements `discard(entry)`. Until then, stop the runner of a projection before you
  replay its dead letters.
- **`WindowedProjection` applies nothing from a replayed range that starts in a hole and reaches past
  its fence**, and the entry stays and counts as `fenced`. In the other case, where the start of the
  range is known to be accumulated, it goes on from there. An event the projection was not handed, for
  example one a validating decorator left out, counts as a hole. Replay such an entry from a fresh
  process.
- **A batch that arrives after its run has ended is not applied.** A subscription can outlast the
  `close()` of its runner. In `1.1.1` a batch it delivers then is still committed. If the runner runs
  the same projection again by then, the commit carries the lease of the new run, which skips those
  events. The batch is left alone and read again on the next start. A batch that had begun still
  commits.
- **A batch is not given up because a clock of your own throws.** In `1.1.1` the failure counts as one
  of the batch, which `SKIP` and `DLQ` then move past. The duration of such a batch is not recorded,
  and a `WARN` says so once.
- **A batch is not given up because its list throws.** The list can come from an `EventStore` or a
  subscription of your own. In `1.1.1` its failure counts as one of the projection, which `SKIP` and
  `DLQ` then move past. The runner copies the list before the batch begins, and a batch whose list
  throws is read again after a backoff. A page of a catch-up or of a scheduled projection whose list
  throws counts as a failed read. `PollingProjectionRunner.run()` throws the exception, as in `1.1.1`.
- **A projection or an `AtomicBatchProcessor` cannot change the list of a batch**, neither of a live
  one nor of a replayed one. The range of a dead letter is read from it after a failure. A list of your own `EventStore` or subscription can be
  changed in `1.1.1`, and a dead letter then lacks the events that were removed.
- **`attempts` of a dead letter stops at the largest `int`**, in all three stores.
- **An instance that has lost its lease does not halt on a page it cannot read.** A catch-up and a
  scheduled projection stand by when the lease is gone at the last try, and the next leader reads
  the page with a count of its own. `1.1.0` ends in `ERROR`. When the lease cannot be looked at, the
  projection halts.
- **A stop does not end a scheduled projection in `ERROR`.** Under `HALT` too, a batch that fails
  while `ScheduledProjectionRunner` is being stopped is left for the next start, and an INFO line
  says so.
- **A lost lease does not halt a scheduled projection.** When the lease is gone by the time the last
  try of a batch fails, the runner waits for a fire at which it leads, and whoever leads next tries
  the batch again, with a new count of failures. A commit that is rejected again at the same
  checkpoint does not halt it then either.
- **A scheduled projection under `DLQ` names the range it dead-letters.** An ERROR line gives the
  first and the last offset once the entry is written, and the `WARN` before it follows the look at
  the lease and at the stop. When the entry cannot be written, an ERROR line has the failure of the
  dead-letter store, and the status's last error is the failure of the batch.
- **A scheduled projection counts a wait for a held checkpoint row in its health entry also when it
  skips or dead-letters a batch.**
- **`streamrune.projections.duration` of a scheduled projection is the time of the batch and its
  commit.** The time to skip or dead-letter a failed batch is not part of it.
- **A page of events that grows while it is read or delivered loses no event.** An event store of
  your own may return a list it still adds to. `PollingEventSubscription`,
  `PostgresNotificationSubscription`, `PollingProjectionRunner` and the dead-letter replay of a
  projection go on from a copy, where `1.1.0` can move a checkpoint past an event that was added
  meanwhile, or discard a dead letter without it.
- **`PollingEventSubscription.pause()` during a read neither stops the subscription for good nor
  leaves a second polling thread after `resume()`.** A read that a pause or a close cut short does
  not count towards the bound of unreadable events.
- **An interrupt of the thread that runs a continuous projection ends the run, not only while it
  stands by.** When something other than `close()` interrupts that thread, the runner begins no
  further batch, gives the lease back and logs a `WARN`. The run ends `STOPPED`, where `1.1.0` keeps
  the thread busy without a pause and the state `LIVE` or `CATCHING_UP`. A scheduled projection ends
  in the same way.
- **A scheduled projection tries again in the same fire what the next fire can be a day away for.**
  An epoch stamp that fails, a checkpoint that cannot be saved and a commit that is rejected are
  tried again after a backoff, for as long as the runner leads. `1.1.0` leaves each of them to the
  next fire of the cron.
- **A `stop()` of `ScheduledProjectionRunner` or `MultiProjectionRunner` that meets a `start()` in
  progress leaves no projection running.** It ends the projections that the start has begun, and the
  start begins no further one. In `1.1.1` the runner can read as stopped with a projection running,
  and take a second start, which runs the same projection twice. The stop waits for the start
  and for each projection, every time for its stop timeout at most, and an interrupt ends its wait.
  When it does not see the start end, or comes from inside the start, for example from a clock of
  your own, the start stops the runner itself before it returns. The runner is released once all of
  its projections have ended. When one of them outlasts the last wait, call `stop()` again.
- **Of two stops at once, the one that ends later neither ends nor releases a
  `ScheduledProjectionRunner` or a `MultiProjectionRunner` that has been started again since.** In
  `1.1.1` it releases it, and the runner then takes one more start beside the running one.
- **A `start()` of these two runners that throws ends the projections it has begun.** It can be tried
  again once they have ended. When one of them takes longer than the stop timeout, call `stop()`
  before the next start, as after any stop that gave its wait up. In `1.1.1` they go on without the
  others until `stop()` is called.
- **A scheduled projection stops between two batches.** `ScheduledProjectionRunner.stop()` waits for
  the batch in progress, where `1.1.0` finishes the page it has read.
- **An `Error` out of the epoch stamp puts a scheduled projection in `ERROR`**, with an ERROR line,
  where `1.1.0` ends it `STOPPED` without a word.
- **A failed read of the checkpoint counts in the health entry of a scheduled projection**, as a
  failed read of the event stream does.
- **A `SubscriptionLeadership` of your own whose `current()` throws costs no batch, and does not end
  a projection that catches up.** The look at the lease is tried again after a backoff. Before a
  page it counts as a failed read, and never as an event that cannot be read. A checkpoint store that
  throws counts the same there. Before a batch, and before a batch is skipped or dead-lettered, the
  batch is read again: no throw counts towards the halt, and none gives a batch up. A checked
  exception, which Kotlin and Scala code can throw without declaring it, counts the same. `1.1.0` ends
  `ContinuousProjectionRunner` in `ERROR` when the look before a page throws, and takes one before a
  batch for a failure of the batch, which `SKIP` and `DLQ` then move past. A live projection still
  ends in `ERROR` when its look between two batches, once a second, throws. The leaderships of
  StreamRune do not throw there.
- **A rejected commit of `PollingProjectionRunner` does not count in
  `streamrune.projections.failed`.** `run()` throws the `ProjectionCommitFencedException` as in
  `1.1.0`, where the rejection counted as a failed batch too. The other runners never count one.
- **The `WARN` for a metrics sink that throws names the projection under `PollingProjectionRunner`
  too:** `PollingProjectionRunner[<projection>]`. Each projection has its own limit of one line in
  five minutes.
- **An `Error` of a projection whose `getMessage()` throws ends a scheduled projection, and one that
  catches up, in `ERROR`**, where `1.1.0` ends them `STOPPED`. The last error is the class name of
  the `Error`, and the health entry is `DOWN`. `ContinuousProjectionRunner.run()` throws the `Error`
  itself, where `1.1.0` throws what `getMessage()` threw. `ScheduledProjectionRunner` and
  `MultiProjectionRunner` log it with its class name and stack trace.

### Changed

- **The health entry says when a restarted loop waits for the work that restarted it.** An outbox
  relay, a dead-letter retry runner, a saga timeout runner, a compensation retry sweeper or a
  retention sweeper that is closed and started again from inside its own work begins once that work
  has ended. When that takes longer than the stop timeout, the entry reads `DEGRADED` with the detail
  `waiting`, until the work has ended.
- **Background loops that hang at a shutdown are waited for together.** Spring Boot, Quarkus and
  Micronaut ask the outbox relay, the dead-letter retry, the four retention sweepers and the
  compensation retries to stop before they wait for the first of them, so several that hang take one
  stop timeout and not one each: five take about 30 seconds, where `1.1.0` takes 150. On Spring Boot
  and Micronaut each that is a bean adds one second. On Quarkus the compensation retries stop before
  the application's own observers of the shutdown event and the other loops after them, so a
  compensation retry that hangs together with another loop makes it about 60 seconds. A
  `SagaTimeoutRunner` bean and the projections keep their own waits.
- **A stop lets a running saga compensation finish.** A `close()` of a `SagaTimeoutRunner` or a
  `SagaCompensationRetrySweeper` holds its interrupt back while a saga is claimed, compensated or
  re-driven, and the outcome is stored. No further saga is begun, and a claim that still waits for a
  slot, for the timeout runner's first read of the saga or for a step in flight is interrupted and
  not made. `1.1.0` interrupts the compensation command: a command that breaks on it leaves the saga
  `COMPENSATING` until it is picked up again, and logs a stack trace during an ordinary shutdown. A
  stop therefore lasts as long as the compensation, and in the retry sweeper as long as its read of
  the saga too, for 30 seconds at most; a command that hangs is not broken, also not one that waits
  in an interruptible call.
- **A saga timeout runner that hangs in a compensation command holds a second `close()` for a second
  only.** The 30 seconds count from the first `close()`: another one waits for what is left of them,
  but for one second at least. In `1.1.0` each `close()` waits 30 seconds, so an application that
  closes the runner twice waits 60. A compensation that ends between those two times is recorded by
  `1.1.0`. Here the application may have closed its database by then, and the saga stays
  `COMPENSATING` until it is picked up again; the command inbox answers the commands that already
  ran. The `WARN` of the first `close()` still begins with `SagaTimeoutRunner poll thread did not
  stop within 30000ms`, that of a later one names the time it has waited, and the rest of the line is
  worded differently.
- **A `close()` of a saga timeout runner waits for a compensation command that has closed the runner
  itself**, for 30 seconds at most, also when that command runs on the poll thread, where `1.1.0`
  returns at once. A `start()` from another thread waits for that `close()`. A `start()` from inside
  a compensation command throws an `IllegalStateException` while another thread closes the runner.
- **`isRunning()` of a compensation retry sweeper gives the same answer as `isAlive()`.** After a
  `close()` that gave up waiting it is `true` until the compensation command has returned, where
  `1.1.0` answers `false` at once. The health entry reads `isAlive()`, as in `1.1.0`.
- **A compensation retry sweeper that hangs in a compensation command holds a second `close()` for a
  second only.** The 30 seconds count from the first `close()`: another one waits for what is left of
  them, but for one second at least. In `1.1.0` each `close()` waits 30 seconds, so a container that
  stops the sweeper and then destroys the bean takes 60. If the application has closed its database
  by the time the command ends, the outcome is not stored, and the next retry finds the command in
  the command inbox. The `WARN` of the first `close()` still begins with
  `SagaCompensationRetrySweeper thread did not stop within 30000ms`, that of a later one names the
  time it has waited, and the rest of the line is worded differently.
- **A `close()` of a compensation retry sweeper waits for a compensation command that has closed the
  sweeper itself**, for 30 seconds at most, where `1.1.0` returns at once. The sweeper's own lease is
  given back when that command has returned. A `start()` from another thread waits for that `close()`.
  A `start()` on the sweeper's own thread throws an `IllegalStateException` while another thread
  closes the sweeper.
- **A dead-letter retry runner whose `close()` gave up waiting reads alive while its thread runs.**
  `isRunning()` answers `true` and the health entry `UP` until the replayed command has returned, as
  for the outbox relay; `1.1.0` reads `DOWN` at once. Between the end of the thread and the next
  `close()` the entry reads `DOWN`.
- **A dead-letter retry runner that hangs in a replayed command holds a second `close()` for a second
  only.** The 30 seconds count from the first `close()`: another one waits for what is left of them,
  but for one second at least. In `1.1.0` each `close()` waits 30 seconds, so a container that stops
  the runner and then destroys the bean takes 60. The entry of a command that ends between those two
  times is removed by `1.1.0`. Here the application may have closed its database by then, and the
  entry is replayed again: the command inbox answers a replay with an idempotency key, and a command
  without one, which only `UnkeyedReplay.AUTOMATIC` replays on the schedule, runs twice. The `WARN`
  of the first `close()` still begins with `DeadLetterRetryRunner poll thread did not stop within
  30000ms`, that of a later one names the time it has waited, and the rest of the line is worded
  differently.
- **A `close()` of a dead-letter retry runner waits for a replayed command that has closed the runner
  itself**, for 30 seconds at most, where `1.1.0` returns at once. The lease is given back when that
  command has returned. A `start()` from another thread waits for that `close()`. A `start()` on the
  runner's own thread throws an `IllegalStateException` while another thread closes the runner.
- **An outbox relay that hangs in a publish or a store call holds a second `close()` for a second
  only.** The 30 seconds count from the first `close()`: another one waits for what is left of them,
  but for one second at least. In `1.1.0` each `close()` waits 30 seconds, so a container that stops
  the relay and then destroys the bean takes 60. A batch that ends between those two times is stored
  by `1.1.0`. Here the application may have closed its database by then, and the messages the
  transport took are sent again after the claim lease. The `WARN` of the first `close()` still begins
  with `OutboxPoller poll thread did not stop within 30000ms`, that of a later one names the time it
  has waited, and the rest of the line is worded differently.
- **An outbox relay that is closed from inside a publish or a store call and started again begins to
  work once that call has returned and the batch is stored**, where `1.1.0` runs both threads side by
  side. If the call hangs, the restarted relay delivers nothing, and a `WARN` says so after 30
  seconds.
- **A `close()` of an outbox relay waits for a publish or a store call that has closed the relay
  itself**, for 30 seconds at most, where `1.1.0` returns at once. A `start()` from
  another thread waits for that `close()`. A `start()` on the relay's own thread throws an
  `IllegalStateException` while another thread closes the relay.
- **A retention sweeper whose `close()` gave up waiting stays started.** `close()` waits up to 30
  seconds for a sweep in flight. When the sweep outlasts that, or the closing thread is interrupted,
  `isStarted()` and the health entry say that the sweeper is started, and `start()` throws an
  `IllegalStateException` until the sweep has ended and `close()` was called again. Between the end
  of that sweep and that `close()` the health entry reads `DOWN`. The 30 seconds count from the first
  `close()`: another one waits for what is left of them, but for one second at least. `1.1.0` reads
  as stopped and lets a second sweep start beside the first.
- **`isStarted()` of a retention sweeper stays `true` until a `close()` from another thread has seen
  the sweep end**, where `1.1.0` answers `false` as soon as `close()` is called. After a `close()`
  from inside the sweep it answers `false` at once, as in `1.1.0`.
- **A second `close()` of a retention sweeper waits for the sweep in flight as the first one does**,
  where `1.1.0` returns at once.
- **A retention sweeper that is closed from inside its own sweep and started again begins to sweep
  once that sweep has ended**, where `1.1.0` runs both side by side.
- **A `close()` of a retention sweeper waits for a sweep that has closed the sweeper itself.** When
  the sweep goes on after its own `close()`, a `close()` from another thread returns once it has
  ended, or gives up with a `WARN`, where `1.1.0` returns at once. The 30 seconds count from the
  sweep's own `close()`, so a `close()` that comes later than that gives up after one second. A
  `start()` that meets such a waiting `close()` waits for it.
- **A catch-up that finds that its processor and its offset store disagree ends `run()` with an
  exception.** `ContinuousProjectionRunner.run()` throws the `ProjectionCheckpointDivergedException`
  at the second rejection at one checkpoint, where `1.1.0` goes live after the first and returns in
  `ERROR`. A projection that is live by then returns in `ERROR` as in `1.1.0`. State, `lastError`
  and health entry are the same. Under `MultiProjectionRunner` the exception is one more `ERROR`
  line.
- **A scheduled projection waits after a failed batch as a projection that catches up does**: 2, 4,
  8 … times the initial backoff, up to 60 times of it, without jitter. Failed reads and saves keep
  their waits.
- **A scheduled projection keeps its lease from fire to fire.** While it leads it looks at the lease
  it holds, and asks for one only without it. The `INFO` line of a standby comes once for each time
  it stands by, not at every fire.
- **`batchesProcessedLastFire` counts every batch of the fire**, also those before a failure that
  the fire has recovered from.
- **The status of a scheduled projection says that it works on its fire while it waits in it.** A
  wait for a held checkpoint row, or for the next try of a failed epoch stamp, reads `RUNNING` with
  the failure in `lastError`, where `1.1.0` reads `SLEEPING`, and has no `lastError` for a failed
  stamp.
  After a stop and a new start the state is `PENDING` until the projection's thread runs, where
  `1.1.0` still reads the `STOPPED` or `ERROR` of the run before.
- **A scheduled projection whose processor and offset store disagree halts within one fire**, at the
  second rejection at one checkpoint. `1.1.0` halts at the second fire.
- **Another failure between two reads of an unreadable event starts the count to the halt again**
  for a scheduled projection, as for a continuous one.
- **For a scheduled projection and the catch-up of a continuous one, a change of the checkpoint also
  starts the count of unreadable pages in a row again.** `1.1.0` counts on when another process
  moves the checkpoint between two reads.
- **A catch-up waits a moment after a rejected commit and reads the batch again.** It stays
  `CATCHING_UP`, where `1.1.0` goes live and reads on there.
- **The count of a batch's failures goes on when a commit of the batch is rejected in between**, so
  the bound of the retries ends it after as many failures as without the rejection. A batch that
  begins at another event starts at none.
- **A projection that catches up logs that a failure is over**, as a live one does: one `INFO` line
  `recovered after … consecutive failure(s)`, where `1.1.0` logs none.
- **The `INFO` line after a failed stamp of the lease's epoch does not speak of a lost lease.** It
  says `stamps the checkpoint row again in … ms` instead of `lost leadership`.
- **The `ERROR` line of a failed read in a catch-up says "failed to read the event store"** without
  "during catch-up", and the `WARN` of a failed stamp ends in "trying again" instead of "standing by
  and retrying".
- **A continuous projection logs a failed batch in the same words while it catches up and while it
  is live.** The lines of a live batch say `retrying from checkpoint`, `skipping batch` and `Error
  processing batch` where `1.1.0` writes `in live mode … will retry the batch`, `skipping live
  batch` and `Error processing live batch`. A live batch that halts the projection logs its last
  failure with the stack trace before the `ERROR` line. Check log searches and alerts for the words
  of `1.1.0`.
- **Log lines of a scheduled projection.** `ScheduledProjectionRunner` logs a failed batch in the
  words of a projection that catches up: "not advancing, retrying from checkpoint" instead of "not
  advancing, retrying the tick", "Events will be re-processed" instead of "HALT error", "skipping
  batch" instead of "SKIP of the batch", and "halted after 50 consecutive failures" without "of the
  same chunk". After a checkpoint that could not be saved it says "re-reading from the checkpoint"
  instead of "the next tick re-reads from the checkpoint", and names the wait before the next try.
  The strategy stands before the name of the projection: "DLQ: Projection '…' dead-letter WRITE
  failed (attempt 1/50)" instead of "Projection '…' DLQ dead-letter WRITE failed", and in the same
  way "DLQ: Projection '…' POISON error" and "DLQ: Projection '…' TRANSIENT error". The last try
  before a halt has a `WARN` with the stack trace too, and so has a checkpoint that could not be
  moved past a skipped or dead-lettered batch. A failed try is one line, which names the backoff,
  without the `ERROR` line "drain failed" of `1.1.0`. A failed read says "failed to read the event
  store", and a failure that is over "recovered after 3 consecutive failure(s)" instead of "drain
  recovered after 3 failed attempt(s)". Adapt an alert on the old text.

## [1.1.1] — 2027-01-01

Fixes for instances that share their work under a lease, and for the replay of dead letters. An
upgrade from `1.1.0` needs no change to the code, the configuration or the database. **Look at this
if you run a continuous projection with a leadership:** under `SKIP` or `DLQ`, `1.1.0` can move the
checkpoint past events the projection has not applied. It takes a read, or a custom subscription,
that outlasts the close after a lost lease, and the same instance leading again. Where the log has
`SKIP:` or `DLQ:` lines right after a lost leadership, compare the read model with the events, and
rebuild the projection if it misses any.

### Fixed

- **A lease that PostgreSQL grants or renews late is not taken for a live one.** When the answer to an
  acquire or a renew is under way for longer than the lease lives, another instance can have the lease
  by then. `1.1.0` reports the old lease as held, or puts it in place of a newer one of the same
  instance, until the next renew. The time of a lease counts from the request, and a lease that is
  answered too late, or after a resign of its name, is given back. Checks in the database keep
  a second instance from applying the same work twice, in `1.1.0` too: the epoch of a projection's
  checkpoint, the compare-and-swap of a saga and the command inbox.
- **A late answer to one renew does not end the lease that another renew has extended.** The
  heartbeat and a runner renew the same lease, side by side. When the answer to one of them takes
  longer than the lease lives, the lease is given back only if this instance neither holds it nor has
  another renew of it under way. Otherwise another instance could take over while this one reads as
  the leader. A renew that has waited for the row in PostgreSQL does not shorten the lease either.
- **A continuous projection does not apply a page it read under an earlier lease.** When a read or a
  custom subscription outlasts the close that follows a lost lease, its page can arrive once the same
  runner leads again. In `1.1.0` the runner takes it for a batch of the new lease: if it fails, `SKIP`
  and `DLQ` move the checkpoint past events that the new lease has not tried, and `HALT` stops the
  projection. The page is abandoned, and its events are read again from the checkpoint.
- **A replay of a dead-lettered command does not apply it twice when it waits past the inbox
  window.** The runner refuses a keyed entry that is older than the retention of the command inbox
  (7 days by default). In `1.1.0` it looks at the age only before the dispatch. When the replay then
  waits, for an interceptor or the lock of the stream, and the sweeper prunes the key meanwhile, a
  command that had been applied runs again. The age is checked again under the lock when the inbox
  has no row: `retry` answers `STALE_REPLAY_BLOCKED`, and the entry stays for an operator. The
  schedule does the same. `force` still replays such an entry.
- **A saga does not run a command twice when it waits past the inbox window.** A saga that goes on
  with its compensation, or replays a forward step, sends the commands again under their keys, and
  the command inbox answers the ones that ran. In `1.1.0` the age of the keys is checked only before
  the first command. When a command then waits and the sweeper prunes its key meanwhile, it runs
  again, a refund for example. The age is checked again for each command the inbox has no row for,
  for the compensation sweeper, the timeout runner, an event and an operator's call. The saga ends
  `FAULTED`, and an operator's call answers `STALE_COMPENSATION_BLOCKED` or `STALE_REDRIVE_BLOCKED`.
  `force` still goes on.
- **A dead-lettered command without an idempotency key is replayed whatever the characters of its
  id.** A command id may have 255 characters, and the key of its replay is the id with a prefix. With
  more than 250 characters outside the Basic Multilingual Plane (emoji, for example) the key is too
  long in `1.1.0`, and each replay fails before the command runs, an operator's too. Such a key is
  shortened and carries the SHA-256 of the id; every key that fits stays as it is.
- **A page that a subscription has read when it is closed is not delivered.** A read can
  outlast the `close()` of a `PollingEventSubscription` or a `PostgresNotificationSubscription`. In
  `1.1.0` its page still goes to the listener, and the offset is saved, while another reader may have
  gone on from the same checkpoint. A paused `PollingEventSubscription` delivers it after the resume.
- **Closing a leased subscription does not end the lease of the one that replaces it in the same
  process.** In `1.1.0` the old one can give the lease back after the new one has taken it: another
  instance then takes over at once, while this one still reads as the leader until the next renew.
  The new one takes the lease once the old one has given it back. This concerns `SubscriptionLease`,
  and with it the saga timeouts and the compensation retry that follow the subscription's lease.

## [1.1.0] — 2026-12-31

On PostgreSQL projections usually follow an append within milliseconds, and they can read and write
the rows of a batch in one call each. A projection, a saga or a subscription can begin at the head
of the stream. With `SKIP` or `DLQ` a projection waits out an outage of the database or the key
store. Fixed are, among other defects of `1.0.0`, waits without an end, decimals that lose digits in
an upcaster, a lost key that reads as an erased one, a compensation that ends at one rejected
command, and outbox entries that fail for want of a RabbitMQ binding. **Before you upgrade,** run
JDK 25.0.3 or later, plan the migration `V002`, and check your upcasters, key store and alerts. A
new saga or `EXTERNAL_EFFECT` projection on a database with history has to say where it begins.

### Upgrading from 1.0.0

An application that adds the repository and changes nothing else compiles against `1.1.0` and runs,
with the exceptions listed here. Read them in this order.

**Before you deploy**

1. **The Maven repository.** `1.1.0` and later are in StreamRune's own Maven repository,
   `https://maven.streamrune.com`; `1.0.0` stays on Maven Central. Add the repository to the build
   beside Maven Central, and to the repository proxy if your company has one:
   [Add StreamRune](docs/guide/getting-started.md#add-streamrune) has the lines for Gradle and Maven.
   Dependabot and Renovate look for versions in the repositories the build names, so neither offers
   `1.1.0` before the repository is in the build.
2. **JDK.** Run JDK 25.0.3 or later, and build native images with a GraalVM based on it. On an
   earlier 25 a subscription can stand still without an error; `1.1.0` logs a `WARN` there.
3. **The database migration `V002`.** It adds the column `start_offset` to `subscription_checkpoint`
   and `readmodel_checkpoint`, on PostgreSQL and SQLite. With schema auto-initialization (the
   default) the first instance of `1.1.0` applies it. With it off, apply it before you start
   `1.1.0`, for the event store and for the read models, through the Flyway run that applied `V001`,
   with the jars of `1.1.0` on the class path of that run. Do not run the script by hand beside a
   Flyway history table; the guide has the way out if you did. The entry *The migration `V002`*
   under Added has the details. `1.0.0` runs on the migrated database, so a rolling deployment needs
   no downtime. On PostgreSQL the migration waits for the open projection batches and pauses the
   projections of all instances until it is done, for 10 s at most, or for the `lock_timeout` of the
   role when that is shorter: start the first instance of `1.1.0` when no long batch is open. A
   start that does not get a table in that time fails with SQLSTATE `55P03` and leaves that table as
   it was. The other table may be migrated already, because each has its own script. Start again:
   the next start applies what is missing. The health output of a running `1.0.0` instance waits
   with the projections (`/actuator/health`, `/q/health`, `/health`), so a probe on it with a shorter
   timeout fails for that time; commands are not held up. A run that stops after the script and before
   Flyway records it is repeated the same way.
4. **One more connection per instance on PostgreSQL.** Each instance opens a `LISTEN` connection
   (`streamrune-events-listen`): count it in `max_connections`. Behind a pooler in transaction or
   statement mode set `streamrune.subscription.listen-notify.enabled=false`.
5. **Quarkus.** `streamrune-quarkus` asks for Quarkus 3.40.2.1, a security release. Import the
   Quarkus BOM with `enforcedPlatform` (Gradle) or `dependencyManagement` (Maven) and raise it to
   3.40.2.1; a plain Gradle `platform` of an older patch gives a mix of two Quarkus versions.
   Micronaut and Spring Boot are the versions of `1.0.0`; on Micronaut the same holds for a plain
   `platform` older than micronaut-core 5.2.27.
6. **A Quarkus native image** that takes Flyway from the BOM does not start on `1.0.0` and starts on
   `1.1.0`. If your application has
   [the metadata file](streamrune-integration/streamrune-quarkus/README.md#native-image-on-100) that
   works around it, remove its two entries.
7. **An `EventUpcaster` receives a decimal number as a `BigDecimal`**, where `1.0.0` hands it a
   `Double`. Before you deploy, search every upcaster for `(Double)`, `(double)`,
   `instanceof Double`, `case Double` and `equals` with a `double`. A cast fails when an old event
   is read; the others turn false **without an error**. The entry *An event read through an upcaster
   keeps its values* under Fixed shows what to write instead.
8. **An encryption key that is missing without a record of its erasure stops the reader**, where
   `1.0.0` reads the value as `[REDACTED]`. Every subject erased through `deleteKey` or
   `ForgetSubjectService` has that record and reads `[REDACTED]`. If you ever deleted key rows, key
   files or Vault keys by hand, or restored a key store without them, run
   `ForgetSubjectService.forget` for those subjects before you deploy, also for one you have
   forgotten and reinstated since. Otherwise the projections and sagas that read their events wait,
   and a command on such an aggregate is dead-lettered: its replays count no attempt, only in
   `streamrune.dlq.not_counted`. Five such failures in a row open the circuit breaker of the command
   bus for every aggregate. The same holds for Vault with a `ForgottenSubjectStore` that does not
   survive a restart, and for a Vault key whose deletion landed after a `reinstate`. While keys are
   missing that you can bring back, stop the application: it creates new keys in their place. A test
   with an `InMemoryCryptoEngine` per application context over one database needs one engine for all
   of them. See *A lost key is not an erased one* under Fixed.
   **Change your alerts for a lost key store:** with the engines of StreamRune,
   `streamrune.crypto.keystore_systemic_failure` and a spike of `streamrune.crypto.subject_redacted`
   do not report one, as they do in `1.0.0`; they report erased subjects only. Alert on
   `streamrune.subscriptions.lag`, on projections and subscriptions that stay `DEGRADED`, and on
   `streamrune.dlq.not_counted` with the reason `outage` or `circuit_open`.
   `streamrune.projections.failed` is not enough: the read of an event fails before its projection
   runs, and is not counted there.
9. **RabbitMQ outbox entries wait for a missing binding.** `1.0.0` marks an unroutable message
   `FAILED` after 10 attempts. An alert on `FAILED` entries does not see it, and it cannot be
   skipped; the health component `outbox-relay` reads `DEGRADED`. With several replicas only the one
   that failed the entry last may read so: alert on any of them. If you publish to a headers
   exchange and some event types have no queue, give the exchange an alternate exchange before you
   upgrade, or the entries of these types wait and block their streams.
10. **A projection whose name the configuration puts in quotes or brackets is switched off when the
    configuration says so.** On Quarkus `1.0.0` accepts
    `streamrune.projections."orders.v2".enabled=false`, the form a YAML file gives the key, and on
    Spring Boot `streamrune.projections[orders.v2].enabled=false`, and reads neither: the projection
    runs. The same holds for a name without a dot, `"order-totals"` or `[order_totals]`. Such a
    projection stops with this version, and an `error-strategy` written in this form takes effect.
    Look for every key under `streamrune.projections` with a name in quotes or brackets before you
    upgrade, and remove those you do not mean.

**What can stop the application from compiling or starting**

A build that turns deprecation warnings into errors (`-Xlint:deprecation -Werror`) stops at each use
of what *Deprecated* lists, among it the facade's projection methods, `HybridEventSubscription` and
`PollingProjectionRunner`, which the guides of `1.0.0` show.

11. **A subclass of `BaseProjection`, or an implementation of `ProjectionRepository`, with a method
    named `saveAll`, `findAllById`, `deleteAllById`, `loadRows`, `loadMore` or `writeRows`**
    overrides the new method of that name or does not compile. Rename it.
12. **An `EXTERNAL_EFFECT` projection without a row in the checkpoint table**, on a database whose
    oldest event was recorded more than an hour before the application started: with the Spring
    Boot, Quarkus and Micronaut integrations the application does not start. That is a new
    projection, a scheduled one that has not fired, or one that failed at every attempt on `1.0.0`
    without a lease. Before you upgrade, look for its name in `projection_name` of the table it
    commits to: `readmodel_checkpoint` for one in a read-model store, otherwise
    `subscription_checkpoint`. A row at `0` counts as begun. Without a row, set
    `streamrune.projections.<name>.start-at` to `beginning` or `head`; that needs no new build.
13. **A saga whose subscription has no row in `subscription_checkpoint`**, on such a database, or on
    one whose first event this application cannot read: the subscription delivers nothing and reads
    `DOWN`. State `startAt(StartPosition.BEGINNING)` or `HEAD` on its builder. A saga with a row is
    not affected.
14. **`@ProjectionConfig.batchSize()` and `fetchSize()` take effect.** `1.0.0` ignores them. If your
    annotations set one, check the value: the batch is the unit of a commit and of `SKIP` and `DLQ`.
    A size below 1, or a batch size above a stated fetch size, refuses the start.
15. **Quarkus: `start()` on an injected runner throws**, and `reset(name)` on one does while the
    runner is started. Remove the `start()` call; call `stop()` before a `reset` and `start()`
    after.
16. **`MultiProjectionRunner` and `ScheduledProjectionRunner` refuse a batch or fetch size below 1
    in `build()`.** So does `PostgresEventStore.Builder` an outbox store, a command inbox or an
    event audit store over another database or schema than its own; and `SagaDeadLetterReplayer`
    another `SagaStore` than its runner's: two stores built over two `DataSource` objects of one
    database count as two. Pass it the store object its `SagaRunner` was built with.
17. **An id with half of a surrogate pair is refused** by the id types and by the read-model
    repositories. Data `1.0.0` stored under such an id is found under the id with `?` in its place.
18. **Commands with `@RequireRole` or `@RequirePermission`** refuse the start in two more cases:
    - The command inherits two different annotations of one kind from two types at the same
      distance, such as two interfaces, and an `AnnotationAuthorizationInterceptor` enforces them.
      Declare the annotation on the command itself.
    - The command implements a registered interface that is not sealed, and no
      `AnnotationAuthorizationInterceptor` is among the bus's interceptors. `1.0.0` executes it for
      every caller. Provide a `UserRoleResolver` bean, register the interceptor, or remove the
      annotations. If your own `CommandTypeRegistry` names such a command and does not list it in
      `registeredTypes()`, the application starts and each dispatch of the command is refused.
19. **Smaller refusals.** A record pattern over `SubscriptionHealth` needs the two new components,
    `startOffset` and `reason`. A `switch` over `RetryOutcome` needs a `default` branch, as over
    every public enum that may gain constants (README, *API stability*): the new constant is
    `NOT_COUNTED`. `RetryPolicy` and `DeadLetterRetryPolicy` refuse a backoff multiplier of `NaN` or
    infinity. `StreamRune.startProjections()` throws when the projections run already or the facade
    is closed.
20. **An `EventUpcaster` for an event type the registry does not know, or with a `currentVersion()`
    below 1**, refuses the start.
21. **The outbox relay asks for a claim lease at least 1 second above the publisher's in-flight
    horizon**, and `HttpOutboxPublisher`'s horizon is 12 seconds, not 10. With a shorter lease
    `build()` refuses the start. The Kafka horizon grows for a producer without
    `delivery.timeout.ms` whose `linger.ms + request.timeout.ms` is above 120 seconds. The default
    lease of 4 minutes fits every shipped publisher at its defaults.
22. **Beans and settings the integrations cannot use refuse the start**, where `1.0.0` starts and
    ignores them. Look for: on Quarkus, two beans of `CommandInbox`, `SnapshotPolicy`,
    `DeadLetterQueue` or `StreamRuneMetrics` with none a selected `@Alternative`; on Spring Boot
    with a `DeadLetterQueue`, several `CommandBus` beans with none `@Primary`; on Micronaut, a
    `CONTINUOUS` or `SCHEDULED` projection and an `EventStore` without an `OffsetStore`; on all
    three, `streamrune.subscription.health.lag-threshold` below 1 where nothing reads the
    subscription health, and `streamrune.sse.keep-alive-interval` above zero and below `1ms` while
    `streamrune.sse.enabled` is `true`. See *Two beans of one type* and the entries after it under
    Fixed.
23. **A Vault address, and `@Encrypted` without an engine.** Refused is a Vault address that is not
    an absolute `http://` or `https://` one with a host; `1.0.0` fails at the first request. An
    address with user info (`http://user:password@vault:8200`) is refused too: `1.0.0` accepts it
    and ignores the user info, so remove it. A Vault token with a space or a character outside ASCII
    inside it fails every operation. And, without a crypto engine, an event, command or state type
    that reaches an `@Encrypted` component only through a wildcard, a type variable or an array of a
    generic type; `1.0.0` stores that component in the clear.

**What behaves differently once it runs**

Read items 29, 30, 33, 34 and 37 before you deploy: each can need a change of your application or
its configuration.

24. **Projections follow within milliseconds** on PostgreSQL, woken by `NOTIFY`; the polling
    interval is the fallback.
25. **`DLQ` dead-letters a batch at once when the database refuses a row** (a violated constraint, a
    value too long) **or JSON does not bind,** where `1.0.0` retries 50 times. A unique or
    foreign-key violation caused by a race is dead-lettered too: replay it, or answer `TRANSIENT`
    for `23505` and `23503` in a `ProjectionErrorClassifier`.
26. **`SKIP` retries a transient failure**, up to 50 times and about 45 minutes, before it skips.
    During an outage of the database or the key store `SKIP` and `DLQ` retry without a limit, so an
    outage shows as lag and a `DEGRADED` entry, not as skipped or dead-lettered batches. Alert on
    the new counter `streamrune.projections.skipped`, and on a rate of
    `streamrune.projections.failed`, which counts attempts, that stays above zero.
27. **Alerts on log text.** The retry WARN of `DLQ` reads "not advancing, retrying from checkpoint"
    or "not advancing, retrying the tick" where `1.0.0` logs "not dead-lettering". During an outage
    it says how many of the attempts are not counted. **Alerts on `streamrune.dlq.exhausted`.** An
    outage, a veto and an open circuit exhaust no dead-lettered command: alert on a rate of the new
    counter `streamrune.dlq.not_counted` that stays above zero too, and read *A dead-letter replay
    counts when the command itself failed* under Changed.
28. **A denied request is answered with `403`**, not the web framework's `500`, unless a handler of
    the application matches. `streamrune.web.authorization-exception-mapping.enabled=false` keeps
    the old answer.
29. **The health check answers during an outage,** where `1.0.0` can throw and answer `500`: a
    subscription whose store does not answer reads `DEGRADED`. The output also has more in it: the
    block `relay.event-notify-listen`, and `begun`, `startOffset` and, for a degraded one, `reason`
    in each subscription's and projection's details. Adapt a check or a dashboard that compares the
    whole output. Give a readiness probe that reads it a timeout of 10 seconds: the guide of `1.0.0`
    sets none, and the default of Kubernetes is 1 second.
30. **Micronaut stops on `ShutdownEvent`.** An application that closes its own subscriptions in a
    `@PreDestroy` method or with `@Bean(preDestroy = "close")` moves that to an
    `ApplicationEventListener<ShutdownEvent>`: both now run after the command bus and the leadership
    are closed.
31. **A saga subscription that was stuck on state no store can hold goes on** after the upgrade and
    quarantines the event. Read *Saga state no store can hold* under Fixed before you replay it: the
    command inbox's retention decides whether its commands can run twice.
32. **Tests on the in-memory stores are stricter.** `InMemoryEventStore`, `InMemoryDeadLetterQueue`
    and `InMemoryProjectionRepository` refuse or change what PostgreSQL refuses or changes, so a
    test that passed on a value production does not store fails now. `InMemoryOutboxStore.save`
    stores every entry `PENDING` without attempts, as the databases do: a test that relies on an
    entry saved in another state, or with a retry time, fails now. Claim the entry with
    `loadPending` and mark it with `markFailed`, `markDelivered` or `markRetry`.
33. **A RabbitMQ outbox payload above 16 MiB counts toward `FAILED`.** If your broker accepts more
    (RabbitMQ 3.13 and earlier do by default), set `maxMessageSize(...)`. To have the publisher open
    a new channel after the broker closed one, build it with `connection(...)` in place of
    `channel(...)`, and set `ConnectionFactory.setChannelRpcTimeout`: opening a channel waits for
    the broker that long.
34. **An HTTP receiver has 12 seconds for its whole response.** `1.0.0` waits 10 seconds for the
    headers and any time for the body. An entry whose response takes longer is not marked delivered:
    it is sent again after every claim lease. Let the receiver answer first and work afterwards.
35. **An outage behind a gateway shows elsewhere.** An entry answered with `502` or `504` keeps its
    claim until the lease ends, 4 minutes by default, where `1.0.0` retries within a minute. It
    counts in `streamrune.outbox.in_flight`, not in `streamrune.outbox.pending`: alert on both.
36. **`isKeyAvailable` of the AWS KMS engine throws** `CryptoOperationException` while the shared
    key is disabled or pending deletion, where `1.0.0` answers `false`. `CachedCryptoEngine` asks
    the engine on every call and never answers from its cached values.
37. **On Spring Boot a replayed dead letter passes through the application's `@Primary`
    `CommandBus`.** A decorator that checks a tenant or counts commands sees it. The replay runs on
    the runner's thread, without the web request: a decorator that reads the request or the
    `SecurityContextHolder` fails it, and a failure of the decorator counts as an attempt (see *A
    dead-letter replay counts when the command itself failed* under Changed). A decorator hands a
    replayed command on with the key it received: one that changes the key, to add a tenant for
    example, has the command run a second time when a client's retry has completed it. Where the
    auto-configured bus deduplicates and the decorator's `supportsIdempotentExecution()` answers
    `false`, the default, the replay goes to the auto-configured bus, as in `1.0.0`, and the start
    logs a `WARN` that names the decorator: extend `ForwardingCommandBus`, or forward
    `supportsIdempotentExecution()`, `sagaFenceStorageIdentity()` and `execute(command, key)`. To
    keep every replay on the auto-configured bus, declare a `DeadLetterRetryRunner` bean of your own
    built with it.

**If you implement an interface of the framework**

38. An `OffsetStore` that wraps another one forwards `beginAt`, `startOffset` and `discard`. A
    `StreamRuneMetrics` of your own overrides `recordProjectionSkipped` to keep that count. The
    contract suites of `1.0.0` ask nothing new of a store of your own; the new cases are in suites
    of their own (*Contract suites for values and failures* under Added). A decorator around the
    `AppendSignal` bean forwards `minWakeInterval`: with the default of 10 ms in its place every
    `NOTIFY` wakes every loop at that pace. A `SagaStore` that wraps another one returns the
    `storageIdentity()` of the wrapped one, or `SagaDeadLetterReplayer` refuses to be built with it
    beside a runner over the wrapped store. A `SagaDeadLetterStore` overrides `findNullSagaEntry`
    with an indexed look-up: the saga runner calls it while it delivers a page with an event it
    cannot route, and the default reads the whole table.
39. A class that overrides or calls a bean method of an integration: the methods that produce the
    `AppendSignal`, on Spring Boot also `streamRuneDeadLetterRetryRunner`, take other parameters,
    and `asyncCommandBus` is gone. They are wiring, not API.

**After every instance runs `1.1.0`**

40. Only then deploy a new saga, a new `EXTERNAL_EFFECT` projection or a stated `HEAD`, and do not
    reset a checkpoint from a `1.0.0` instance in between: `1.0.0` knows no start, and an instance
    of it that takes the lease handles the whole history. See
    [Upgrading from 1.0.0](docs/guide/advanced/start-positions.md#upgrading-from-100).

### Added

- **Push delivery on PostgreSQL in the integrations.** The Spring Boot, Quarkus and Micronaut
  integrations wake the projection runners, the saga subscriptions, the outbox relay and the
  Server-Sent Events feed on the event store's `NOTIFY`, instead of leaving them to their next poll
  (`streamrune.polling-interval`, `5s`), which stays the safety net: a loop that has been idle for
  250 ms reads within milliseconds of an append, any other once 250 ms have passed since its last
  read (measured at the default: median 10–18 ms with appends 2 s apart, 10–126 ms at 50 to 200
  appends/s, 99th percentile up to 266 ms). Their `AppendSignal` bean on PostgreSQL is the new
  `PostgresAppendSignal`, which holds one `LISTEN` connection per application instance, from a pool
  of one opened from the `DataSource`'s settings (session `streamrune-events-listen`), however many
  subscriptions it wakes. A wake-up ends a poll loop's idle wait and nothing else, so a standby for
  a single-active-consumer lease reads nothing it does not lead. The listener reconnects with
  backoff and, once its `LISTEN` takes effect again, wakes every loop once. The relay health
  component `event-notify-listen` reports it
  (`BackgroundRelayHealthContributor.registerPushListener`, `PushListenerAware`).
  `streamrune.subscription.listen-notify.enabled=false` (default `true`) turns it off, behind
  PgBouncer in transaction or statement mode for example; SQLite is unchanged. See
  [Push delivery](docs/guide/production.md#push-delivery-listennotify).
- **`streamrune.subscription.listen-notify.min-interval`** (default `250ms`): the shortest time a
  woken loop leaves between the end of a read and the next read a `NOTIFY` brings forward. Every
  notification wakes every waiting loop of an instance, so this bounds the reads push delivery costs
  and sets how late a busy loop reads; the guide lists the measured statements per second for
  several values (`PostgresAppendSignal.Builder.minWakeInterval`). A loop reads it from the new
  default method `AppendSignal.minWakeInterval()`: 10 ms unless a signal answers something else.
- **A warning on a JDK 25 before 25.0.3.** There a virtual thread can wake late from a timed wait
  (JDK-8370887), so a subscription can stand still without an error and an instance can lose its
  leases. StreamRune starts and logs one `WARN` line, when a command bus is built and when an
  integration starts, in a native image too. Run JDK 25.0.3 or later, and build native images with a
  GraalVM based on it. This applies to `1.0.0` as well, which logs no warning. See
  [Supported JVMs](docs/guide/production.md#supported-jvms).
- **`@ProjectionConfig(invalidatesQueryCache = true)`.** The Spring Boot, Quarkus and Micronaut
  integrations register such a projection inside a `CacheAwareProjection` over the application's
  `CacheInvalidator` bean, in every mode (`CONTINUOUS`, `SCHEDULED`, `INLINE`), so with
  `streamrune.query-cache.enabled=true` the answers of a query whose `@Cacheable.invalidateOn` names
  one of its events are evicted after each committed batch, on the application instance that
  processed the batch (other instances keep their cached answers until the TTL). The projection
  keeps its name, delivery mode, error strategy and read-model store. Without a `CacheInvalidator`
  bean it runs without eviction and the start logs one `INFO` line. The default is `false`; a
  `CacheAwareProjection` bean is not discovered. See
  [Query cache](docs/guide/advanced/query-cache.md#framework-integration).
- **Quarkus 4.** The tests of `streamrune-quarkus` run on Quarkus 4.0.2.1 as well as on 3.40.2.1, on
  the JVM. One artifact serves both: it is compiled against 3.40.2.1 and its POM asks for that
  version. An application on Quarkus 4 imports the BOM of 4.0.2.1 or later; one that stays on 3.40
  finds its part in the entry *Quarkus 3.40.2.1* under Changed. A native image on Quarkus 4 needs
  GraalVM or Mandrel 25.0.4 or later. See
  [Supported versions](docs/guide/frameworks.md#supported-versions).
- **Micronaut 5.3.** The tests of `streamrune-micronaut` run on micronaut-core 5.3.3 as well as on
  5.2.27. The module is compiled against 5.2.27 and its POM asks for that version. An application
  whose BOM brings a later 5.2 patch keeps that patch. With an older one, a plain Gradle `platform`
  gives a mix of two patch versions: raise the BOM, or import it with `enforcedPlatform`. One on 5.3
  imports `io.micronaut:micronaut-core-bom` to have all core modules at one version. See
  [Supported versions](docs/guide/frameworks.md#supported-versions).
- **Bulk methods on `ProjectionRepository`.** `findAllById`, `saveAll` and `deleteAllById` read,
  save and delete the read models of many ids in one call, and `BaseProjection` has a helper for
  each that uses the batch's transaction as `save` does. They are `default` methods that call
  `findById`, `save` and `delete` once per row in ascending id order, so an existing implementation
  or decorator compiles and stays correct. `JdbcProjectionRepository` overrides them with
  one statement per 1,000 rows, or per 8 MB of ids and JSON in a `saveAll`; a write is one
  transaction that locks its rows in ascending id order. `SqliteProjectionRepository` reads with
  one statement, and a write runs the statements of the single-row calls in one transaction with one
  commit; `InMemoryProjectionRepository` applies a call as a whole. An `@Encrypted` component costs
  one call of the crypto engine per value, as in `save`. A `saveAll` adds one to a row's `version`,
  however many events the saved value takes in: `version` counts saves, not events. In a
  `BaseProjection` subclass, a method of its own named `saveAll(Map)`,
  `findAllById(Collection, Class)` or `deleteAllById(Collection)`, whatever its type arguments,
  either overrides the new one or does not compile: rename it. The same holds for an implementation
  of `ProjectionRepository`, with the projection name as the first parameter. The three methods
  refuse an id with an unpaired surrogate. `ProjectionRepositoryBulkContract` in `streamrune-test`
  is the suite of the three methods. See
  [The `Projection` interface](docs/guide/concepts.md#the-projection-interface).
- **`ReadModelRows`.** A `BaseProjection` can load the rows of a batch with `loadRows(ids, type)`,
  apply the events to them in memory and write the result with `writeRows(rows)`: one
  `findAllById`, one `saveAll` and one `deleteAllById` per batch. `loadMore(rows, ids)` adds rows
  that only the first ones reveal. `get` of an id that was not loaded throws instead of reading one
  row, and so does a second `writeRows` of the same rows. A projection that calls `findById`, `save`
  and `delete` per event needs no change. In a `BaseProjection` subclass, a method of its own named
  `loadRows(Collection, Class)`, `loadMore(ReadModelRows, Collection)` or
  `writeRows(ReadModelRows)` either overrides the new one or does not compile: rename it. See
  [Read-model stores](docs/guide/read-model-stores.md#reading-and-writing-a-batch-at-once).
- **A checkpoint records where its projection began.** The new column `start_offset` of
  `subscription_checkpoint` and `readmodel_checkpoint` holds the offset the projection or
  subscription started after. `OffsetStore` has three new methods over it: `beginAt(name, start)`
  records a start and moves the checkpoint there, once for a name that has never begun and for one
  of several concurrent callers; `startOffset(name)` reads it; `discard(name)` deletes the
  checkpoint, for a projection that is stopped on every instance. `reset` records `0`. The
  PostgreSQL, SQLite and in-memory stores implement them. They are default methods, so a store
  written against `1.0.0` compiles and works as it is: `beginAt` and `discard` throw
  `UnsupportedOperationException` there and `startOffset` is empty. `StartPosition` names the two
  places a start can stand for, the beginning and the head of the stream.
  `OffsetStoreStartContract` in `streamrune-test` is the contract suite of the three methods;
  `OffsetStoreContract` is unchanged.
- **`EventStoreUpcastingContract`** in `streamrune-test`: the contract suite of what an `EventStore`
  hands to an `EventUpcaster` and binds after it. Run it on a store of your own beside
  `EventStoreContract`, whose cases it leaves unchanged.
  **`EventPayloadAssertions.assertUpcastBinds`** takes the stored payload as JSON text too, so a
  test hands an upcaster the value types of production.
- **`startAt(StartPosition)` for sagas and event subscriptions.** The builders of
  `PollingEventSubscription`, `HybridEventSubscription`, `PostgresNotificationSubscription` and
  `StreamEventSubscription` take the position a subscription begins at when it has never run: `HEAD`
  delivers only events appended from then on, `BEGINNING` every stored event. The start is recorded
  once, before the first read, and holds across restarts and instances; `awaitBegun(Duration)` waits
  for it and returns an `AwaitedStart`: begun, with the offset; running without a recorded start;
  not yet begun; or ended. A subscription that has begun goes on from its checkpoint, and one
  configured with `HEAD` whose checkpoint has no recorded start logs a `WARN` at each start.
  `InMemoryEventSubscription` takes the position as a constructor argument. Finish the rollout from
  `1.0.0` on every instance before you configure `HEAD`, and do not reset a checkpoint from a
  `1.0.0` instance in between. See
  [Where a saga, a subscription or a projection starts](docs/guide/advanced/start-positions.md).
- **`startAt(StartPosition)` for projections, and `ProjectionOptions`.** A registration takes its
  optional settings as one immutable `ProjectionOptions`: `startAt(StartPosition)` and
  `batching(ProjectionBatching)`. `MultiProjectionRunner.Builder.register`,
  `ScheduledProjectionRunner.Builder.register`, `StreamRune.Builder.registerProjection` and
  `ProjectionRunner.run` have one overload each that takes them; a custom `ProjectionRunner` that
  does not implement it refuses options that state something. The start is recorded in the
  checkpoint the projection commits to, so in `readmodel_checkpoint` for one that lives in a
  read-model store. `awaitBegun(ProjectionName, Duration)` on `ContinuousProjectionRunner`,
  `MultiProjectionRunner` and `ScheduledProjectionRunner` waits for it. A read model that begins at
  `HEAD` does not hold the earlier events, which its runner logs as a `WARN`; a `reset` replays it
  from the first event. See
  [Where a projection starts](docs/guide/concepts.md#where-a-projection-starts).
- **`startAt` in `@ProjectionConfig`.** With the Spring Boot, Quarkus and Micronaut integrations a
  projection states its start in the annotation, as `Start.HEAD` or `Start.BEGINNING`, or with the
  property `streamrune.projections.<name>.start-at` (`head` or `beginning`), which wins over it.
  Another value of the property refuses the start of the application, and so does a start stated for
  an `INLINE` projection, which has no checkpoint. See
  [Where a saga, a subscription or a projection starts](docs/guide/advanced/start-positions.md).
- **`begun` and `startOffset` in the health details** of each subscription and projection, and
  `SubscriptionHealth.startOffset()`. The constructors of `1.0.0` stay; a record pattern over
  `SubscriptionHealth` needs the new components, `startOffset` and `reason`. An entry's `lag` counts
  from its checkpoint, so one that began at the head reports no lag for the events before it.
- **`SubscriptionHealth.reason()`** says why an entry is `DEGRADED`, and is `null` for any other. An
  application that serialises the record itself writes `startOffset` and `reason` too.
- **Contract suites for values and failures.** `streamrune-test` has six new suites beside those of
  `1.0.0`, which ask what they asked: `EventStoreValueContract` (what a stored text and id read back
  as, and which are refused), `OutboxStoreValueContract` (a saved entry starts as a new
  one whatever delivery state it carries, and a payload no store can hold is refused),
  `DeadLetterQueueValueContract` (such a payload of a dead-lettered command is refused),
  `AtomicBatchProcessorFailureContract` (a batch whose updater caught a write failure commits
  nothing, and is classified by that failure), `CryptoKeyStoreSubjectContract` (two subjects
  never share a key) and `CryptoKeyStoreMissingKeyContract` (a key missing without a record of its
  erasure is not an erasure, and one that was forgotten stays erased after a reinstate). A store that
  passes the suites of `1.0.0` still does. Extend the new ones to check the rest. See [Testing](docs/guide/testing.md).
- **Keyed commands on the test kit's `InMemoryCommandBus`.** Its builder takes
  `commandInbox(inbox)`, the `InMemoryCommandInbox` the event store has through
  `withCommandInbox(inbox)`. `execute(command, key)` then answers a repeated key with the recorded
  outcome and refuses a key of another command or stream, as `VirtualThreadCommandBus` does, and a
  `SagaRunner` accepts the bus (its forward fence needs `withSagaStore(sagaStore)` on the event
  store too). The bus is not thread-safe, so build the runner with `parallelism(1)`. Without an inbox
  the call throws `UnsupportedOperationException`, as in `1.0.0`. See
  [Testing a listener that dispatches commands](docs/guide/testing.md#testing-a-listener-that-dispatches-commands).
- **A guide for migrating from Axon Framework:**
  [Migrating from Axon](docs/guide/migrating-from-axon.md).
- **`VaultCryptoEngine.Builder.tokenSupplier(Supplier<String>)`** takes the Vault token from a
  supplier that the engine asks once for every operation, so a token that Vault Agent renews is used
  without a restart. `token(String)` stays. See the
  [module README](streamrune-crypto/streamrune-vault-crypto/README.md#token-renewal).
- **`streamrune.crypto.filesystem.require-existing-store`** for Spring Boot, Quarkus and Micronaut,
  and `FileSystemCryptoEngine.Builder.requireExistingKeyStore(boolean)` for an engine you build
  (both `false` by default), refuse the start when the key directory is missing or holds no key
  store. An application whose key volume is not mounted then writes no keys and no erasures into
  the mount point. Turn it on once the directory holds its first key. See [A key directory without a key store](streamrune-crypto/streamrune-filesystem-crypto/README.md#a-key-directory-without-a-key-store).
- **`streamrune.saga.event_dropped`**, tagged `saga.type`, counts the correlated events a
  `SagaRunner` drops because their saga has no state (`StreamRuneMetrics.recordSagaEventDropped`).
- **The migration `V002`.** The event-store and read-model series of PostgreSQL and SQLite add the
  column `start_offset`, `0` on every row the table holds. Schema auto-initialization applies it at
  the first start. With it off, apply `V002` before you start this version, through the same Flyway
  run that applied `V001`: the location of the series and its history table,
  `flyway_schema_history_streamrune` or `flyway_schema_history_readmodel`. Do not run the script by
  hand on a schema that has the history table: the history stays at version 1, so the startup
  validation refuses the schema (on PostgreSQL the event-store series only), until the next Flyway
  run records it. That run fails on SQLite because the column exists; the guide linked below has the
  way out. Running it by hand is enough only for a schema without the history table. The scripts are
  in this version's jars, which must be on the class path of the Flyway run:
  `db/streamrune-migration/V002__subscription_start_offset.sql` and
  `db/readmodel-migration/V002__readmodel_start_offset.sql` on PostgreSQL,
  `db/sqlite-migration/V002__subscription_start_offset.sql` and
  `db/sqlite-readmodel-migration/V002__readmodel_start_offset.sql` on SQLite. `1.0.0` starts and
  runs on a migrated database, with a warning that the schema is ahead of it. The PostgreSQL scripts
  need no privilege that `V001` did not. The validation on PostgreSQL refuses a `start_offset`
  somebody added by hand with another type, a default or `NOT NULL`, and names the statement that
  repairs it. See
  [Flyway in production](docs/guide/production.md#flyway-in-production).
- **`RabbitMqOutboxPublisher.builder().connection(...)`** takes a connection in place of a channel.
  The publisher opens its own channel, and a new one when the broker closed it, over an exchange
  that does not exist or a message it refuses. A size limit the broker names is kept as long as the
  connection lasts. `channel(...)` stays and recovers from a lost
  connection only. `maxMessageSize(...)` (default 16 MiB) fails a larger entry alone, before it costs
  a channel. See [Message-broker publishers](docs/guide/advanced/outbox.md#message-broker-publishers).
- **The health component `outbox-relay` shows a relay that delivers nothing.** It reads `DEGRADED`
  while its last batch failed on the transport alone, while a publish runs for longer than the
  claim lease, and while the transport keeps refusing one entry and takes others; the detail
  `deliveries` says which. The relay's `WARN` names the entry with the most failures in a row.

### Changed

- **The startup line of the integrations names the aggregate locker**, as
  `Locker: LocalStripedLocker`. The default one locks inside one instance; a `PgAdvisoryLocker` bean
  locks across instances. See
  [The aggregate lock across replicas](docs/guide/production.md#the-aggregate-lock-across-replicas).
- **The bean method `StreamRuneAutoConfiguration.asyncCommandBus` (Spring Boot) is gone.** It is
  never called: the command bus bean is the `AsyncCommandBus` bean.
- **A dead-letter replay counts when the command itself failed.** A replay ended by an open circuit
  breaker, an interceptor's veto, an outage of the store or the key store, or a payload with a field
  or type this release does not know counts no attempt and ends with the new
  `RetryOutcome.NOT_COUNTED`. In `1.0.0` each of them counts, so an outage of about half an hour
  exhausts every entry it meets, and `discardAfterMaxRetries` discards the commands. What you see:
  - Such an entry keeps its attempt count, moves behind the entries that wait and is replayed again
    after its backoff. One `WARN` line per poll names the causes and the command types.
  - Its replays end when the cause is over, when a keyed entry passes
    `streamrune.inbox.retention-max-age` (`streamrune.dlq.awaiting_operator` counts it then), when
    `streamrune.dead-letter.retention-max-age` deletes it, or when an operator discards it. It never
    appears in `streamrune.dlq.exhausted`: alert on a rate of the new counter
    `streamrune.dlq.not_counted` (`command.type`, `reason`) that stays above zero.
  - A failure of the command itself counts, also after an outage, and so does a statement the
    database refuses: a syntax error, a missing table, a trigger's `RAISE`.
  - A `DeadLetterRetryRunner` you build yourself without `inboxRetentionMaxAge` takes the window of
    its bus. When neither has one and the bus has an inbox, the runner logs one `WARN` at its start:
    it can replay a keyed entry after the inbox pruned its key.

  See [What counts as an attempt](docs/guide/advanced/retry-and-resilience.md#what-counts-as-an-attempt).
- **An annotated command that nothing enforces is refused behind an open interface too.** When an
  implementation of a registered interface that is not sealed declares `@RequireRole` or
  `@RequirePermission` and no `AnnotationAuthorizationInterceptor` is in the chain, the build of the
  bus throws the `IllegalStateException` that refuses the start for a sealed or directly registered
  type. A command that your own `CommandTypeRegistry` names without listing it is refused at its
  dispatch: no interceptor and no decider runs, and nothing is stored. `1.0.0` executes the command
  for every caller.
- **A command with two different roles at the same distance refuses the start.** When a command
  inherits two different `@RequireRole`, or two different `@RequirePermission`, from two types at the
  same distance and the interceptor enforces them, the build of the bus names the command and both
  types. In `1.0.0` the order of the `implements` clause decides. Declare the annotation on the
  command itself.
- **`InlineProjectionInterceptor` calls no projection for a command without events.** In `1.0.0` it
  hands each projection an empty batch.
- **`StreamRune.startProjections()` starts the projections once.** A second call while one of them
  runs, and a call after `close()`, throw an `IllegalStateException`. In `1.0.0` the second call runs
  each projection twice in the same instance. A start after `stopProjections()` is allowed.
- **`RetryPolicy` and `DeadLetterRetryPolicy` refuse a backoff multiplier of `NaN` or infinity.**
- **A new `EXTERNAL_EFFECT` projection states where it begins.** One that has no recorded start, no
  checkpoint above 0 and no `startAt(...)` is refused on history, by the rule of the entry *A new
  saga states where it begins*. With the Spring Boot, Quarkus and Micronaut integrations the
  application does not start, and the `SubscriptionStartRefusedException` names the projection, the
  annotation and the property. On a runner you build, the projection processes nothing, logs one
  `ERROR`, stops and reads `DOWN` in the health check. In `1.0.0` it repeats its effects for every
  past event. After the upgrade, one without a row in the checkpoint table counts as new, such as a
  scheduled one that has not fired yet, or one that failed at every attempt on `1.0.0` without a
  lease. One with a row at 0 has begun, because `V002` records its start: it goes on with the first
  event. Add `startAt = Start.HEAD` or `BEGINNING` to its `@ProjectionConfig`, or set the property
  `streamrune.projections.<name>.start-at` to `head` or `beginning`, which needs no new build. On a
  runner you build, add `ProjectionOptions.DEFAULT.startAt(StartPosition.HEAD)` to its registration.
  The other delivery modes begin at the first event, as in `1.0.0`. See
  [Upgrading from 1.0.0](docs/guide/advanced/start-positions.md#upgrading-from-100).
- **A new saga states where it begins.** A subscription of a `SagaRunner` that has no recorded
  start, no checkpoint above 0 and no `startAt(...)` is refused on history: when the oldest stored
  event was recorded more than one hour before the subscription was built, or cannot be read five
  times in a row. It delivers nothing, logs one `ERROR` that names the two positions, stops with a
  `SubscriptionStartRefusedException` in `startRefusal()` and reads `DOWN` in the health check. In
  `1.0.0` it handles the whole history and sends its commands for every past event. Add
  `startAt(StartPosition.HEAD)` or `startAt(StartPosition.BEGINNING)` to a saga that is new. A saga
  that has run before starts as it did, and so does one whose events the application appends while
  it starts, with one `WARN`. Deploy a new saga only when no `1.0.0` instance runs: one that takes
  the lease handles the whole history. A database restored without its checkpoints is refused as
  well; the guide says how to go on
  ([Restarting after a restore](docs/guide/production.md#backup-restore-and-disaster-recovery)).
- **`DLQ` dead-letters a batch at once when the database refuses one of its rows.** The default
  `ProjectionErrorClassifier` calls an `SQLException` of SQLSTATE class `22` (a value too long, out
  of range or malformed), `23` (a violated constraint) or `44` (a view's `WITH CHECK OPTION`)
  `POISON`; in `1.0.0` it is `TRANSIENT`, and the batch is
  dead-lettered after 50 attempts and about 45 minutes. Every other `SQLException` stays
  `TRANSIENT`, as do `2200H` (a sequence at its limit) and `22P07` (a stored composite value whose
  row type was altered). `25P02`, which PostgreSQL answers once a statement of the transaction has
  failed, is judged by that first failure: a refusal the projection caught is `POISON` too, a
  deadlock it caught stays `TRANSIENT`. The SQLite and in-memory read-model repositories report what
  they refuse so that the default calls it `POISON` too. What an application with a `DLQ` projection
  notices:
  - The dead-letter entry and `streamrune.projections.dead_lettered` appear at once, and the
    projection goes on with the next batch.
  - A unique or foreign key violation that a race with another writer caused is dead-lettered as
    well, where a retry could have healed it: replay the entry, or answer `TRANSIENT` for `23505`
    or `23503` in a `ProjectionErrorClassifier`.
  - A read model the `ObjectMapper` cannot write is `POISON` too. The three repositories report it
    with the `ReadModelSerializationException` they throw from `save` and `saveAll`, an
    `EventStoreException`. An `@Encrypted` component whose key store does not answer stays
    `TRANSIENT`.
  - An application's own classifier keeps its answers; one that delegates to
    `ProjectionErrorClassifier.DEFAULT` gets the new ones.
  - A `ProjectionRepository` of your own needs no change: a plain `EventStoreException` stays
    `TRANSIENT`, and the contract suites do not ask for a class. To have `SKIP` and `DLQ` give a
    refused read model up at once, throw an `EventStoreException` with a `java.sql.SQLDataException`
    as its cause, whatever the storage, or a `ReadModelSerializationException` for one the mapper
    cannot write. An `AtomicBatchProcessor` of your own then keeps a refusal the updater caught in
    the cause chain of the batch's failure: `AtomicBatchProcessorFailureContract` checks it with
    `aCaughtRefusalIsClassifiedAsIfItHadPropagated`.

  See [Delivery modes](docs/guide/concepts.md#delivery-modes--what-a-projection-promises).
- **An outage never makes `SKIP` or `DLQ` give a batch up.** A transient failure that says that the
  database or the key store serves nobody counts towards no bound, and the batch is retried for as
  long as it lasts: a lost, refused or reset connection to it, PgBouncer without a server, a pool
  without a connection to give (HikariCP and Agroal; the other pools' timeouts count), a server that
  shuts down, refuses the login, has no connection or disk space left or became a read-only replica.
  In `1.0.0` `SKIP` skips at the first such failure and `DLQ` dead-letters after 50. These keep the
  bound of 50, because a projection can cause them itself: deadlocks, lock and statement timeouts,
  `53200`, and a connection of the projection's own to another service. A classifier that answers
  `POISON` is obeyed. An `EXTERNAL_EFFECT` projection whose batch fails after its effect outside the
  database repeats the effect with every attempt, at most a minute apart, for as long as the outage
  lasts. See [Delivery modes](docs/guide/concepts.md#delivery-modes--what-a-projection-promises),
  which also says how to recognise a batch that causes such a failure itself.
- **`SKIP` and `DLQ` give a batch up at once for JSON that does not bind.** The default
  `ProjectionErrorClassifier` calls a Jackson exception `POISON`: an event a projection cannot parse,
  a stored read model that does not fit its class. In `1.0.0` each such batch holds a `DLQ`
  projection for about 45 minutes. A property, a type id or an enum constant the class does not have
  stays `TRANSIENT`, since a newer release may have written it, and so does a Jackson exception
  caused by a failed read. SQLSTATE `54001`, `54011` and `54023`, a statement too complex or with too
  many columns or arguments, are `POISON` too.
- **`streamrune.projections.dead_lettered` counts a batch once,** when the checkpoint has moved past
  it. In `1.0.0` it counts every write of the entry, so a checkpoint store that fails raises it again
  and again for one batch. `streamrune.projections.failed` does not count a commit that the fence of
  a newer leader refused, on a continuous runner as on a scheduled one.
- **`streamrune.projections.dead_letter_backlog` is sampled every 10 seconds,** and within a second
  or so after a dead-letter write. In `1.0.0` every live projection counts the whole table once a
  second.
- **`ProjectionErrorStrategy.SKIP` retries a transient failure before it skips.** A batch that fails
  with a deadlock, a serialization failure, a lock timeout or an optimistic-lock conflict is retried
  from the checkpoint with capped exponential backoff, as under `DLQ`, and skipped only when it has
  failed 50 times in a row; in `1.0.0` the first failure of any kind skips it.
  `ProjectionErrorClassifier` decides what is transient, so an application's own classifier applies
  to `SKIP` too. A failure that is not transient still skips at once, and `HALT` is unchanged. What
  an application with a `SKIP` projection notices:
  - A failure that clears leaves no hole in the read model.
  - A transient failure that stays holds the projection at that batch for up to about 45 minutes
    before the skip, and without a limit during an outage (see above): the lag grows, the health
    entry reads `DEGRADED`, and each attempt logs a WARN (in live mode and under a scheduled runner
    the retry loop's ERROR as well), counts in `streamrune.projections.failed` and calls a
    continuous runner's error handler.
  - A row the database refuses (a violated constraint, a value too long), a read model the
    `ObjectMapper` cannot write and an exception of the projection's own logic are skipped at the
    first failure, as in `1.0.0`.
  - `streamrune.projections.failed` counts attempts. The new counter
    `streamrune.projections.skipped`, tagged `projection.name`, counts the batches skipped; alert on
    it. An application's own `StreamRuneMetrics`, or a wrapper around one, overrides
    `recordProjectionSkipped` to keep that count. The WARN of a skip names the first and the last
    offset of the batch and its number of events.
  - `process` can run several times for one batch. An `AT_LEAST_ONCE_IDEMPOTENT` projection
    repeats the writes it made before the failure, as after a crash.

  See [Delivery modes](docs/guide/concepts.md#delivery-modes--what-a-projection-promises).
- **`DLQ` survives a `ProjectionErrorClassifier` that throws, and words its retry WARN anew.** The
  classifier's exception is logged at ERROR and the failure treated as `POISON`, so the batch is
  dead-lettered; in `1.0.0` the exception escapes into the runner. The WARN of a retry reads "not
  advancing, retrying from checkpoint" (catch-up of a continuous runner) or "not advancing, retrying
  the tick" (scheduled runner) where `1.0.0` logs "not dead-lettering": adapt an alert on the old
  text. `SKIP` handles both in the same way.
- **`MultiProjectionRunner` and `ScheduledProjectionRunner` refuse a size below 1 when they are
  built.** `build()` throws an `IllegalArgumentException` for a `batchSize(int)` or
  `fetchSize(int)` that is not positive. In `1.0.0` the first fails at `start()`, and the second
  starts and hangs in a drain with a batch size of `0`.
- **A denied request is answered with `403`.** The Spring, Quarkus and Micronaut integrations answer
  an `AuthorizationException` that no exception handler of the application matches with `403`,
  `text/plain;charset=UTF-8` and the body `Forbidden`; in `1.0.0` it ends in the web framework's
  `500`. A handler of the application answers instead, one for a supertype such as `DomainException`
  included. The message of the exception is logged at `DEBUG` and is not in the response. The answer
  is one of Spring MVC, Quarkus REST and Micronaut: WebFlux and RESTEasy Classic applications keep
  the `500`, and an error page, a servlet filter or an `ErrorResponseProcessor` does not see the
  denial. `streamrune.web.authorization-exception-mapping.enabled=false` (default `true`) leaves the
  denial to the web framework. See
  [HTTP status of a denial](docs/guide/advanced/authorization.md#http-status-of-a-denial).
- The bean methods that produce the `AppendSignal` take more parameters:
  `StreamRuneAutoConfiguration.streamRuneAppendSignal` (Spring, a lazy bean started by the new
  `AppendSignalLifecycle` bean), `StreamRuneProducers.appendSignal` (Quarkus) and
  `StreamRuneMicronautModule.appendSignal` (Micronaut, with the new `AppendSignalLifecycle`). These
  are wiring, not API. So is `StreamRuneAutoConfiguration.streamRuneDeadLetterRetryRunner`, which
  takes the application's `CommandBus` beans.
- **Quarkus 3.40.2.1.** `streamrune-quarkus` is built and tested on Quarkus 3.40.2.1, a
  [security release](https://github.com/quarkusio/quarkus/releases/tag/3.40.2.1), and its POM asks
  for that version; `1.0.0` asks for 3.40.1. An application that imports the Quarkus BOM with
  Gradle's `enforcedPlatform` or Maven's `dependencyManagement` keeps the version of its BOM, so
  raise the BOM to get the fix. With a plain Gradle `platform`, import 3.40.2.1 or later: an older
  one gives a mix of two Quarkus versions. See
  [Supported versions](docs/guide/frameworks.md#supported-versions).
- **The javadoc jars bundle no web fonts.** The pages use the reader's system fonts.
- **A custom `AtomicBatchProcessor` answers for a write failure its updater caught.** Such a batch
  or replay throws an `EventStoreException` and commits nothing. A processor that commits it passes
  `AtomicBatchProcessorContract`, and fails `aCaughtWriteFailureCommitsNothing` of
  `AtomicBatchProcessorFailureContract`.
- **`SagaDeadLetterReplayer` refuses a saga store that is not the runner's.** `build()` throws
  `IllegalArgumentException` when the `sagaStore` and the store of the `SagaRunner` answer different
  `storageIdentity()` values, as `SagaTimeoutRunner` does. A store that wraps another must return
  the wrapped store's identity. In `1.0.0` such a pair is built, and when the two stores do not keep
  the same rows it reads the sagas in one and steps them in the other.
  `SagaCompensationRetrySweeper`, which the integrations build over the `SagaStore` bean, logs a
  WARN for such a pair.
- **Stopping a `SagaTimeoutRunner` on the leading replica logs an INFO,** as closing the
  compensation-retry sweeper does. In `1.0.0` it is a WARN on every normal shutdown.
- **An unroutable RabbitMQ message is a transport failure.** The entry waits until a queue is bound
  and keeps its order. In `1.0.0` it became `FAILED` after 10 attempts, and one missing binding took
  the whole backlog there.
- **`HttpOutboxPublisher` holds an entry answered with `502` or `504` until the claim lease ends.**
  The gateway may have forwarded the request, so a retry within a second could deliver it twice at
  the same time. `503` and the other `5xx` are retried with backoff.
- **`OutboxPoller.build()` refuses a claim lease less than 1 second above the publisher's in-flight
  horizon.** Such a relay claimed and released its entries without publishing any.
- **`KafkaOutboxPublisher` logs a `WARN` for `acks=0` and `acks=1`** in the config given to
  `producerConfig(...)`: an entry counts as delivered before the record is replicated.

### Deprecated

These types and methods work in all of 1.x and are marked `@Deprecated(since = "1.1.0")`. A build
with `-Xlint:deprecation -Werror` stops at each use.

- **`StreamRuneDevServicesConfig` (Quarkus).** It does nothing. In `1.0.0` it logs in dev mode that
  the schema needs `quarkus-flyway`, which it does not: StreamRune applies its migrations itself.
- **`HybridEventSubscription` and `PostgresNotificationSubscription`.** Use `PollingEventSubscription`
  with a `PostgresAppendSignal`: one `LISTEN` connection wakes every subscription of the
  application. `PostgresNotificationSubscription` delivers nothing while it has no `LISTEN`
  connection, the fallback poll included.
- **`ContinuousProjectionRunner.SubscriptionFactory` and `Builder.subscriptionFactory(...)`.** Pass
  the signal to `appendSignal(...)` of the runner builders. A subscription of another kind has no
  replacement.
- **`StreamSubscription` and `StreamEventSubscription`.** They read the whole global stream to
  deliver one stream. To handle every event of a stream from a checkpoint, use a
  `PollingEventSubscription` whose listener skips the events of other streams. `SseEventFeed`
  follows single streams live, at most once and without a checkpoint; `EventStore.readStream` reads
  one once.
- **The facade's projections:** `StreamRune.startProjections()` and `stopProjections()`,
  `StreamRune.ProjectionRunnerFactory`, and on the builder `projectionRunner(...)`,
  `projectionRunnerFactory(...)`, `subscriptionConfig(...)` and the three `registerProjection(...)`
  of `1.0.0`. Build a `MultiProjectionRunner` beside the facade; it runs one registration or many.
  It needs the event store: where a factory given to the builder creates it, create it yourself
  instead and pass it to both. [Add a projection](docs/guide/getting-started.md#add-a-projection)
  has a complete sample.
- **`ProjectionRunner` and `PollingProjectionRunner`.** Use `MultiProjectionRunner` for a projection
  that keeps running. Nothing replaces a `run` that returns once the projection has read the whole
  stream and throws its failure, as a one-time job or a test uses it; keep `PollingProjectionRunner`
  for that.
- **`WindowedProjection`, `Window`, `WindowResult`, `WindowSink` and `LateDataPolicy`.** Keep a read
  model with the window in its id. A `WindowedProjection` holds its open windows in memory only:
  after a restart or a failover the final result of a window covers only the events since then.

### Fixed

- **The health check answers when a store does not.** In `1.0.0` one checkpoint or stream head that
  cannot be read throws out of `SubscriptionHealthContributor.health()`, and the health endpoint
  answers `500` or shows nothing of the other subscriptions. Such a subscription reads `DEGRADED`
  with its last known lag, and a `WARN` names the cause, at once and every 5 minutes. A subscription
  that cannot report its state and a relay component that throws read `DEGRADED` too. A call reads
  the head once for all subscriptions, where `1.0.0` reads it once for each, waits at most 2 seconds
  for the checkpoints and 2 for the head, and sends a store one statement at a time. The detail
  `reason` in the health output says why an entry is `DEGRADED`. The detail
  `eventStore.lastGlobalOffset` comes from the same read; where the head does not answer in time,
  `eventStore.error` says so. The relay component `saga-types` waits at most 2 seconds for its read
  of the saga types and reads `DEGRADED` without an answer, where in `1.0.0` a lock on `saga_state`
  holds the call until it is released. Give the readiness probe a timeout of 10 seconds.
  See [Health checks](docs/guide/production.md#health-checks).
- **A stop does not cut a subscription's resign short.** In `1.0.0` a `pause()` or `close()` can
  interrupt the poll thread of a subscription with a lease while its resign runs. On PostgreSQL the
  resign then fails with the WARN `resign('...') failed; lease will expire naturally at TTL`, and
  the next instance waits for the lease to expire. The interrupt waits for the resign. The same
  holds for a `DeadLetterRetryRunner` or `SagaCompensationRetrySweeper` that is closed on its own
  thread, for example by a command it replays.
- **A projection that is being stopped gives nothing up and reports no failure.** A live batch that
  the stop cuts short is neither skipped nor dead-lettered, a scheduled runner logs no `ERROR` for
  its own interrupt, and a health call made while a live subscription closes does not read `DOWN`.
- **A projection runner notices a lost lease while it waits for its next try,** within a second and
  not at the end of a backoff of up to a minute.
- **A lost key is not an erased one.** In `1.0.0` an engine answers `KeyNotFoundException` for every
  key it cannot find, so an unmounted key volume, a wrong database or Vault mount, or a restore
  without its keys reads as an erasure of every subject, and projections store `[REDACTED]` for
  good. The filesystem, PostgreSQL, SQLite, Vault and in-memory engines answer it only with a record
  of the erasure: the subject's tombstone, or the record of the erased key generation. Without one
  they throw `CryptoOperationException`. Projections and sagas then retry and store nothing, a read
  of a stream throws `EventStoreException`, and all go on once the keys are back. The exception is a
  projection that reads `@Encrypted` components back from its own read model: it can fail inside a
  batch, and then its error strategy applies. For a key that is lost for good,
  `ForgetSubjectService.forget` records the erasure and the generation the key had, so its values
  read `[REDACTED]` also after a `reinstate` (Vault refuses that reinstate). The first key of a
  subject that was forgotten before it had one is therefore generation 2. No schema change is
  needed, and every erasure `1.0.0` recorded is recognized. A tombstoned subject reads as erased
  also while a crash left its key behind. An engine of your own keeps the two apart the same way;
  `CryptoKeyStoreMissingKeyContract` in `streamrune-test` checks it. See
  [A lost key is not an erased one](docs/guide/advanced/gdpr-erasure.md#a-lost-key-is-not-an-erased-one).
- **The filesystem engine refuses to write into an empty key directory once it has seen the store or
  missed a key.** `encrypt` and `deleteKey` throw `CryptoOperationException` when the key directory
  holds no key store although the engine has found one there before, or has been asked for a key that
  is not there. An engine that starts while the volume is away and writes first still starts a new
  store and logs a `WARN`. Its keys and its erasures are then in the wrong place: a subject forgotten
  there is readable again once the volume is back. `requireExistingKeyStore(true)` refuses that
  start.
- **A forget reaches the other instances after a start without the database.** In `1.0.0`, when the
  database refuses the first connection of `PostgresCryptoForgetSignal`, the signal does not listen
  for the life of the application, and the instance serves an erased subject's cached plaintext
  until the cache's TTL (5 minutes by default). It connects when the database answers. Its
  connection also takes the driver properties of the application's pool, TLS settings among them.
- **An encrypt cannot create a key for a subject being erased** on a PostgreSQL pool or role whose
  default isolation is `REPEATABLE READ` or higher. `PostgresCryptoEngine` runs its writing
  transactions at `READ COMMITTED`, which costs one more round trip each. The PostgreSQL and SQLite
  engines also refuse to encrypt, and read as erased, for a tombstoned subject whose key a partial
  restore brought back, as the filesystem engine does.
- **A forget that cannot read the key file fails instead of using up the subject's key
  generations.** On an I/O error or a missing permission the filesystem engine records the
  tombstone, throws `CryptoOperationException` and leaves the rest to the re-run. The subject reads
  as erased from the tombstone on. A re-run over a file that still cannot be read finishes the
  erasure as `1.0.0` does, and the subject id cannot be registered again. So does a re-run for a
  subject without a key file whose erasure record cannot be read; in `1.0.0` it fails every time.
- **`VaultCryptoEngine` keeps to its time limit.** The request timeout ends with the
  response headers in `1.0.0`, so a body that stalls holds the caller for good; the same time is
  allowed for the body. A forget with Vault down records its tombstone after 2 s, or 4 s when the
  response stalls in its body, not after every retry. An address with a trailing slash works.
- **`isKeyAvailable` answers from the key store.** In `1.0.0` `CachedCryptoEngine` answers
  `true` from a cached value after another instance has erased the subject, and `AwsKmsCryptoEngine`
  answers `false` for every subject while the shared key is disabled or pending deletion. It throws
  `CryptoOperationException` for such a key.
- **A stored value that is not Base64 in an `@Encrypted` component** fails as a payload that does
  not bind (`JsonMappingException`), and the message does not quote the value. A saga whose state
  holds one is quarantined instead of being retried for good.
- **The check for `@Encrypted` types without an engine** follows wildcards, type variables and arrays
  of generic types, so a component such as `List<? extends Contact>` refuses the start instead of
  being stored in the clear.
- **Spring Boot replays dead letters on the application's `CommandBus`.** The dead-letter retry
  runner takes the `CommandBus` bean an injection takes, as on Quarkus and Micronaut, so a
  `@Primary` decorator that checks a tenant sees a replayed command too. In `1.0.0` it replays on
  the auto-configured bus, past the decorator. It still does so, with a `WARN`, where that bus
  deduplicates and the decorator does not forward `supportsIdempotentExecution()`. Several
  `CommandBus` beans with none `@Primary` refuse the start.
- **The settings of a projection whose name is in quotes or brackets are read**, as they
  are with the name as it is: quotes on Quarkus (`streamrune.projections."orders.v2".enabled`),
  brackets on Spring Boot (`streamrune.projections[orders.v2].enabled`). In `1.0.0`
  such a key is accepted and not read. Two different values for one projection with the same
  precedence refuse the start. See
  [Configuration](docs/guide/configuration.md#event-store-projections-and-subscriptions).
- **Two beans of one type on Quarkus refuse the start.** With two `CommandInbox`, `SnapshotPolicy`,
  `DeadLetterQueue` or `StreamRuneMetrics` beans the command bus of `1.0.0` runs without the
  component and without a word: no deduplication, no snapshot policy of the application. The start
  fails with a message that names the beans and what to do. Two `UserRoleResolver` beans,
  which refuse the start in `1.0.0` too, get the same message; in an application with an
  `AnnotationAuthorizationInterceptor` bean of its own they fail each request, where `1.0.0` serves
  it without the user's roles.
- **Micronaut takes the `@Primary` one of several `CryptoEngine` or `ProjectionDeadLetterStore`
  beans.** `1.0.0` refuses the start with several, even when one is marked. Several with none
  marked still refuse it.
- **A projection without an `OffsetStore` refuses the start on Micronaut.** With an `EventStore` and
  no `OffsetStore`, `1.0.0` starts and never runs the `CONTINUOUS` and `SCHEDULED` projections.
- **`streamrune.sse.keep-alive-interval` above zero and below `1ms` refuses the start** while
  `streamrune.sse.enabled` is `true`. `1.0.0` rounds it to no milliseconds: on Quarkus every stream
  fails, on Micronaut the frames are written without a pause, and Spring Boot fails without naming
  the property.
- **`streamrune.subscription.health.lag-threshold` below 1 refuses the start** whether or
  not something reads the subscription health. `1.0.0` checks it only where something does.
- **`streamrune.projections.<name>.error-strategy` is read the same under every default locale.** In
  `1.0.0` `skip` fails under a Turkish one.
- **The health check reports `DOWN` when a connection pool fails with an unchecked exception** on
  Spring Boot and Micronaut, where the check itself fails in `1.0.0`. An exception without a message
  is reported by its class name.
- **Spring Boot gives the leases up last.** The leadership closes after the retention sweepers and
  the saga compensation sweepers have stopped, so a compensation in flight ends under its lease. A
  start that fails while the compensation sweepers start stops those already running.
- **Spring Boot's failure analysis speaks up for StreamRune's own beans only.** A missing bean of
  another type whose name contains `DataSource` or `CryptoEngine` keeps Spring Boot's own message.
- **An event read through an upcaster keeps its values.** In `1.0.0` every event an `EventUpcaster`
  applies to changes on the way: a `BigDecimal` of `12345678901234567.89` reads as
  `12345678901234568`, `10.50` as `10.5`, and an `Instant` with nanoseconds loses the last digits. No
  error is raised, and fields no step touches are affected too. The payload is read into the map with
  `BigDecimal` for every number that has a fraction or an exponent, and bound to the event class
  without a loss, on PostgreSQL, on SQLite and in `InMemoryEventStore`. Events that need no
  upcasting read as they do in `1.0.0`.
  - **Change an upcaster that expects a `Double`.** `(Double) data.get("price")` fails with a
    `ClassCastException`, so the event cannot be read (`EventDeserializationException`).
    `value instanceof Double` turns false and the step skips the value without an error. For exact
    arithmetic write `new BigDecimal(data.get("price").toString())`; where a `double` is enough,
    write `((Number) data.get("price")).doubleValue()`. Both also accept a whole number, which
    arrives as an `Integer`, a `Long` or a `BigInteger`, as in `1.0.0`.
  - **Test it** with the new `EventPayloadAssertions.assertUpcastBinds(upcaster, json, fromVersion,
    eventClass)`, which takes the stored JSON as text and hands the step the types it gets in
    production.
  - **The event itself reads as it does without an upcaster.** A component without a type of its own
    (`Object`, `Map<String, Object>`, `JsonNode`) holds a `Double`, as in `1.0.0`. Two values
    differ: a `double` of `-0.0` reads as `0.0`, since a `BigDecimal` has no negative zero, and a
    number that binds to a `String` component can have another notation (`1e3` reads as `"1E+3"`).
    A step that computes a whole number puts it as a `Long`, with `value.longValueExact()`.
  - **The stored events are intact.** Read models and snapshots built from such reads keep the
    rounded values: rebuild the projections, and delete the snapshots, of event types that have an
    upcaster and hold amounts of more than about 15 digits, or where the scale matters.
- **Every step of an upcaster receives a mutable map,** as the javadoc says. In `1.0.0` a step after
  one that returned `Map.of(...)` fails with an `UnsupportedOperationException` when it calls `put`,
  and the event cannot be read. A step that returns `null` fails with a message that names the event
  type and the step.
- **A store refuses an upcaster that does not work,** with an `IllegalStateException` when it is
  built, before it migrates the schema:
  - one for an event type its `EventTypeRegistry` does not know, such as a misspelled name. In
    `1.0.0` it never runs. Aliases are known names. Correct the name, or remove the upcaster of an
    event type that is not registered. If events were stored while the name was misspelled, they are
    stamped version 1 with the new shape: check that the step keeps what the payload already has.
  - one whose `currentVersion()` is below 1. Schema versions start at 1: return 1 where the upcaster
    returned 0. Rows `1.0.0` stamped with 0 read as version 1. Upgrade every instance soon: `1.0.0`
    with that upcaster refuses a row stamped 1 (`EventSchemaAheadException`). The version is read
    once, when the store is built, so an upcaster whose `currentVersion()` throws fails the build
    instead of the first append.
- **A large `byte[]` reads through an upcaster.** Its Base64 text is longer than the
  `maxStringLength` of Jackson above 15,000,000 bytes. `1.0.0` stores such an event and reads it
  until the event type gets an upcaster, and then the stream does not load. Events stored by `1.0.0`
  read too.
- **`EventStreamFixtures` keeps decimal numbers.** In `1.0.0` an amount of `10.50` replays from a
  fixture file as `10.5`, and one of 19 digits as another number. A file recorded again can differ
  from the checked-in one in trailing zeros, once. `StoredEvent.payload()` holds decimals as
  `DecimalNode`. A `double` of `-0.0` replays as `0.0`.
- **A command interrupted while it runs is dead-lettered, and its caller is told so.** On a virtual
  thread a pending interrupt fails every JDBC call. In `1.0.0` a command interrupted while it waits
  for its next attempt loses its dead-letter entry on a pool in manual commit; with auto-commit the
  entry is stored, and the caller gets the original failure instead of
  `CommandDeadLetteredException`, beside an `ERROR` line about a failed publish. The bus finishes the
  work of a decided command without the interrupt: the dead-letter entry, every interceptor's
  `after()` and `onError()` (the audit row, an inline projection), the snapshot, the release of the
  aggregate's lock and the inbox lookup after a rejection. The interrupt is set again before the
  caller gets its answer. What you see: an interrupted command, and a `close()` of the bus (30
  seconds at most), wait for this work, each database call as long as the pool's and the driver's
  timeouts allow. An `after()` or `onError()` of your own that waits without a bound is not woken by
  an interrupt that was pending when it started: give the wait a timeout. An interrupt that arrives
  while the entry is being inserted can still leave a stored entry whose caller gets the original
  failure.
- **A dead-letter runner that stops records what it did.** The outcome of a replay is written
  without the interrupt of `close()`, so a command that committed leaves the queue. A replay the stop
  cut short changes nothing on its entry. In `1.0.0` it counts as a failed attempt wherever the write
  succeeds; on PostgreSQL the interrupt fails the write.
- **A dead-letter runner whose thread dies gives its lease back.** An `Error` from a replayed command
  ends the poll thread. In `1.0.0` the instance goes on renewing the lease, and no other instance
  replays dead letters until it stops.
- **A refused `StreamRune.Builder.build()` closes what it created:** the projection runners, the
  event store, and the factory an `eventStoreFactoryProvider` returned. In `1.0.0` the runners and
  that factory stay open. A factory or a runner you hand in stays yours to close.
- **An idempotency key found to belong to another command after a rejection is logged as that,** not
  as a failed inbox lookup.
- **`OptimisticLockException`, `SagaTimeoutException` and `UnknownEventTypeException` escape control
  characters** of the stream id, saga id or type name in their messages.
- **A Micronaut application gives its leases back when it stops.** In `1.0.0` the connection pool of
  Micronaut's JDBC module closes before the runners and the subscription leadership do. Every lease
  then stays until its TTL (default `15s`), with a `resign('...') failed` line in the log for each,
  so a restarted application or another replica waits that long before it goes on, and commands and
  projection batches in flight fail. The integration stops on `ShutdownEvent`, after the
  application's own listeners and before any bean is destroyed, so the order does not depend on
  which bean closes the pool. An application that closes its own subscriptions in a `@PreDestroy`
  method or with `@Bean(preDestroy = "close")` has to move that to an
  `ApplicationEventListener<ShutdownEvent>` as well, which the
  [Micronaut README](streamrune-integration/streamrune-micronaut/README.md#lifecycle) shows: both
  run after the leadership and the command bus are closed.
- **A Quarkus native image starts with the Flyway the Quarkus BOM manages.** Quarkus 3.40 manages
  Flyway 12.0.0, and the native-image metadata of `streamrune-quarkus` `1.0.0` lists the classes of
  Flyway 13.13.0 only. The image builds, and the binary ends at startup with `Provider
  org.flywaydb.core.internal.publishing.PublishingConfigurationExtension not found`.
  - **Affected** is a native image of an application that takes Flyway's version from the BOM: with
    Gradle's `enforcedPlatform`, or with Maven, whose `dependencyManagement` always does. An
    application on the JVM, one with a plain Gradle `platform`, which resolves 13.13.0, and one that
    switches `streamrune.event-store.schema.auto-initialize` off and does not run Flyway itself are
    not.
  - **On `1.0.0`,** register the two classes the list lacks in a `reachability-metadata.json` of the
    application. The Quarkus README has
    [the file](streamrune-integration/streamrune-quarkus/README.md#native-image-on-100).
  - The metadata covers both versions. The Micronaut platform manages Flyway 12.11.0, and the
    metadata of `streamrune-micronaut` covers it as well; a Micronaut native image of `1.0.0` starts
    with that version.
- **Two ids that differ only in half of a surrogate pair are not one id in storage.** A Java string
  can hold half of a surrogate pair, from a JSON body with `"\ud83d"` in it or from text cut in the
  middle of an emoji. PostgreSQL, SQLite and the key stores write that half as `?`. In `1.0.0` two
  different ids of this kind therefore share one encryption key (forgetting one subject destroys the
  key of the other), one idempotency record (the second command is answered as already applied), one
  stream, one saga, one projection checkpoint or one outbox entry. Ids of well-formed text without
  `?`, and UUIDs, are not affected.
  - `SubjectId`, `IdempotencyKey`, `AggregateId`, `AggregateType`, `SagaId`, `OutboxEntryId`,
    `CommandId`, `EventId`, `CorrelationId`, `CausationId`, `UserId`, `EventType`, `ProjectionName`
    and `SubscriptionName` refuse such text with `IllegalArgumentException`, in the constructor too,
    and so does `SimpleEventTypeRegistry.Builder.registerState`. An append with an `@Encrypted`
    field of such a subject, or of a blank one, is refused with `UnstorableValueException` before
    any key is created.
  - **Data `1.0.0` stored under such an id** lies under the id with `?` in the place of each half,
    and that form reads it: the stream of `"a\ud83d"` is the stream of `"a?"`.
  - **To erase such a subject, forget the `?` form** (`SubjectId.of("a?")`): the original id is
    refused. The key is shared by every subject whose id has that form, so the call erases them all.
  - **What a refusal looks like.** An id type in a request body that holds such a half makes the
    request a `400` on Spring, Quarkus and Micronaut. A principal whose name holds one fails the
    request with a `500`, as a blank name does. A saga whose `extractSagaId` or
    `correlateByEventData` returns such text quarantines that event. An `INLINE` projection that
    builds an id from such text fails for that event, which is logged.
- **SQLite refuses half of a surrogate pair written as an escape in stored JSON,** as PostgreSQL's
  `jsonb` does. A serializer that writes raw JSON, or an `ObjectMapper` with `ESCAPE_NON_ASCII`, can
  write `"x\ud83d"` without the other half. `1.0.0` stores it on SQLite, and an id type refuses it
  when it is read back. An event, a snapshot or an outbox entry with such text is refused with
  `UnstorableValueException` on PostgreSQL, on SQLite and in memory; in `1.0.0` PostgreSQL fails
  such a write with an `EventStoreException`. Saga state is refused as a mapping failure, which
  quarantines the event. A dead-lettered command is recorded without its payload, and a WARN names
  the reason; in `1.0.0` the entry is lost on PostgreSQL. The same half written as a character is
  stored as `?`, as in `1.0.0`.
  - **The refusal is the same on every Jackson version,** in a property name too. Jackson 2.21.8,
    which the BOMs of Spring Boot 4.2.0 and Quarkus 3.40.2.1 bring, refuses such an escape in a name
    itself; 2.19.2 returns the name. The event store, the outbox, the saga state, the dead-letter
    queues and the read models name the half and its place with both, on PostgreSQL, on SQLite and in
    memory (a read model on PostgreSQL gets the message of `jsonb`).
  - **Rows `1.0.0` stored on SQLite** read back as in `1.0.0`, except where the half is inside an
    id: such an event, saga state or command does not deserialize. With the half in a property name
    it depends on the Jackson version, in `1.0.0` too. The SQLite guide has
    [the statement that finds such rows, and the repair](docs/guide/sqlite.md#half-of-a-surrogate-pair-in-stored-json).
- **Saga state no store can hold quarantines the event at once,** on PostgreSQL and on SQLite: state
  with U+0000 in a string or a property name, a number PostgreSQL's `numeric` refuses, or a value
  the store's `ObjectMapper` cannot read back. The store throws `SagaStateSerializationException`
  before it writes, the event goes to the saga dead-letter store, the saga is `FAULTED`, and the
  subscription goes on. In `1.0.0` the insert or update fails on PostgreSQL with an
  `EventStoreException`, so the subscription delivers the page again without end: its checkpoint
  stays, and no saga of that subscription gets the events after the page. The same happens there to
  state with half of a surrogate pair written as an escape. On SQLite `1.0.0` stores all of it.
  - **A subscription stuck in `1.0.0` recovers after the upgrade** without a change to the database:
    the event is delivered once more and quarantined, and the subscription goes on. Then change the
    orchestrator so that the state does not hold the value, and drain the saga with
    `SagaDeadLetterReplayer.replayAll(sagaId)`. **Before that, compare how long the subscription was
    stuck with the command inbox's retention** (`streamrune.inbox.retention-max-age`, 7 days by
    default). Every delivery sends the event's commands before the refused write. Within the
    retention the inbox answers the repeats and each command runs once. Past it, the inbox can have
    forgotten them: they can have run a second time while the subscription was stuck, and can run
    again at the first delivery after the upgrade and at the replay. A replayer built with
    `inboxRetentionMaxAge(...)` then feeds nothing and answers `STALE_REDRIVE_BLOCKED`; one built
    without it sends them. Check what the commands did, and call `replayAll(sagaId, true)`, which
    sends them again, or discard the entry and call `compensateFaulted(sagaId)`.
  - **Rows `1.0.0` stored on SQLite** load as in `1.0.0`; the next event whose new state still holds
    the value is quarantined, and a timeout or a resumed compensation marks the saga `FAULTED`. The
    SQLite guide has
    [the statement that finds such rows, and the repair](docs/guide/sqlite.md#saga-state-no-store-holds).
- **The dead-letter queues refuse a payload PostgreSQL's `jsonb` refuses alike** (U+0000, a number
  `numeric` cannot hold, half of a surrogate pair written as an escape): `publish` throws
  `UnstorableValueException` and stores nothing. The PostgreSQL and the SQLite queue refuse text that
  is not JSON the same way; `InMemoryDeadLetterQueue` stores it. In `1.0.0` `PostgresDeadLetterQueue`
  throws a plain `EventStoreException`, which reads as a failure of the database, and
  `SqliteDeadLetterQueue` stores the value, or throws `EventStoreException` for text that is not JSON.
  The command bus checks the payload first and records an entry without it, so this reaches only
  code that calls the queue itself.
- **The timeout runner and the compensation-retry sweeper fault a saga whose state cannot be
  written** for a reason no retry changes (a mapping defect, a forgotten subject, a value no store
  holds). The fault leaves the stored state as it is, and the runner goes on with the next saga. A
  WARN names the cause and the call of `SagaDeadLetterReplayer` that goes on after the repair:
  `compensateFaulted` after a timeout, `resumeFaulted` after a compensation. In `1.0.0` they try the
  same saga again in every cycle, and a batch full of such sagas holds up the others.
- **A saga whose stored state the running release cannot read holds up no other saga.** The timeout
  runner and the compensation-retry sweeper leave the row as it is, because another replica of a
  rolling deployment may read it, and read past it, up to 1,000 of them. The deadlines and
  compensation retries of the other sagas of the type go on, and each unreadable saga is acted on
  once a release reads it. While there are any, a WARN names their number at most once per 5 minutes
  and the health component reads `DEGRADED` with the detail `unreadableSagas`. In `1.0.0` a batch
  full of such sagas stops every deadline and every compensation retry of the type.
- **A page of saga steps stops at the first sign of an outage, on Quarkus too.** In `1.0.0` the
  acquisition timeout of Agroal, a refused login, a full disk and a primary that became a replica do
  not stop the page before its third failed step, and with Agroal each of these steps waits for a
  connection first. On PostgreSQL these are the outages of the database that a projection waits out;
  on SQLite a page also stops at a file that is damaged or cannot be written.
  `streamrune.saga.page.failed` counts such a page under `stop=connection`, where `1.0.0` counts it
  under `third_failure` or `none`. As in `1.0.0`, an outage starts no compensation: the page is
  delivered again.
- **The WARN of a saga page that was not acknowledged counts the whole page,** also when the page
  holds an event no router can name a saga for. In `1.0.0` it leaves out the steps behind that event.
- **The out-of-order WARN of `SagaDeadLetterReplayer` says that the event can be applied a second
  time.** That is so for a null-saga entry whose event a redelivery applied after the routing was
  repaired, once the saga has applied a later event.
- **A very long `Duration` means a very long wait.** In `1.0.0` a lock timeout or a
  `MultiProjectionRunner` stop timeout above 292 million years, such as
  `Duration.ofSeconds(Long.MAX_VALUE)`, throws `ArithmeticException`, and a polling interval that long
  fails the poll loop of a subscription. A cooldown or probe timeout of
  `CircuitBreakerCommandInterceptor` and the polling interval of a `LISTEN/NOTIFY` subscription fail
  the same way above 292 years.
- **A compensation goes on while one of its commands can still succeed.** A saga whose compensation
  has one command rejected for good and another that fails transiently stays `COMPENSATING` and is
  retried; it ends `FAILED` when only rejections are left. In `1.0.0` the rejection ends it `FAILED`
  at once, and the other command, a refund for example, is never sent again.
- **`SagaDeadLetterReplayer` drains events that arrive while it runs.** The answer to a replayed
  command can arrive before the drain ends, and is then held. `replayAll` reads the backlog again
  and feeds it, so it can return more outcomes than the saga had entries. `replay` does so when it
  replayed the only entry of the saga, and returns the outcome of that entry. In `1.0.0` the entry
  stays behind, the saga holds every later event, and its deadline compensates it although all its
  events arrived.
- **An event no router can name a saga for is recorded in its place in the page:** after the steps
  before it succeeded and before the steps behind it start. While a step before it fails, a WARN
  names such events and no dead-letter entry exists. In `1.0.0` the entry is written before the
  steps and once more on each redelivery, and replaying it before the page is acknowledged makes the
  saga skip its earlier events of the page.
- **A null-saga entry whose event is the last one the saga applied is moot.**
  `SagaDeadLetterReplayer` discards it. In `1.0.0` a replay applies the event a second time when it
  is the last one the saga applied.
- **`InMemoryDeadLetterQueue` refuses JSON the PostgreSQL and SQLite queues cannot store,** with
  `UnstorableValueException`: U+0000, a number `numeric` cannot hold, half of a surrogate pair
  written as an escape. In `1.0.0` it keeps them. `InMemorySagaStore` keeps the state objects and
  refuses none of these values.
- **`InMemoryDeadLetterQueue` loses no entry when it is used by several threads.** In `1.0.0`
  `updateAttempts` beside a `discard` or a retention sweep can overwrite the neighbouring entry,
  bring back the discarded one or throw `ArrayIndexOutOfBoundsException`.
- **`InMemoryOutboxStore.save` stores an entry as a new one,** `PENDING` without attempts, error,
  processed time, retry time or skip record, whatever delivery state the entry carries, as
  PostgreSQL and SQLite do. In `1.0.0` it keeps the state, so an entry built with a retry time waits
  in a test and is published at once in production. `OutboxEntry.pending(...)` builds the entry that
  is stored as given. To test a later state, claim the entry with `loadPending` and mark it.
- **`all()` of `InMemoryOutboxStore` and `InMemorySagaDeadLetterStore` has an order:** the order of
  the saves, and the event offset. In `1.0.0` the order is arbitrary.
- **`SagaFixture` stamps a reply with its clock's instant,** as it stamps an event. In `1.0.0`
  `reply(...)` and `replyingTo(...)` take the system time, so a saga that compares the two times
  sees a gap that depends on the day of the test.
- **`InMemoryEventStore` stores half of a surrogate pair in a text as `?`,** as PostgreSQL and
  SQLite do. In `1.0.0` it keeps the half, so a test can pass on text production does not store. Do
  not compare, hash or sign such text before it is stored; the guide says
  [what is stored](docs/guide/getting-started.md#text-and-numbers-the-event-store-refuses).
  `EventStoreValueContract` has a case for it.
- **A read model is not stored under the id of another.** `save`, the versioned `save`, both
  `findById` and `delete` of a `ProjectionRepository` refuse an id that holds half of a surrogate
  pair, with the `IllegalArgumentException` of the bulk methods. PostgreSQL and SQLite write such a
  half as `?`, so in `1.0.0` the ids `"a\ud83db"`, `"a\ude00b"` and `"a?b"` read, write and delete
  one row. A row `1.0.0` stored for such an id lies under `"a?b"`: it is read and deleted by that
  id. A projection a runner feeds sees the stored text of an event, which holds the `?`. An `INLINE`
  projection sees the text the command produced: one that takes its row id from such text fails for
  that event, which is logged. `InMemoryProjectionRepository` refuses the same ids.
- **A read model with half of a surrogate pair as an escape is refused on SQLite and in memory
  too.** `SqliteProjectionRepository` and `InMemoryProjectionRepository` fail the write with an
  `EventStoreException`, as `JdbcProjectionRepository` does, and the default
  `ProjectionErrorClassifier` calls it `POISON`. In `1.0.0` SQLite stores `?` for the half. Only a
  serializer that writes raw JSON, or an `ObjectMapper` with `ESCAPE_NON_ASCII`, writes such an
  escape; the half written as a character is stored as `?` on both databases, as in `1.0.0`.
- **The keepalive of the Micronaut SSE endpoint is a comment on Micronaut 5.3 too.** On Micronaut
  5.2 and 5.3 `GET /api/sse/{aggregateType}/{aggregateId}` writes the opening frame and every
  keepalive as `: keepalive` alone, the frame the Spring and Quarkus integrations write, and a
  client dispatches no message for it. `1.0.0` does the same on Micronaut 5.2, the line it is built
  for. On Micronaut 5.3 (micronaut-core 5.3.0 or newer) `1.0.0` writes an empty `data:` line after
  the comment, so a client gets a message with empty data when the stream opens and every
  `streamrune.sse.keep-alive-interval` (default `30s`); there, ignore a message whose `data` is
  empty before parsing it, or stay on Micronaut 5.2.
- **An application on an Agroal pool, as on Quarkus, stops promptly while it listens.** Closing the
  `LISTEN/NOTIFY` listener (`PgNotificationListener`, `HybridEventSubscription`,
  `PostgresAppendSignal`) could hang until the next notification once the channel had been quiet for
  10 s. After the liveness probe, Agroal resets the network timeout of the connection it gets back,
  which took the timeout off the wait the listener was still in. The listener's own thread gives the
  connection back, and `close()` waits for it: about half a second at most when the server answers,
  a few seconds when it does not. This affects a `HybridEventSubscription` or a
  `PgNotificationListener` in `1.0.0` over an Agroal pool, or over another pool that resets the
  network timeout of a returned connection; HikariCP pools and plain data sources do not hang.
  There, give the builder a `DataSource` of its own, such as a `PGSimpleDataSource`, or let the
  `HybridEventSubscription` only poll (`SubscriptionConfig.pollingOnly`).
- **A projection whose checkpoint row is held says so and keeps trying (PostgreSQL).** An instance
  that freezes or loses its network inside a batch leaves a transaction on the server that holds the
  projection's checkpoint row. In `1.0.0` the instance that takes the lease over waits for that row
  without a limit and without a word, for more than two hours on default TCP settings. The takeover
  stamp and the start of a batch wait for at most 10 s, or for the session's shorter `lock_timeout`
  or `statement_timeout`, or on PostgreSQL 17 and later its `transaction_timeout`. Then the runner
  logs a `WARN` that names the projection, the table and what may hold the row, and tries again until
  the row is free. No error strategy skips, dead-letters or halts because of it.
  **A driver `socketTimeout` has to be above those 10 s:** a shorter one cuts the connection first,
  and that failure goes to the error strategy as an outage of the database: `HALT` counts it, `SKIP`
  and `DLQ` retry. A batch that has the row runs for as long as it needs. **Set the server's TCP
  keepalives:** they, not the lease TTL, bound the takeover from an instance that vanished inside a
  batch. The guide has the values, a query that finds the holder and what to do about each kind:
  [When a projection waits for its checkpoint row](docs/guide/production.md#when-a-projection-waits-for-its-checkpoint-row).
- **A write past the batch fails instead of hanging (PostgreSQL).** An updater that writes through the
  application's `JdbcProjectionRepository` instead of the repository it is handed, to a row the batch
  has already changed, waits for a lock of its own batch. In `1.0.0` it waits forever and holds the
  projection. It fails after the same 10 s with an `EventStoreException` that names the cause, and the
  batch rolls back. That holds for a write on the updater's own thread and through the same
  `DataSource` object. An `AT_LEAST_ONCE_IDEMPOTENT` projection, which is handed no repository, writes
  as in `1.0.0`.
- **`PostgresEventStore.Builder.build()` refuses a companion store over another database.** An append
  writes the outbox entries, the command inbox and the event audit log on the event store's own
  connection. With an outbox store built over another database or schema the relay finds no entry and
  delivers nothing, without an error; with such a command inbox a repeated command is not recognized.
  `build()`, and with it `PostgresEventStoreFactory.create()`, throws an `IllegalStateException` that
  names the store. A second pool or a proxy over the same database is fine: where the `DataSource`
  objects differ, both databases are asked for the table. The integrations build all of them over one
  `DataSource`.
- **A deadlock ends an append the same way with and without group commit.** PostgreSQL rolls one of
  the transactions back (`40P01`). `PostgresEventStore` throws `OptimisticLockException` for it, which
  the command bus retries. In `1.0.0` it throws an `EventStoreException`, and the command is
  dead-lettered.
- **A lease acquired while `LeaseBasedLeadership` closes is given back.** In `1.0.0` it can stay in
  the table for its TTL with nobody to renew it, so every other instance waits that long after a
  clean stop.
- **A callback of `PgNotificationListener` that throws costs no connection.** Its `RuntimeException`
  is logged as a failure of the callback, and the listener goes on. In `1.0.0` it counts as a lost
  connection: the listener reconnects after a backoff, and with a `maxReconnectAttempts` it stops for
  good.
- **A pool gets a borrowed `LISTEN` connection back without its registration.** The listener runs
  `UNLISTEN` before it returns the connection, and closes a connection that cannot run it.
- **A `LISTEN/NOTIFY` listener that waits to reconnect holds no connection and says so.**
  `PgNotificationListener.isListening()` answers `false` during the wait, and the failed connection
  goes back to its pool before it.
- **A listener on a borrowed connection recovers when its pool holds more connections to a vanished
  server.** The `LISTEN` that `PgNotificationListener` runs on a new connection gets 5 s to be
  answered, like the liveness probe. Without that bound, a pool that lent another connection to the
  same server left the listener without notifications until TCP gave up, often after more than
  15 minutes; a `HybridEventSubscription` only polled meanwhile. `1.0.0` is affected.
- **Quarkus: an injected background runner is the running one.** In `1.0.0` each injection point of
  a `MultiProjectionRunner`, `ScheduledProjectionRunner`, `OutboxPoller`, `DeadLetterRetryRunner` or
  retention sweeper receives a runner of its own that nothing started. Its `status()` reports
  `PENDING`; its `stop()` stops nothing; its `reset(name)` is accepted and rewinds the checkpoint
  under the running projection, which then replays without having been stopped or saves a higher
  offset over the reset; its `start()` runs the same work a second time in the process. The
  integration keeps one runner of each type, the one `StreamRuneLifecycle` starts and stops, and
  every injection point gets it, as on Spring and Micronaut. An application that takes the runners
  from `StreamRuneLifecycle` sees no difference. On an injected runner, `start()` throws
  `IllegalStateException`, which fails the application's start when a `StartupEvent` observer calls
  it: remove the call. `reset(name)` throws `IllegalStateException` while the runner is started:
  call `stop()` first and `start()` after it. `stop()` stops the running projections, relay or
  sweeper. When the application declares its own runner of a type, the framework's bean of that type
  is `null`, also when it is injected by its name.
  **On `1.0.0`, do not call `reset`, `start` or `stop` on an injected runner:** inject
  `StreamRuneLifecycle` and use `multiProjectionRunner()`, `scheduledProjectionRunner()`,
  `outboxPoller()` and its other accessors.
- **A dead-letter replay with a caught write failure keeps its entry (PostgreSQL).** When the
  projection catches the exception of a failed statement on the repository the replay hands it
  (`TRANSACTIONAL_LOCAL`, `EXTERNAL_EFFECT`), PostgreSQL discards the transaction, and
  `JdbcProjectionRepository.executeReplay` throws an `EventStoreException`: the entry is kept and
  counted in `ReplayResult.failed()`. In `1.0.0` the replay returns normally, so
  `ProjectionDeadLetterReplayer` discards the entry and counts it as replayed although nothing of
  the range is applied. The events are safe in the event store; the read model misses the range.
  A live batch is not affected: it fails at its checkpoint write, on `1.0.0` too. That is also how
  such a range comes to be dead-lettered and then replayed.

  **What to do on `1.0.0`:** do not catch an exception of `save`, `findById` or `delete` in
  `process`; let it propagate.

  **Who cannot be hit:** an application that has not run `ProjectionDeadLetterReplayer`, whose
  projections do not use the `DLQ` error strategy, whose read models are in SQLite, whose replayed
  projections are all `AT_LEAST_ONCE_IDEMPOTENT`, or whose `process` methods catch no exception of
  the repository. An `AT_LEAST_ONCE_IDEMPOTENT` projection is outside this defect, not safe to catch
  in: it writes outside the replay's transaction, so when it catches the exception of a failed
  write, that row is left out and the entry is discarded, by design and in this version too.

  **How to find out:** look in the PostgreSQL server log at the time of each replay for an `ERROR`
  of a statement on the projection's `<name>_view` table, and for `current transaction is aborted,
  commands ignored until end of transaction block` (SQLSTATE `25P02`), which follows when the
  projection goes on after the first failure. PostgreSQL logs both with its default settings. With
  either, the range was not applied. The application's log shows it too if the projection's `catch`
  block writes to it. The database itself keeps no trace, because the entry is deleted. So rebuild
  the read model of a replayed projection unless the log shows neither. See
  [Projection dead-letter replay](docs/guide/advanced/retry-and-resilience.md#projection-dead-letter-replay).
- **`InMemoryProjectionRepository` discards a transaction with a caught write failure.** When an
  updater catches the exception of a `save` or `saveAll` refused for U+0000, `executeAtomically` and
  `executeReplay` throw an `EventStoreException` and apply nothing, as `JdbcProjectionRepository`
  does. A test in memory therefore shows the failure. `AtomicBatchProcessorFailureContract` has a
  case for it, `aCaughtWriteFailureCommitsNothing`.
- **`@ProjectionConfig.batchSize()` and `fetchSize()` take effect.** The Spring Boot, Quarkus and
  Micronaut integrations run each `CONTINUOUS` and `SCHEDULED` projection with the sizes its
  annotation gives; in `1.0.0` they ignore both and run every projection with batches of 50 events
  and pages of 100, which stay the defaults. **An application that already sets one of them gets its
  value from this version on.** Check it before you upgrade: the batch is the unit of the commit and
  of the `SKIP` and `DLQ` error strategies, so with `batchSize = 500` one event they give up leaves
  up to 500 events out of the read model, or puts a range of up to 500 into the dead-letter store,
  where `1.0.0` takes 50. A page is held in memory. The start is refused, naming the projection and
  where the value is written, for a size below 1 (other than the annotation's `-1`) and for a batch
  size above a fetch size that is given too. An `INLINE` projection has neither size: one written
  for it is not read, and the start logs one `WARN`.
  - The new properties `streamrune.projections.<name>.batch-size` and `.fetch-size` win over the
    annotation. A batch size given alone raises the fetch size with it (`max(100, batchSize)`); a
    fetch size given alone below 50 lowers the batch size to it.
  - One of these two or `streamrune.projections.<name>.start-at` for a projection the application
    does not have, or in a spelling that is not read, refuses the start on Spring Boot, Quarkus and
    Micronaut, with a message that lists the projections there are. Keys given as environment
    variables are not checked. See
    [Configuration](docs/guide/configuration.md#event-store-projections-and-subscriptions).
  - `MultiProjectionRunner.Builder.register` and `ScheduledProjectionRunner.Builder.register` take
    the sizes of one registration, as `ProjectionOptions.DEFAULT.batching(...)`. A projection runner
    logs one `WARN` when it is built with a batch size above the fetch size.
  - See [Batch size and fetch size](docs/guide/concepts.md#batch-size-and-fetch-size).
- **An HTTP receiver that sends its response headers and then stalls does not stop the outbox
  relay.** A delivery ends after 12 seconds, the response body included, and the relay goes on. The
  body is discarded and not kept in memory.
- **A RabbitMQ channel closed by the broker is reported at once** and not after the confirm timeout,
  with the broker's reason. Confirms of a channel that was recovered or replaced cannot settle an
  entry published before.
- **`OutboxPoller.close()` during a `start()` leaves no relay running.**
- **The outbox retention sweep deletes the `SKIPPED` rows when the sweep of the `DELIVERED` ones
  fails.**
- **`KafkaOutboxPublisher` holds a record that a producer closed with a timeout gave up**, since the
  broker may have it, and retries one refused by a producer that was closing. Both counted toward
  `FAILED`. Its in-flight horizon follows the producer when `linger.ms + request.timeout.ms` exceeds
  the default `delivery.timeout.ms`.
- **The outbox relay strips control characters from the transport's error texts in its log lines.**

### Known limitations

The list of [`1.0.0`](CHANGELOG.md#100--2026-12-15) still holds. Two of its lines read differently:
behind PgBouncer in transaction or statement mode an application with an integration sets
`streamrune.subscription.listen-notify.enabled=false`, and on PostgreSQL the wait of a batch for its
projection's checkpoint row ends after 10 s at most.

**Limits of `1.0.0` that are gone, which its list does not name:**

- The Spring Boot, Quarkus and Micronaut integrations use `LISTEN/NOTIFY` on PostgreSQL.
- An instance that vanished inside a batch does not block the next one without a word: the wait for
  its checkpoint row is bounded, logged and repeated.
- A saga whose state this release cannot read does not hold up the others of its type, up to 1,000
  such sagas.

**Limits of `1.1.0` that its list does not name:**

- **`HALT`, the default error strategy, counts an outage of the database.** After 50 failed attempts
  in a row, about 45 minutes, the projection stops and reads `DOWN`; restart the application. `SKIP`
  and `DLQ` wait the outage out.
- **Nothing waits for a read model.** A command returns before its projections have run, and there is
  no call that waits until a projection has reached an offset. See
  [CQRS: Command Side vs Query Side](docs/guide/concepts.md#cqrs-command-side-vs-query-side).
- **`forget` does not reach the payload of outbox entries or the text of stored exceptions.** See
  [Copies an erasure does not reach](docs/guide/advanced/gdpr-erasure.md#copies-an-erasure-does-not-reach).
- **A filesystem key store that is not mounted at the first write is not recognized** unless
  `require-existing-store` is on.
- **A saga dead letter without a saga id can outlive its event** when the routing is repaired while
  its page is still delivered again. A replay can then apply the event a second time: check the
  saga first, as the
  [runbook](docs/guide/production.md#operations-runbook-faulted-sagas) says.
- **The default role resolvers of Quarkus and Micronaut return no permissions**, so
  `@RequirePermission` needs a `UserRoleResolver` of your own there.

## [1.0.0] — 2026-12-15

The first release of StreamRune, a CQRS / Event Sourcing framework for Java 25: PostgreSQL-native,
multi-framework (Spring Boot, Quarkus, Micronaut), GDPR-ready. Explicit, readable code — no
annotation magic, no hidden behavior. Every module shares the `org.streamrune` group and the `1.0.0`
version, is published to Maven Central with signed artifacts and ships with sources and Javadoc
jars. In brief:

- **Explicit wiring.** Every component exists because a builder or a constructor created it, and the
  Spring Boot, Quarkus and Micronaut integrations create theirs with the same builders. An
  annotation is configuration that a named component reads (`@Encrypted`, `@RequireRole`,
  `@ProjectionConfig`, …), and the integrations refuse to start on the misconfigurations their
  startup validators check.
- **GDPR crypto-shredding.** A `String` record component marked `@Encrypted(subjectId = "…")` is
  encrypted under its subject's key, held in PostgreSQL, in SQLite, in a key directory, in
  HashiCorp Vault's transit engine or under an AWS KMS key. `ForgetSubjectService.forget` deletes
  the key and then runs the registered purgers — the aggregate snapshots among them, unless the
  application declares that it keeps none. A field whose key is gone reads `[REDACTED]`, so replays
  and rebuilds keep working. The PostgreSQL, SQLite, filesystem and AWS KMS engines verify every encryption before
  they return it, so a wrong cipher result is never stored, and retry a decryption that fails its
  authentication tag once. `ExportSubjectDataService` collects a subject's data for an access request
  into a `SubjectExport`, which Spring Boot, Quarkus and Micronaut write as plain JSON.
- **Sagas with subscription leadership.** `SagaRunner` drives a saga from any subscription: every
  command it dispatches is keyed for the command inbox, a failed step opens a compensation episode,
  and the event store's forward fence (on by default) refuses a forward command once that episode
  has opened. A runner built with a `SubscriptionLeadership` (`SagaRunner.Builder.leadership`) has
  one replica per saga type deliver its events, claim its deadlines and retry its compensations, and
  another replica takes over within the lease TTL of a crash.
- **Parallel saga steps.** `SagaRunner` steps the sagas of a page at the same time, 4 by default
  (`SagaRunner.Builder.parallelism`, 1 to 64, `1` for serial), the events of one saga in offset
  order. A failed saga ends its own part of the page, a connection-class failure
  (`SagaStore.connectionFailureClassifier()`) or the third failure stops the page, and the page is
  acknowledged only when every saga ran to its end. Four meters report it
  (`streamrune.saga.steps.in_flight`, `streamrune.saga.page.pending`,
  `streamrune.saga.page.effective_parallelism`, `streamrune.saga.page.failed`). On Spring, Quarkus
  and Micronaut, `streamrune.saga.parallelism` sets it for the runners that name none and
  `streamrune.saga.subscriptions.<name>.parallelism` for one subscription's saga, over the builder;
  an unknown name fails startup. At startup each integration logs one line per saga runner with its
  parallelism and connection budget, `parallelism × (1 + AggregateLocker.applicationPoolConnectionsPerLock())`,
  refuses the start when the aggregate locks can take the whole pool (give the locker a pool of its
  own, raise the pool, or lower the parallelism), and warns above half the pool; a pool whose size
  cannot be read is neither refused nor warned about. The timeout runner built from a runner claims
  the sagas past their deadline in parallel on the same slots as the runner's steps, so steps and
  deadline claims of a saga type together stay within the budgeted steps (the parallelism per bound
  subscription), except the claim of a saga whose own step is in flight, made without a slot when
  none frees within its claim wait, and one slow compensation delays no other claim. The timeout runner, the
  compensation-retry sweeper and the command dead-letter retry runner query their next batch at once
  while their batches come back full and make progress, for at most 10 poll intervals per cycle. See
  the [production guide](docs/guide/production.md#pool-sizing-for-saga-parallelism) and the
  [saga guide](docs/guide/advanced/saga.md#saga-parallelism).
- **Command dead-letter queue with operator-confirmed replay.** A command that keeps failing on
  infrastructure, never one the domain rejected, is parked in the dead-letter queue, and its caller
  receives `CommandDeadLetteredException`, whose `pendingOutcome()` says whether the retry schedule
  replays the entry (`QUEUED_FOR_REPLAY`) or an operator decides (`AWAITING_OPERATOR`); a keyed
  command that fails again under its key stores no second entry, also when two replicas
  dead-letter it at the same moment, and every caller is answered with the one stored entry. The
  retry runner replays on its own only the entries the command inbox can deduplicate; an unkeyed
  entry, or a keyed one older than the inbox retention window, waits for an operator, who replays
  it with `DeadLetterRetryRunner.retry(commandId, true)` or discards it.
- **Outbox ordered per aggregate by default.** Outbox entries commit or roll back with the events
  that produced them. Under `STRICT_PER_AGGREGATE`, the default ordering mode, the entries of a stream
  are delivered in commit order with at most one in flight, and a terminally failed entry holds its
  stream until an operator replays or skips it; `AVAILABILITY_FIRST` is the explicit choice for
  consumers that tolerate reordering. The relay claims the next batch at once while its batches come
  back full or deliver entries of streams with more queued, so a backlog is not held to one batch
  per poll interval, nor a stream to one entry per poll interval. Publishers for Kafka, RabbitMQ
  and HTTP.
- **Explicit projection delivery modes.** Every projection registration declares
  `TRANSACTIONAL_LOCAL`, `AT_LEAST_ONCE_IDEMPOTENT` or `EXTERNAL_EFFECT` — there is no default — and
  the runner checks the declaration against its processor before it reads an event, so at-least-once
  delivery is always a declared choice.
- **Paged, filtered and indexed read models.** `ProjectionRepository.findAllBy` reads one page of
  the rows whose field holds a value, `findAll` one page in a sort order; both order by code-point
  text with the id as tiebreak and take the page and its total from one snapshot, on PostgreSQL and
  in memory alike. A `ProjectionIndex` declares the index such a read needs
  (`ProjectionRepository.declareIndex`, or a `ProjectionIndex` bean in the integrations), and the
  PostgreSQL repository creates it with the table.
- **Read models for a least-privilege role.** The PostgreSQL repository looks for a `<name>_view`
  table before it runs `CREATE TABLE`, so a runtime role with only DML grants reads and writes tables
  the migration role created; `JdbcProjectionRepository.createTableSql` returns the statement for
  that role, and a missing table the role may not create fails with a message that says so.
- **Stable audit pages.** `CommandAuditQuery` and `EventAuditQuery` (PostgreSQL and SQLite) read a
  page and its total in one statement, so they agree under concurrent writes, and a page beyond the
  last reads only the count. They order by `occurredAt` with the row id as tiebreak, so entries with an equal
  timestamp keep a fixed order and appear once across the pages of a window that receives no entry
  between the reads. `CommandAuditQuery.findByCommandId` returns the later written of two entries with one timestamp.
- **Fail-closed identity.** One rule, `RequestIdentityPolicy`, derives the caller on all three
  integrations: a trusted gateway's `X-User-Id` header when
  `streamrune.security.trust-user-id-header=true`, otherwise the authenticated principal, otherwise
  anonymous. Startup is refused when command authorization is configured and the mode is anonymous.
- **Command constraints are checked or the start is refused.** With `streamrune.validation-enabled`
  (default `true`), a registered command type, or a permitted subtype of a sealed one, that declares
  Jakarta constraints the integration cannot check refuses the start, naming the command: on Spring
  Boot and Quarkus without a Bean Validation provider (the refusal carries the bootstrap failure);
  on Quarkus when the command validation interceptor's validator does not know the command's
  constraints, as `quarkus-hibernate-validator` does not know those of a class outside Quarkus'
  index (the refusal names the remedy for the command's module and its supertypes'); on Micronaut
  without a bean introspection, with a constraint or cascade on a type argument, or one inherited
  from an interface, compiled without `micronaut-validation-processor`, or with a constrained field the introspection exposes as no
  property. The check reads the registered command types and the permitted subtypes of sealed
  ones; a constraint of another subtype is not seen. On Spring Boot and Quarkus without a provider, a
  registered interface or abstract class that is not sealed, whose subtypes the check cannot see, is
  named in a `WARN`; with none, the start logs one `INFO` line that command validation has nothing
  to check. In a native image the check reads only the members registered for reflection.
- **A subscription that cannot read says so, and a failing page waits for its backoff.** A read of
  the event stream that fails — the store is unreachable, or an event of the page cannot be read
  (an unregistered type, a payload that does not bind, an upcaster that throws) — keeps a
  `PollingEventSubscription` or `HybridEventSubscription` running at its checkpoint and retrying,
  and its health entry reads `DEGRADED` with every failed read counted in `errorCount` until a read
  succeeds (`ReadFailureAware`, `consecutiveReadFailures()`); the first failed read at a checkpoint
  logs a `WARN` naming it. A projection's health entry counts its failed reads the same way: those
  of a `ContinuousProjectionRunner`'s catch-up, those of its live subscription when that
  subscription counts them (`ReadFailureAware`: the polling subscription the runner builds, a
  `HybridEventSubscription`, or a factory-built one that implements `ReadFailureAware`), and those
  of every drain of a `ScheduledProjectionRunner`. A saga runner that leads keeps claiming its
  deadlines meanwhile, and a deployment that makes the event readable lets the subscription go on
  by itself. A LISTEN/NOTIFY
  notification only wakes the polling thread, which alone reads and delivers, so a page that failed
  is delivered again after its backoff, not on every notification; `PostgresNotificationSubscription`
  waits out the same backoff after a failed poll. The production guide describes how to skip an
  event that cannot be made readable, and why a saga's subscription keeps `readPoisonBound` at `0`.
- **Tracing wherever OpenTelemetry is present.** The command, store, lock, outbox, subscription,
  projection and saga paths emit named spans (`command/PlaceOrder`, `eventstore/append`,
  `lock/acquire`, `outbox/publish`, `saga/{type}/step`, …) through a seam that costs one branch when
  tracing is off. The integrations wire it from the application's `OpenTelemetry` bean or the
  OpenTelemetry Java agent, `streamrune.tracing.*` switches it off as a whole or per area, and the
  subscription, saga and outbox spans link to the span of the command that caused them, which the
  command bus writes into `EventMetadata.spanContext` from its own command span, never from a
  StreamRune header, the request context or baggage; its trace id is the request's, which a
  `traceparent` header chooses. Tracing never fails the work it traces: every component guards its
  tracing, so a sampler, a span processor or a hand-written `StreamRuneTracing` that throws costs
  the span — logged with a rate-limited `WARN`, and counted in `streamrune.tracing.failures`
  wherever the component has metrics (always for what an integration builds) — and never a command, a lock
  or a delivery.

```kotlin
repositories {
    mavenCentral()
}

dependencies {
    implementation("org.streamrune:streamrune-spring-boot-starter:1.0.0") // Spring Boot
    // or pick modules: streamrune-core, streamrune-runtime, streamrune-postgres, streamrune-quarkus, …
    testImplementation("org.streamrune:streamrune-test:1.0.0")
}
```

A complete e-commerce example — five aggregates, projections, sagas, crypto-shredding, the outbox and
the dead-letter queues, wired three times (Spring Boot, Quarkus, Micronaut) over one shared domain,
with a 17-chapter tutorial — lives in the separate repository
[streamrune-ecommerce-demo](https://github.com/StreamRune/streamrune-ecommerce-demo) under the Apache
License 2.0.

Every area of `1.0.0` — streams and aggregate types, the event store, snapshots and upcasting,
the command bus and its inbox, aggregates, projections, queries, subscriptions, sagas, the outbox,
GDPR, security and identity, audit, the framework integrations, observability, operations, the
test kit — and the guarantees of the shipped code are described in detail in
[docs/reference/release-1.0.0.md](docs/reference/release-1.0.0.md).
The sections Added, Changed, Removed, Fixed and Security below set the release against the
`-SNAPSHOT` previews published from `main`; the sections after them list its modules, its API
stability policy, requirements, known limitations and license.

### Added

- **Read-model stores.** A `ReadModelStore` (name, repository, checkpoints, processor, plus
  `checkpointTarget()`) is one read-model backend, and a projection's checkpoint is stored with its
  read model. `PostgresReadModelStore.create(...)` and `PostgresEventStoreFactory#createReadModelStore()`
  build the PostgreSQL one; several stores, each on its own `DataSource`, can run in one application.
  Each registration is routed to a store (`@ProjectionConfig(readModelStore = "...")`, then its
  `writeTarget()`, then the only transactional store, then the event store's subscription checkpoint
  for an at-least-once projection). `StreamRune.Builder#registerProjection` takes a
  `ReadModelStore` or a `CheckpointTarget`; `ProjectionRunner#run` and `#reset` take a
  `CheckpointTarget`. See the
  [read-model stores guide](docs/guide/read-model-stores.md).
- **Checkpoint split.** The event-store checkpoint table is `subscription_checkpoint`, and
  `readmodel_checkpoint` (a separate Flyway series, `db/readmodel-migration`, history table
  `flyway_schema_history_readmodel`) holds the checkpoints of projections committed with their read
  model. `PostgresSubscriptionCheckpointProcessor` is the fencing at-least-once processor.
- **Processor capabilities.** `AtomicBatchProcessor` declares
  `transactional()` and `fencesCheckpoint()`; every registration under real leadership needs
  `fencesCheckpoint()`.
- **Read-model stores in the integrations.** The default store is named `postgres` (bean
  `streamRuneDefaultReadModelStore`) and only a store named `postgres` replaces it; other stores are
  added. Duplicate store names or identities fail startup. The property
  `streamrune.read-model.schema.auto-initialize` switches the read-model migration. Health reports a
  `store` detail per projection, and lag is computed against the projection's own checkpoint store.
- **Storage backend.** The property `streamrune.backend` (`postgres`, the default, or `sqlite`)
  selects the backend every store is opened on; any other value fails the start. With a
  `DataSource`, Spring, Quarkus and Micronaut open the stores through it once and expose them as a
  `BackendStores` bean (`org.streamrune.core.backend`, beside `StreamRuneBackend`, `BackendContext`,
  `EventStoreOptions`, `OutboxOptions` and `BackendOptionException`). The framework's stores and
  crypto engines are built from the backend, and an application declares its optional infrastructure
  from the bean: `stores.outboxStore(new OutboxOptions(...))`, `stores.deadLetterQueue()`,
  `stores.snapshotPurger(...)`. See the
  [configuration reference](docs/guide/configuration.md#backend).
- **`ReadModelStore.DEFAULT`.** The default read-model store is named after the backend
  (`postgres`). `@ProjectionConfig(readModelStore = ReadModelStore.DEFAULT)`, the text `default`,
  routes a projection to it whatever that name is, and no store may be named `default`.
- **`CryptoBackend` bean.** With a crypto engine enabled, each integration declares a
  `CryptoBackend` bean (`org.streamrune.crypto`) that builds the engine's stores for the selected
  backend. An application bean of that type makes the injection ambiguous.
- **SQLite backend.** `streamrune.backend=sqlite` runs StreamRune on one SQLite database file, for a
  small service that runs as one instance. The module `streamrune-sqlite` implements every store of
  `streamrune-postgres` (event store and snapshots, offsets, sagas and saga dead letters, outbox,
  command inbox, the command and projection dead-letter stores, audit stores and queries) and
  `SqliteReadModelStore`, the default read-model store named `sqlite`, whose queries return
  PostgreSQL's rows in PostgreSQL's order. Each store passes the contract suite of its interface.
  `SqliteBackend` opens all of them on one `SqliteDatabase` handle, from an integration or with `new
  SqliteBackend().open(context)` in plain Java. See the [SQLite guide](docs/guide/sqlite.md).
- **Startup checks on SQLite.** The handle refuses, at startup and before anything is written, a
  `DataSource` that is not SQLite (naming the backend and the database), wrong connection settings
  (`journal_mode=WAL`, `synchronous=FULL`, `foreign_keys`, a `busy_timeout`,
  `transaction_mode=IMMEDIATE`, `secure_delete=ON`; the message names the setting), a pool that hands out
  `autoCommit=false` connections (a store write that borrows a connection in manual-commit mode is
  refused too, with a message that names both causes, such a pool and an application transaction;
  see the guide for a write on the connection the handle already holds), an
  in-memory or temporary database, attached databases, a file not encoded in UTF-8 and a SQLite
  library older than 3.45.0. The integrations run these checks when
  the application starts.
- **Pool-size check on SQLite.** Spring, Quarkus and Micronaut refuse to start on
  `streamrune.backend=sqlite` when the connection pool's maximum size is below two (one connection
  held for the store writes, at least one for the reads), before the store bundle opens, naming
  where to raise the maximum and the [Pool size](docs/guide/sqlite.md#pool-size) section of the
  guide. The maximum is read from HikariCP and, on Quarkus, from Agroal; a `DataSource` whose size
  cannot be read starts with one INFO line.
- **Instance guard.** An operating-system lock on `<database-file>.lock`, held from opening the
  stores until they are closed, makes a second process on the same file fail its start with
  `SqliteGuardException`. A database file with more than one hard link is refused. Start the JVM with
  `--enable-native-access=ALL-UNNAMED`: the guard calls `flock(2)` through the Foreign Function and
  Memory API.
- **SQLite crypto.** The module `streamrune-sqlite-crypto` adds `SqliteCryptoEngine` (keys in the
  SQLite file), `SqliteForgottenSubjectStore`, an in-process forget signal and
  `SqliteCryptoBackend`; `streamrune.crypto.sqlite.enabled=true` switches the key-store engine on.
  The filesystem, Vault and AWS KMS engines run on SQLite too. On SQLite an erasure inside a
  projection batch is refused, and a key minted inside a batch commits or rolls back with it.
- **Single-instance defaults.** With `sqlite`, `streamrune.subscription.single-active-consumer.enabled`
  means `false` when it is not set and `true` fails the start; a set
  `streamrune.event-store.statement-timeout` or `streamrune.event-store.max-concurrent-appends` is
  ignored with one WARN each at startup.
- **Appends wake the subscriptions on SQLite.** After its commit an append signals the
  `AppendSignal` of its database file (`BackendStores.appendSignal()`, `SqliteDatabase.appendSignal()`),
  and the polling subscriptions of the process read at once, on their own threads and at most every
  10 ms, instead of at the end of `streamrune.polling-interval`, which stays as the safety net.
  Projections, sagas and the SSE feed are wired by the integrations; elsewhere
  `.appendSignal(signal)` on `PollingEventSubscription`, `ContinuousProjectionRunner` and
  `MultiProjectionRunner`, and a constructor of `SseEventFeed`. PostgreSQL hands out
  `AppendSignal.NOOP`.
- **Appends wake the outbox relay on SQLite.** `OutboxPoller.Builder.appendSignal(AppendSignal)`,
  wired by the three integrations: a relay whose last cycle delivered everything it claimed starts
  its next cycle when an append is signalled, at least 10 ms after the last one, instead of after
  `streamrune.outbox.flush-interval`, which stays as the safety net. After a failed cycle, and after
  one that used its drain budget, the relay waits the whole interval, and after a failure of
  delivery it stays on its interval until a cycle delivers again (a failed claim, the store's
  failure, does not keep it there); retry delays, backoff, leases and ordering are as configured.
- **Native image registration.** The three integrations register the two SQLite backend classes for
  reflection, the SQLite schema scripts as resources and the instance guard's foreign downcalls;
  the Quarkus integration also registers the constructor of the driver class `org.sqlite.JDBC`,
  which a pool that names its driver creates by name. A native image of a whole Quarkus
  application on SQLite (a HikariCP pool that names its driver, no Agroal) was built with GraalVM
  CE 25.0.1 and run; Spring Boot and Micronaut native images of a SQLite application have not been
  built. Pass `--enable-native-access=ALL-UNNAMED` to `native-image` as well.
- **`BackendStores.releaseConnections()`.** A shutdown step that returns every connection a backend
  holds for its lifetime to the application's pool; the stores stay usable (a write borrows a
  connection for itself) and the backend keeps its instance guard until `close()`. A no-op by
  default; the SQLite bundle returns its write connection, and `SqliteDatabase.releaseWriteConnection()`
  does the same for a handle the application opened. The Quarkus integration calls it on shutdown,
  also after a refused start, because Arc may destroy the `DataSource` before the bundle.
- **Limit of concurrent appends.** `streamrune.event-store.max-concurrent-appends` (default `4`, at
  least `1`; on Spring, Quarkus and Micronaut, `maxConcurrentAppends` on `EventStoreOptions`, the
  factory and the builder) caps the appends of one event store in the database. Further appends wait
  without a connection. Size the pool for at least this value plus one. Meters:
  `streamrune.events.append.permit.wait` and `streamrune.events.append.retries`.
- **Group commit (opt-in).** `streamrune.event-store.append-mode` (`single-flight`, the default, or
  `group-commit`; `appendMode(AppendMode.GROUP_COMMIT)` on the factory, the builder and
  `EventStoreOptions`) selects how a PostgreSQL event store sends its appends. In group-commit mode
  one platform thread per store, `streamrune-append-batcher-<n>`, commits the appends that queued
  while its previous batch ran as one transaction with one flush, at most 128 appends or 4,096
  events per batch and without a timer; it holds one pool connection at a time, and
  `max-concurrent-appends` does not apply (a value you set logs one WARN). Each append is decided on
  its own and gets the outcome, offsets and exceptions of single flight. An append without a key
  with the same stream and expected version as an append without a key in the batch follows it. When
  a batch loses its session around the commit, every append of the batch fails with an unknown
  outcome and the batch is not sent again: keyed appends replay from the recorded result, unkeyed
  ones carry the risk of single flight for up to 128 appends at once. In a local measurement with a
  0.63 ms flush, one store committed 7,523 appends per second with 32 clients and 12,497 with 128,
  against about 1,240 with single flight, and 0.96 of single flight's rate with one client.
  `PostgresEventStore` is `AutoCloseable`, and `PostgresEventStoreFactory.create()` returns it as
  such; the integrations, the `StreamRune` facade and a `BackendStores` bundle close the stores they
  create on shutdown. A closed store, a stopped batcher and a failure of the batcher's own fail an
  append with an `EventStoreException` caused by an `SQLException` (`55000`, `XX000`), so a saga's
  forward command is retried, not compensated. The SQLite backend refuses `group-commit` at startup.
  Meters: `streamrune.events.append.batch.size`, `streamrune.events.append.batch.deferred`,
  `streamrune.events.append.batch.redecided`, `streamrune.events.append.batch.split` and
  `streamrune.events.append.outcome.unknown`. See
  [Group commit](docs/guide/production.md#group-commit-opt-in).
- **`StoreBusyException`.** A subtype of `EventStoreException` in `streamrune-core` for an operation
  whose lock or permit was not granted in time; nothing was stored and the same operation can
  succeed later. It keeps the `SQLException` that reports the refusal as its cause, so every
  consumer reads it as transient. SQLite throws it for a write lock not granted within
  `busy_timeout` (`SQLITE_BUSY`, `SQLITE_BUSY_TIMEOUT`, `SQLITE_BUSY_RECOVERY`), PostgreSQL for an
  append past its deadline (see Giving up above). `SQLITE_LOCKED` and an interrupted append wait
  stay a plain `EventStoreException`. The `errorType` a dead-letter entry records for a busy failure
  is `org.streamrune.core.StoreBusyException`.
- **One canonical name per class, aliases for former names.** `SimpleEventTypeRegistry.Builder`
  refuses a second canonical name for a class; `registerEventAlias(formerName, class)` registers a
  name that is read and never written, and `build()` refuses an alias whose class has no canonical
  name. Every name is checked when it is registered: non-blank, at most 255 code points, and no
  control character. A rename ships in two releases: the new name as an alias first, then swapped
  with the canonical one (production guide, "Rolling out an event-schema change").
- **Sealed hierarchies.** `registerSealed(root)` registers every leaf of a sealed event hierarchy,
  through every sealed level, under its simple name, and `registerSealed(root, naming)` under the
  name a function gives each leaf, so two nested records with one simple name can be registered.
- **The test kit names events through a registry.** `TestEventTypes.simpleNames()` is a registry
  for a command bus in tests that names any class by its simple name and resolves the names it has
  handed out. `InMemoryCommandBus.Builder` takes an optional `eventTypeRegistry(registry)` and
  names every event through it, by its simple name (`TestEventTypes.simpleNames()`) without one;
  an event the registry has no name for fails the command with `UnregisteredEventClassException`
  before the store is called. `SagaEnvelopes` and `SagaFixture` name an event by its simple name
  (`TestEventTypes.simpleName(type)`).
- **`StoredNamesAssertion` and `CommandNamesContract` in the test kit.** The assertion compares a
  bus's `commandTypes()` and an `EventTypeRegistry` with a names file the application commits, and
  names the pin or alias line that fixes a mismatch.
- **Sagas of a type nothing drives refuse the start.** `SagaStore.storedSagaTypes()` and
  `SagaDeadLetterStore.storedSagaTypes()` (the sets of stored saga types, read on PostgreSQL and
  SQLite one index probe per type; both baselines index `saga_dead_letters.saga_type` for it,
  `idx_saga_dead_letters_type`) are optional, implemented by the PostgreSQL, SQLite and in-memory
  stores and forwarded by the test kit's fault-injecting stores; the check counts the sagas of a type
  nothing drives with `SagaStore.countByStatus`. `SagaTypeOwnership.requireNoUnclaimedRows`, run by
  the Spring, Quarkus and Micronaut integrations at startup, refuses a start while a saga that is
  not over, or a saga dead-letter entry, is stored under a type no `SagaRunner` of the application
  drives — unless the property `streamrune.saga.other-service-types` lists it, or another process
  holds its lease live (`SubscriptionLeadership.heldByAnother`, read by `LeaseBasedLeadership` on
  the database clock; `NOOP` answers `false`). The refusal names each type with its sagas per status
  that are not over and whether it has dead letters, says whether a lease was asked, and prints the
  property line that lifts it; ended sagas alone are logged at `WARN`. The integrations run it after
  the schema migration, and a store whose saga types cannot be read (an unreachable database, a
  missing schema) refuses the start. It reads every saga store and saga dead-letter store of the
  application, beans and the stores the runners were built with, each once, and checks a type a
  runner drives in the stores no runner of it reads, refusing such rows as waiting "in a saga store
  no SagaRunner of <type> reads". The refusal tells a rollback across a rename to restore the saga's
  subscription name first (a rename renames the saga's subscription with the saga), and the return
  of the new name's release to discard the collision entries the old release wrote rather than list
  the old name. A type admitted on another process's live lease is stranded once that process stops:
  the integrations register `SagaTypeOwnership.watchUnclaimedRows` as the health component
  `saga-types` (`SagaTypeWatch`, `BackgroundRelayHealthContributor.registerSagaTypeWatch`), computed
  when the health is read and at most once a minute. It reports a type once two reads in a row find
  it stranded, so one read in a lease hand-over gap raises nothing: `DEGRADED`, the types in its
  detail `strandedSagaTypes` (`BackgroundRelayHealthContributor.ComponentHealth.details()`), and an
  `ERROR` naming them. `SagaTypeOwnership.requireTimeoutRunnersMatchTheirSagas` refuses a timeout
  runner of another state class and logs a `SagaTimeoutRunner` bean of a type no `SagaRunner` bean
  drives (it returns the `SagaType`s of those). `SagaDeadLetterReplayer.sagaType()` is public. The
  guide page gives the drain-and-switch of a saga name change and the rules for adding and removing
  a saga type, and procedure 2d of the production guide's rollout section repeats them.
- **Contract suites.** `streamrune-test` adds contract suites for `DeadLetterQueue`,
  `ProjectionDeadLetterStore`, `AuditStore`, `EventAuditStore`, `CommandAuditQuery`,
  `EventAuditQuery`, `ComplianceReportQuery`, the crypto key store and `ForgottenSubjectStore`, and
  extends `ProjectionRepositoryQueryContract` with the text semantics of numbers, booleans, `null`
  and mixed types. Each runs on PostgreSQL, SQLite and the in-memory stores where they exist.
  `EventStoreContract`, `CommandInboxContract`, `OffsetStoreContract`, `OutboxStoreContract`,
  `SagaStoreContract`, `SagaDeadLetterStoreContract`, `DeadLetterQueueContract`,
  `ProjectionDeadLetterStoreContract`, `ProjectionRepositoryQueryContract`, `AuditStoreContract` and
  `EventAuditStoreContract` have storage-outage cases: a suite whose store overrides
  `supportsStorageOutage()` and `storeWithFailingStorage(StorageFailure)` checks that every read and
  write of a store whose data source fails, with an `SQLException` (`StorageFailure.CHECKED`) or an
  unchecked exception (`StorageFailure.UNCHECKED`), throws `EventStoreException` with an
  `SQLException` in its cause chain; the PostgreSQL and SQLite suites run them.
  `AtomicBatchProcessorContract` checks that the updater's exception reaches the caller of
  `executeAtomically` and `executeReplay` as the same instance, and that an after-commit action that
  throws leaves the batch committed (`rethrowsAfterCommitFailures()`, `true` for
  `InMemoryProjectionRepository`, which rethrows it so that a test sees it).
- **`AtomicBatchProcessorContract.locksPerProjection()`.** A store whose write lock spans every
  projection returns `false`, which skips the one case that needs a lock per projection.
- **`ForwardingCommandBus` in `streamrune-core`.** The base class of a production `CommandBus`
  decorator: it forwards every method of the interface to the wrapped bus on the calling thread, the
  `default` methods and the wiring probes (`supportsIdempotentExecution()`,
  `sagaFenceStorageIdentity()`) included, and forwards a method added in a later release as well,
  so `SagaRunner`, `SagaTimeoutRunner` and the dead-letter retry runner accept a decorator that
  extends it wherever they accept the wrapped bus.
- **Fault-injecting decorators in the test kit.** `FaultInjectingEventStore`,
  `FaultInjectingSagaStore`, `FaultInjectingSagaDeadLetterStore`, `FaultInjectingDeadLetterQueue`,
  `FaultInjectingOffsetStore`, `FaultInjectingProjectionDeadLetterStore`,
  `FaultInjectingOutboxStore` and `FaultInjectingCommandBus` (built on `ForwardingCommandBus`)
  forward every method of their port and inject the faults of a `FaultSchedule`.
- **A startup check for command constraints.** With `streamrune.validation-enabled` (default
  `true`), `CommandValidationStartupCheck` refuses the start when a registered command type, or a
  permitted subtype of a sealed one, declares Jakarta constraints that nothing would check: on
  Spring Boot and Quarkus without a Bean Validation provider (the refusal carries the bootstrap
  failure); on Quarkus when the command validation interceptor's validator does not know the
  command's constraints, as `quarkus-hibernate-validator` does not know those of a class outside
  Quarkus' index (the refusal names the remedy for the command's module and its supertypes'); on
  Micronaut without a bean introspection, with a constraint or cascade on a type argument, or one
  inherited from an interface, compiled without `micronaut-validation-processor`, or with a
  constrained field the introspection exposes as no property. A constraint of a subtype that is
  neither registered nor permitted by a sealed registered type is not seen. On Spring Boot and
  Quarkus without a provider, a registered interface or abstract class that is not sealed is named
  in a `WARN`; with no constrained command, the start logs one `INFO` line. In a native image the
  check reads only the members registered for reflection.

### Changed

- **Live subscription factory.** `ContinuousProjectionRunner.SubscriptionFactory#create` takes a
  fourth argument, `OffsetStore checkpoints`: the checkpoints of the run (its `CheckpointTarget`'s,
  or the runner's own). A factory-built subscription must read and save through it, never through
  an offset store the factory captured. `SubscriptionHealthContributor#register(name, subscription)`
  keeps a checkpoint source the four-argument `register` gave the name, so a subscription that
  registers itself leaves a routed projection's lag on that projection's own checkpoint.
- **Saga dead letters keyed by saga type.** The unique key of `saga_dead_letters` is `(saga_id,
  saga_type, event_offset)`, and `InMemorySagaDeadLetterStore` keys its entries the same way: two
  saga types that derive the same `SagaId` keep one dead-letter entry each at an offset, so a hold
  or a poison record of one type never replaces the other type's entry, and
  `SagaDeadLetterStore.publishShieldedIfAbsent` keeps only an entry at its full key.
- **One flight.** An append, plain or keyed, is one multi-statement batch that ends with its own
  `COMMIT`. The global write lane is taken after every check, and no client round trip happens
  while it is held. The outbox and audit entries are written in the statement that writes the events. In a
  local measurement (PostgreSQL 17 in Docker, a simulated round trip of about 0.35 ms, outbox and
  audit on) one store commits about 3,100 to 3,400 single-event appends per second with 8 to 128
  clients, against 450 to 480 with one round trip per statement; the disk's flush and the round trip
  move the number. The SQLite backend keeps its write lock.
- **Global write lane.** An append takes its offsets under a row lock: the baseline creates
  `global_offset_lock`, one row that every append locks (`SELECT ... FOR UPDATE`) and none updates,
  and the function `streamrune_take_offsets(integer)`, which takes the lock, reads
  `max(event_stream.global_offset)` through `event_stream_pkey` after the grant and returns the last
  offset of the append's block; both append modes call it once per flight, in the statement that
  writes the events. The lane leaves no row version behind, so a snapshot another session holds
  open does not slow appends. Offsets stay dense and commit-ordered, also with both modes on one
  database. `initializeSchema()` freezes the lock row after the baseline created it and checks
  that it is frozen; a start that could not freeze it logs a WARN and the next start tries again.
  A role needs `SELECT` and `UPDATE` on `global_offset_lock` and `EXECUTE` on the function. A row
  written by hand calls the function once, in a CTE, under READ COMMITTED; it refuses a count below
  1 and any other isolation level (SQLState `SR415`), and offsets start at 1 whatever rows below 1
  are stored. A collision on `event_stream_pkey`, which only a row written outside the function
  can cause, is an `EventStoreException` that names its causes; the
  same append sent again takes the offsets after that row. `SchemaValidator` refuses a schema whose
  lock row is missing, whose role cannot lock it, whose function is missing, not `VOLATILE`
  returning `bigint` with `SET enable_seqscan = off`, or not executable, and one whose
  `subscription_checkpoint` (or a `readmodel_checkpoint` in the same schema) is above the highest
  stored offset.
- **`streamrune_raise`.** The PostgreSQL event-store baseline creates the function
  `streamrune_raise(text, text, text)`, through which an append reports a failed check.
  `SchemaValidator` refuses a schema whose function is missing, not a `VOLATILE` function returning
  `boolean`, or not executable by the connected role; a runtime role needs `EXECUTE` on it where the
  default grant to `PUBLIC` was revoked.
- **Command inbox offsets.** On PostgreSQL a `command_inbox` row keeps the number of events its
  command appended (`event_count`), and `PostgresCommandInbox.find` reads their offsets from
  `event_stream`.
- **Waits outside the database.** An append whose idempotency key or saga fence lock another
  transaction holds is refused and sent again after a pause (1 ms doubling to 50 ms) that holds no
  permit, connection or lock.
- **Size of one append.** All values of an append's events, outbox and audit entries together must
  stay below 1 GB, the server's limit of one `Bind` message; a larger append fails with SQLState
  `22023` and stores nothing.
- **Giving up.** All waits of one append share one deadline, the statement timeout. Past it the
  append fails with a `StoreBusyException`, interrupted in a wait with a plain
  `EventStoreException`; either names what it waited for (an append permit, its idempotency key, its
  saga's fence lock) and is caused by an `SQLTimeoutException` with SQLState `57014`. Nothing is
  stored, and a saga's forward command is retried, not compensated. A group-commit append past its
  deadline fails the same way.
- **Transaction bound.** `transaction_timeout`, one second above the statement timeout, bounds
  an append transaction as a whole (SQLState `25P04`), so a silent client holds a saga's fence lock
  at most that long. Keep the driver's `socketTimeout` above it: the event store logs a WARN at
  startup when a borrowed connection's network timeout is 0 or not above the statement timeout
  plus one second.
- **Interrupts.** An interrupt does not cut a sent append off. On a virtual thread the flight is
  executed by a helper virtual thread, where the caller's thread locals (`MDC`, the parent of a JDBC
  span) are not visible.
- **Server log.** A refused append is a server error (`SR409` to `SR414`), which PostgreSQL logs
  with its statement text. `ALTER ROLE <app> SET log_min_error_statement = 'fatal'` keeps the text
  out of the log; with `preferQueryMode=simple`, where the text holds the values, it is required.
  The statement that waits for the lane carries the events' data as its parameters, so a server
  that logs slow statements or runs `auto_explain` logs them too: set `log_parameter_max_length = 0`
  and `auto_explain.log_parameter_max_length = 0` for the role, and leave
  `log_parameter_max_length_on_error` at `0`. Two appends to one stream that pass the version check
  together end in a `23505` for the later one, whose `DETAIL` line names the stream's key;
  `log_error_verbosity = 'terse'` for the role leaves `DETAIL`, `HINT`, `QUERY` and `CONTEXT` out
  of the log.
- **A null snapshot version is refused up front.** On PostgreSQL, `saveSnapshot` with a null
  version fails with `NullPointerException("version is required")` before any serialization or
  connection, as on SQLite, also when the state would have been refused later (an unregistered or
  mismatched state class, an invalid type name, a serialization failure).
- **A negative `global_offset` reads as a corrupt row.** On PostgreSQL, an otherwise readable
  `event_stream` row with a negative `global_offset` (only reachable by hand-written SQL) reads
  as `EventDeserializationException`, after event-type resolution, as on SQLite.
- **Store beans declared with their interface types.** On all three integrations the framework's
  command inbox (`CommandInbox`), saga dead-letter store (`SagaDeadLetterStore`), event audit store
  and query (`EventAuditStore`, `EventAuditQuery`) and projection dead-letter store
  (`ProjectionDeadLetterStore`) beans are declared with the interface, not the PostgreSQL class. On
  Spring the default read-model store (`ReadModelStore`) and the offset store (`OffsetStore`) are
  too, as on Quarkus and Micronaut, and on Micronaut the event store factory
  `postgresEventStoreFactory` is declared as `EventStoreFactory`, not `PostgresEventStoreFactory`. A
  lookup, an injection point or a bean condition by the PostgreSQL class does not find them. On
  Quarkus the inbox, the saga dead-letter store, the event audit store and query and the projection
  dead-letter store are one instance each, shared by every injection point.
- **A store the event store cannot write in its append fails the start.** The event store writes the
  outbox, the command inbox and the event audit store in the transaction of its append, so an
  `OutboxStore` paired with an `OutboxEventMapper`, a `CommandInbox` or an `EventAuditStore` bean
  that is not the backend's own type fails when the framework's event store factory is built, with
  an `IllegalArgumentException` ending in `build it from this backend's BackendStores`. The three
  integrations refuse it the same way.
- **The beans the event store takes are found by their interfaces.** The command bus and the event
  store take the same `CommandInbox` bean, so an application's `CommandInbox` bean of the backend's
  type is the event store's inbox too, whatever type its bean method declares. An application's
  `EventAuditStore` bean is wired into the event store whether or not `streamrune.event-audit-enabled`
  is set. On Spring and Quarkus an outbox store bean declared as `OutboxStore` reaches the event
  store, not only one declared as `PostgresOutboxStore`.
- **Retention sweepers follow the backend's stores.** The outbox retention sweeper runs for any
  `OutboxStore` bean on all three integrations, so an outbox store built with
  `stores.outboxStore(...)` and declared as `OutboxStore` is pruned, as is one declared as
  `PostgresOutboxStore`. On Spring, as on Quarkus and Micronaut, the
  inbox and saga dead-letter sweepers sweep an application bean declared as `PostgresCommandInbox`
  / `PostgresSagaDeadLetterStore`, and otherwise the backend's own store from `BackendStores`
  whenever a `DataSource` exists: an application bean that returns `stores.commandInbox()` keeps
  its sweeper, and an application store of another type is never swept. On Quarkus the WARN that
  no saga dead-letter sweeper exists fires only without a `DataSource`, and names that case.
- **Two unqualified inboxes on Quarkus.** With two unqualified `CommandInbox` beans on
  Quarkus, the event store gets no inbox, as the command bus gets none, and not the
  framework's PostgreSQL inbox.
- **Micronaut eager singletons.** With `eagerInitSingletons`, creating the default read-model store
  bean opens the `BackendStores` bundle and creates the crypto engine; the store itself is created
  only when the stores are selected, and opening the bundle touches no table.
- **Outbox warning.** With only one of an `OutboxEventMapper` and an `OutboxStore` bean, the `WARN`
  asks for "an OutboxStore", and on Spring and Quarkus it
  also fires for an outbox store of another type without a mapper.
- **Crypto engine resolution.** Every framework store bean takes the `CryptoEngine` through the
  `BackendStores` bean. Several `CryptoEngine` beans with none marked primary fail once, when the
  bundle opens, with one message naming the event store, the saga store and the default read-model
  store, and not one message per store; the failure can surface through whichever store bean is
  created first, and on Quarkus through `StreamRuneConfigValidator`'s lookups at startup. On
  Micronaut, two engines fail the start also when the application supplies its own event store
  factory and command bus, because the retention sweepers open the bundle. An application
  `CryptoEngine` bean that injects a framework store is a circular dependency.
- **Retention sweepers wait for a sweep in flight on `close()`.** The outbox, inbox, command
  dead-letter and saga dead-letter retention sweepers interrupt their thread and wait up to 30
  seconds for a running sweep to return, on PostgreSQL too, so a store closed after its sweeper is
  never written by a sweep that outlived the close. With all four mid-sweep, shutdown can take about
  two minutes. A sweep that does not end in time logs a WARN. A sweep whose store swallows the
  interrupt (a pool or a driver that catches it and returns normally) ends the sweeper's thread
  when it returns, instead of sleeping out the sweep interval. A saga compensation-retry sweeper
  checks for a stop before every re-drive of a batch, not only between batches.
- **Retention deletes stop between batches.** `CommandInbox.deleteProcessedBefore`,
  `DeadLetterQueue.deleteOlderThan`, `OutboxStore.deleteDelivered`, `OutboxStore.deleteSkipped` and
  `SagaDeadLetterStore.deleteOlderThan` take a `StopSignal` (`org.streamrune.core`) beside the
  cutoff and consult it before every batch. The PostgreSQL, SQLite and in-memory stores delete in
  batches of 1000, each committed on its own, so a stopped purge leaves whole batches deleted and
  the next call continues with the rest. A retention sweeper passes a signal that turns `true` once
  `close()` releases its thread, also when the store cleared the interrupt flag (Agroal on a
  virtual thread catches the interrupt while it waits for a connection, retries, and clears the
  flag), so `close()` waits for the batch in flight instead of the rest of a long purge, and logs
  how many rows the stopped purge deleted. A stop during the outbox's DELIVERED sweep skips its
  SKIPPED sweep. The contract suites check both stops and take the store's batch size from
  `retentionDeleteBatchSize()`.
- **Quarkus opens the backend's stores at startup.** With a `DataSource` (every Quarkus application
  with Agroal has one), the `BackendStores` bean is created by a startup observer that runs after
  the startup validators, on PostgreSQL too: the `CryptoEngine` lookup and its ambiguity check, the
  metrics and the tracing are resolved at startup instead of at the first use of a store. On
  PostgreSQL no database is touched. Micronaut checks the stores in a startup listener after its
  validators; Spring creates the bean with the other singletons.
- **Quarkus stops the framework around the application's stop.** The framework's observers of
  `ShutdownEvent` and of `@BeforeDestroyed(ApplicationScoped.class)`, which also stop the
  framework's threads when the container shuts down after a refused start, run in two steps around
  the application's observers at the default priority: at `Interceptor.Priority.LIBRARY_BEFORE +
  100` the saga compensation-retry sweepers, which follow the lease of the saga's subscription, and
  the SSE event feed stop; at `Interceptor.Priority.LIBRARY_AFTER + 500` `StreamRuneLifecycle`
  stops its runners and then closes the subscription leadership and the command bus. A saga's
  subscription the application stops on either event keeps its lease and the command bus until its
  last batch ends, and a sweeper ends the re-drive in flight and starts no other before the
  subscription gives the lease up.
- **Spring health reads the head through the `EventStore` bean.** `StreamRuneHealthIndicator`
  reports `eventStore.lastGlobalOffset` from `EventStore.lastGlobalOffset()`, as the Quarkus and
  Micronaut checks do, so the detail is the same on every backend. The check reports no
  `eventStore.lastEventTimestamp` detail on any backend, and without an `EventStore` bean the check
  reports no `eventStore.*` detail. The constructor takes the `EventStore` third and the relay
  contributor fourth.
- **Backend-neutral messages.** The WARN of all three integrations when a cached crypto engine has
  no forget signal asks for "a DataSource on the selected backend's database"; the Quarkus failure
  to build the key-store engine names the backend ("Failed to build the postgres key-store
  engine"); the Quarkus WARN that no saga dead-letter sweeper exists names "the framework's own saga
  dead-letter store".
- **Leadership default in the configuration metadata.** Spring's and Micronaut's metadata for
  `streamrune.subscription.single-active-consumer.enabled` declare no default, because it depends on
  the backend (`true` on `postgres`, `false` on `sqlite`); the value a PostgreSQL application gets is
  `true`.
- **`CachedCryptoEngine` waits at most 250 ms for a lock stripe on a cache miss.** Past that, the
  decrypt calls the engine without the stripe and caches nothing, instead of waiting without bound
  behind an erasure of a subject on the same stripe. An interrupted wait takes the same path. It
  refuses a `null` subject in `deleteKey`, `reinstate` and `isKeyAvailable` with
  `IllegalArgumentException`.
- **The stores check their arguments as their interfaces document.** On PostgreSQL and in memory: a
  negative `maxCount` of `EventStore.readGlobalStream` and `readStream` fails with
  `IllegalArgumentException` before the query; the dead-letter queue, the projection dead-letter
  store, the audit stores and queries and the forgotten-subject stores refuse `null` arguments and
  non-positive limits up front; publishing a dead-letter `commandId` the queue already holds fails
  with `EventStoreException` and keeps the stored entry, in memory as on PostgreSQL; the in-memory
  event audit store refuses a duplicate `eventId` with `EventStoreException`, storing nothing of the
  batch; a `PostgresReadModelStore` named `default` is refused.
- **A value no backend can store is the caller's error.** An append or a snapshot save whose events
  or state hold a string with U+0000, a number PostgreSQL's `numeric` cannot hold, or a number the
  store's `ObjectMapper` would not read back (`1E+1000` under Jackson's defaults, which PostgreSQL
  returns as 1001 digits) fails with `UnstorableValueException`, an `IllegalArgumentException` whose
  message names the event and the place of the value (a JSON Pointer of declared property names
  and indexes, `*` for a map key) and carries none of the client's data. It fails before
  anything is written, before any `@Encrypted` field is encrypted, and the same on PostgreSQL, on
  SQLite and in memory; the plaintext of an `@Encrypted` field is held to the same rules, and its
  stored text, the ciphertext in Base64, to the string limit, by the bound
  `CryptoEngine.maxCiphertextLength` gives (every shipped engine gives its own). The
  command bus neither dead-letters such a command nor counts it toward the circuit breaker: map it
  to `400`. An outbox entry whose payload is not JSON PostgreSQL's `jsonb` stores fails the append
  the same way. A command dead-lettered for another reason whose payload no queue could store is
  recorded metadata-only, with a JSON `null` payload.
- **One append's bad audit time fails only that append.** With an event audit store on PostgreSQL,
  an event whose timestamp is too far from 1970 for a count of microseconds fails its append with
  `EventStoreException` ("Failed to save event audit entries") before anything is written, also in
  group-commit mode, where it is refused before it joins a batch: the other appends get their own
  outcome, as in single-flight mode. The same holds for an audit time before 4714-11-24 BC, the
  earliest a `TIMESTAMPTZ` holds. On PostgreSQL and on SQLite an audit time too far from 1970 for a
  count of microseconds, and an outbox entry without a stream on a `STRICT_PER_AGGREGATE` channel,
  are refused before any `@Encrypted` field of the append is encrypted, so the refused append
  creates no subject key. A batch that fails before it is handed to the database is not counted
  in `streamrune.events.append.outcome.unknown`: a failure of the batcher's own there fails its
  appends as not stored (`A batch of appends failed before it was sent`), and a connection lost
  there fails them, followers included, with that connection's failure, which is not sent again.
- **Schema initialization runs at READ COMMITTED.** The Flyway runs of the event-store, crypto
  and read-model series use READ COMMITTED whatever the default isolation of the pool or the
  database is, and give each connection back with its own isolation. Under a default of
  SERIALIZABLE or REPEATABLE READ, replicas that start together on a new database all start and
  apply each series once.
- **A failed data export keeps its failure.** When a collector of `ExportSubjectDataService` fails
  and writing the FAILURE audit row throws as well, an `Error` included, the export still throws
  the collector's failure (`GdprExportException`, or the collector's `Error`), with the audit
  store's failure added to it as suppressed.
- **SQLite under `--illegal-native-access=deny`.** When the JVM denies the sqlite-jdbc driver
  native access and `SqliteDatabase.open` or `SqliteBackend.verify` makes the JVM's first SQLite
  connection (Spring Boot's pool, which connects on first use, or a `DataSource` that connects on
  demand), they fail with `SqliteGuardException` naming `--enable-native-access=ALL-UNNAMED`, as for
  the instance guard, and so they do for a later connection after the driver failed to load its
  library in this JVM. A pool that connects when it is built (`new HikariDataSource(config)`,
  Micronaut's pool) fails there first, with HikariCP's `PoolInitializationException` "Failed to
  initialize pool: Error opening connection", caused by `IllegalCallerException: Illegal native
  access from an unnamed module (…sqlite-jdbc…)`. Either way, start the JVM with
  `--enable-native-access=ALL-UNNAMED`.
- **An erasure writes `forgotten_subjects.key_created_at`.** `PostgresCryptoEngine.deleteKey` and
  `JdbcForgottenSubjectStore.forget(subjectId)` insert the tombstone with the statement of
  `forget(subjectId, keyCreatedAt)`, binding `key_created_at` to NULL when there is no evidence of
  the erased key's creation. On the shipped schema (the column is nullable with no default) the
  stored row is the same. A hand-made `forgotten_subjects` table without that column,
  used with `validateSchema(false)`, fails the erasure; the shipped crypto baseline and the DDL
  of the `streamrune-postgres-crypto` README have it.
- **One rule for what a store wraps.** The PostgreSQL and SQLite stores (event store, outbox, saga
  store, dead-letter queues, audit stores and queries, checkpoints, command inbox, read-model
  repositories) report a failure of the storage (borrowing a connection, a statement, binding or
  decoding a value, the commit) as `EventStoreException` with the original as its cause. A check of
  an argument or of the store's state before any I/O throws `IllegalArgumentException`,
  `NullPointerException` or `IllegalStateException`, unwrapped. An unchecked exception from the
  store's own code between storage calls, and an unchecked failure of a statement on an
  instrumented or proxied connection, reach the caller unchanged; a projection classifies such a
  failure as poison, not as transient. The `EventStoreException` javadoc states the rule.
- **An unchecked failure of the `DataSource` is a storage failure.** Every store borrows its
  connections through one helper that turns an unchecked exception of the application's
  `DataSource.getConnection()` (a closed pool, a routing, lazy or transaction-aware proxy) into an
  `SQLException` with it as the cause. So a store reports it as `EventStoreException` with an
  `SQLException` in its chain, and the retry classifiers of the framework read it as a failure a
  retry may heal: a command counts it toward the circuit breaker, a projection retries it, a saga's
  forward command is tried again instead of compensated (unless the data source's failure is, or
  is caused by, an `IllegalArgumentException`, which that classifier reads as permanent). A
  checked exception the data source lets out undeclared, and a `null` connection, are reported the
  same way. `PgAdvisoryLocker` reports it as `LockException`; a group-commit batch whose borrow
  fails fails its appends that way.
- **A stored row the store cannot decode is a store failure.** A row with a value the types refuse
  (an unknown status, a blank id, a stored offset or a SQLite offset counter below zero, a blank
  stored saga type) is a plain `EventStoreException` whose direct cause is the refusal, with no
  `SQLException` in its chain, on both backends. It is never a top-level `IllegalArgumentException`,
  which a command bus reads as the caller's mistake; a saga's forward command that meets it is
  compensated, not redelivered without bound, and a projection retries it up to its bound. A stored
  event whose type name the types refuse is an `EventDeserializationException`, and a snapshot
  whose stored version the types refuse is not used: the load replays every event. An append whose
  SQLite offset counter cannot be decoded stores nothing. A caller's audit instant the store cannot
  keep is refused with `IllegalArgumentException` before any I/O.
- **A SQLite write from inside the thread's own projection batch is a misuse.** A store write made
  from a projection batch's updater on the batch's own file, without joining the batch, throws
  `IllegalStateException` naming the thread's own batch, with no `SQLException` in its chain (the
  driver's failure is attached as suppressed). It is not retried: an updater that lets it out makes
  the batch poison for the projection's error strategy.
- **A checkpoint save that fails after the updater returned.**
  `PostgresSubscriptionCheckpointProcessor` reports every `RuntimeException` of the checkpoint save
  or the commit after the updater returned as `ProjectionCheckpointSaveException`, except the
  monotonic guard's `ProjectionCommitFencedException`, so an applied batch never reaches skip or
  dead-letter.
- **The crypto backends wrap every failure of their key and tombstone stores.**
  `FileSystemCryptoEngine` reports an unchecked failure of the key directory (a
  `DirectoryIteratorException`, a closed file system) as a bare `CryptoOperationException` with it
  as the cause, in `encrypt`, `decrypt`, `deleteKey`, `reinstate` and `isKeyAvailable`. The AWS KMS
  and Vault engines run every call of their `ForgottenSubjectStore` by the same rule, whatever store
  the application supplied: a `CryptoOperationException` of the store passes unchanged, anything
  else becomes a bare `CryptoOperationException`, a `KeyNotFoundException` or
  `SubjectForgottenException` of the store included (a tombstone store has no key verdict to give,
  so `decrypt` never reads one as an erasure). The messages name the subject by its hash only.
- **An `UnsupportedOperationException` in a SQLite store write is a store failure.**
  `SqliteWriter` reports one the driver or a connection wrapper raises as `EventStoreException`, as
  the probed reads do, so the saga dead-letter replayer does not read it as a store that lacks
  `clearShieldIfDrained`.
- **The registry decides the stored names.** `EventTypeRegistry` names events and snapshot states on
  write as well as on read: `eventTypeOf(Class)` and `stateTypeOf(Class)` return the canonical name
  a class is stored under, beside `resolveEventType` and `resolveStateType`. Their defaults throw
  `UnsupportedOperationException`, so a registry that only resolves names fails loudly when asked to
  name a class. A class without a canonical name is refused with `UnregisteredEventClassException`,
  an `EventStoreException` that a command bus dead-letters and does not count toward its circuit
  breaker. `registerEvent(Class)` and `registerState(Class)` register a class under its simple name.
- **The command bus and the facade take a registry.** `VirtualThreadCommandBus.Builder` requires
  `eventTypeRegistry(registry)` and names every event a decider returns through it; an event class
  the registry has no name for fails the command before the append, so nothing is written and no
  idempotency key is claimed. Built with a decider, the bus refuses a registry that only resolves
  names (its `eventTypeOf` throws `UnsupportedOperationException`) with an `IllegalStateException`,
  so such an application does not start. `StreamRune.Builder` hands one registry to the store it
  creates and to the bus: the one given to `eventTypeRegistry(registry)` (required with a pre-built
  store or a plain `EventStoreFactory`) or the one `registerEventType` / `registerStateType`
  accumulate. Its `build()` refuses both together, and a decider when neither is configured.
- **An application with deciders declares its registry.** The Spring Boot, Quarkus and Micronaut
  integrations declare no `EventTypeRegistry` bean of their own: the event store and the command
  bus take the application's. An application that declares a `DeciderRegistration` bean and no
  `EventTypeRegistry` bean does not start, with the same message on all three; one without deciders
  runs on an empty registry.
- **The stores refuse a name they would not read back.** `PostgresEventStore` (single flight and
  group commit), `SqliteEventStore` and the test kit's `InMemoryEventStore` refuse an append in
  which an envelope carries a name their registry does not resolve to a class the event is an
  instance of: `UnknownEventTypeException` for a name the registry does not know,
  `UnregisteredEventClassException` for a name of another class. Every name is checked before the
  first event is serialized, on the caller's thread, so a refused append writes nothing, claims no
  idempotency key and fails no other append of a group-commit batch. A name under an alias of the
  event's class is accepted. A snapshot is stored under `stateTypeOf` of its state class, and a
  state class the registry has no name for is refused with `UnregisteredEventClassException`.
  `EventStoreContract` checks both for every store.
- **An event class the registry cannot name is an unnamed event.** `VirtualThreadCommandBus` and
  the test kit's `InMemoryCommandBus` raise an `UnsupportedOperationException` from `eventTypeOf`
  as `UnregisteredEventClassException` with the registry's exception as its cause, so the command
  is dead-lettered and not counted by the circuit breaker, and a saga quarantines it. A registry
  builds the refusal of a class it has no name for with `UnregisteredEventClassException.forEvent`
  or `forState`; the constructors take the class, a message and optionally a cause. The guide page
  [Event, command and saga names](docs/guide/advanced/type-names.md) lists the verdicts and the
  remedies.
- **A command is stored under its registered name.** `VirtualThreadCommandBus` names every command
  once, at dispatch, through a `CommandTypeRegistry`: the one given to
  `Builder.commandTypeRegistry(...)` (refused at build when it does not name a command the bus
  routes), or the one it derives from its decider registrations (`DerivedCommandTypes`) — every
  concrete class of a sealed command root and every concrete root under its simple name, with the
  `CommandNames` given to `Builder.commandNames(...)` applied (pins, naming functions of sealed
  roots, aliases). The two builder methods exclude each other; `StreamRune.Builder` passes both
  through, and `commandTypes()` on the bus and the facade answers the registry in use. The bus logs
  the names in use once at `INFO`. That one name is what the command inbox and the dead-letter queue
  store, what `CommandContext.commandType()` carries (so the audit row, the `command/<name>` span
  and the `command.type` metric tag), and what an async command's thread is named after; a class
  moved to another package keeps its name. A command whose class has no name (an implementation of
  a non-sealed root, a subclass of a non-final class, without a `CommandNames.name`) is refused with
  `UnregisteredCommandClassException` before anything is written. A keyed re-send whose row was
  recorded under an alias of its class is answered from the inbox, also when the store's
  claim-loser branch raised the conflict; any other mismatch is an
  `IdempotencyKeyConflictException` (an `IllegalArgumentException`) stamped `KNOWN` or `UNKNOWN`.
  The bus walks the sealed command roots at every build, so a native image must register them for
  reflection whether or not it runs the authorization interceptor or a dead-letter runner.
- **What a bus refuses at build.** Two command classes the derivation gives one name (two classes
  with one simple name, or a naming function's name equal to another class's default) are refused
  with a message naming the class to give `CommandNames.name`; so is a class whose simple name
  starts with `GDPR_` in any letter case or breaks the other name rules, a `CommandNames` entry
  (`name`, `alias` or `naming`) that no decider registration covers, an alias of a class without a
  name, and a name an explicit `CommandTypeRegistry` gives that breaks the rules (a custom registry
  is held to them at dispatch as well). A registration whose interface or abstract root no named
  class implements is logged at `WARN`: every command through it is refused. The test kit's
  `InMemoryCommandBus` derives the same names and takes `commandNames(...)`, so the same refusals
  meet a test bus. A custom store's contract suites meet two new requirements:
  `DeadLetterQueueContract` checks `storedCommandTypes()`, and `EventStoreContract` the type of the
  key conflict (`IdempotencyKeyConflictException`).
- **`CommandContext.commandType()` is the registered name.** An interceptor reads the name the
  command is stored under — the simple class name unless the application names the command
  otherwise — not a name derived from the class on its own.
- **The integrations take the application's command names.** Spring, Quarkus and Micronaut hand a
  `CommandNames` bean, or an explicit `CommandTypeRegistry` bean, to the command bus they build; the
  dead-letter runner reads with the bus's registry. A start-up validator in each
  (`StreamRuneCommandNamesValidator`) refuses two `CommandNames` beans, two `CommandTypeRegistry`
  beans, one of each, a bean that a `VirtualThreadCommandBus` bean was not built with (a bus the
  application builds itself takes the integration's place, so the bean would be unused), a bus built
  with another instance of the bean (beans are compared by instance: a bean that is not a singleton,
  or a copy given to the builder), a `CommandNames` bean without any command bus, and two buses that
  name one command class differently or give one name to two classes; every bus is checked whatever
  its qualifiers. Over a decorator bus the runner reads with the `CommandTypeRegistry` bean, else
  the one `VirtualThreadCommandBus` bean's registry, and the start is refused when there is neither
  or several buses; on Quarkus, two `@Default` command buses refuse the runner's start.
  `DeadLetterRetryRunner.commandTypes()` returns the registry a runner reads with. The integration
  TCK states these rules.
- **The dead-letter runner reads the bus's registry.** The runner takes the registry of the
  `VirtualThreadCommandBus` or `StreamRune` it replays on, and needs `commandTypeRegistry(...)` for
  any other `CommandBus` (refused when it disagrees with the bus's). An entry whose stored name no
  registered command answers to executes nothing and counts no attempt
  (`RetryOutcome.UNKNOWN_COMMAND_TYPE`, metric `streamrune.dlq.unknown_command_type`, one `WARN` per
  poll); at start the runner names such stored names at `ERROR`
  (`DeadLetterQueue.storedCommandTypes()`). A replay whose command targets another stream than its
  entry is refused before anything runs. The `command.type` tag of the dead-letter metrics is the
  stored name.
- **An entry of another command bus counts no attempt.** An entry whose name the runner's bus
  resolves and whose command it does not route (`NoDeciderException` or
  `UnregisteredCommandClassException` for the replayed command's class) — an entry another bus of
  the application dead-lettered, with one `CommandTypeRegistry` naming the commands of every bus —
  executes nothing and counts no attempt (`RetryOutcome.NOT_ROUTED`, one `WARN` per poll), on the
  schedule and on an operator's `retry`, so it is never exhausted nor discarded under
  `discardAfterMaxRetries`. On a `VirtualThreadCommandBus` or a `StreamRune` the runner reads the
  bus's deciders and answers before the dispatch, so the bus counts no failed command for it. The
  same outcome answers a command whose decider the release does not register, and a decorator
  runner's registry naming a class the bus behind it does not. A `DeadLetterRetryRunner` on the bus
  that routes it, built with the application's `SubscriptionLeadership`, replays it. The
  start-up `ERROR` of unanswered names says that another bus may route them, and tells a pin (in
  the release that renames) from an alias (once a release stored the new name).
- **A saga declares its name.** `SagaOrchestrator.sagaType()` and `SagaDecider.sagaType()` are
  abstract: a saga returns a constant `SagaType`, and its rows, its saga dead-letter entries, the
  origin of the events its commands produce (`EventMetadata.sagaOrigin().sagaType()`), its lease
  (`saga:<sagaType>`), its metric tag and its health components carry that name. Renaming or moving
  the state class changes nothing stored. Each runner reads `sagaType()` once, when it is built,
  refuses a saga that returns `null` or throws, and a timeout runner claims the sagas its decider
  names (`sagaRunner(...)` of another name or another state class is refused).
  `SagaRunner.sagaType()`, `SagaTimeoutRunner.sagaType()` and
  `SagaCompensationRetrySweeper.sagaType()` are public. A saga name matches
  `^[a-z][a-z0-9._-]{0,99}$` (`SagaType.SYNTAX`, `SagaType.MAX_LENGTH` = 100), applied by the
  `SagaType` constructor at every door (a declaration, an origin read from event metadata, a row
  read from a store); the PostgreSQL baseline declares `saga_state.saga_type` and
  `saga_dead_letters.saga_type` as `VARCHAR(100)`, the SQLite baseline as `TEXT` with the length in
  the constraint, both with the `CHECK` constraints `saga_state_saga_type_syntax` and
  `saga_dead_letters_saga_type_syntax` (on SQLite also refusing an embedded NUL), and both schema
  validators require them with that definition. `SagaTypeOwnership.requireOneRunnerPerSagaType` also
  refuses two runners that declare one name over two state classes, and
  `SagaTypeOwnership.requireTimeoutRunnersMatchTheirSagas` a timeout runner that declares a saga
  runner's or another timeout runner's name over another state class. A saga name is unique per
  database. The test kit's `SagaEnvelopes` takes the saga's `SagaType`, `SagaFixture` reads it from
  the runner, `InMemorySagaStore.load` refuses a state that is not of the class asked for (as the
  JSON binding of the database stores does), and `StoredNamesAssertion.sagas(orchestrators)` and
  `StoredNamesAssertion.sagaDeciders(deciders)` compare the saga names with the names file (`saga
  <name>`), taking the orchestrator and the decider of one saga as one name.
- **The saga name is in the saga's idempotency keys.** Forward commands are keyed
  `saga:<sagaType>:<sagaId>:<offset>:<index>` and compensation commands
  `saga:<sagaType>:<sagaId>:episode:<version>:comp:<index>`, so two saga types that derive one saga
  id never share a key in the command inbox.
- **The saga name is in the saga's reserved correlation id.** The reserved correlation id of a
  saga's work is `streamrune:saga:<sagaType>:<sagaId>`, so a log line, an audit row, and an outbox
  message whose mapper copies the event's correlation id name the saga and its type.
- **A naming mistake in a saga step quarantines the saga.** A saga's forward command that fails
  with `UnregisteredEventClassException` (an event class without a name) or
  `UnknownEventTypeException` (a stored name of the command's aggregate this release does not
  resolve, or a name the event store's registry does not know on the append) takes the poison path:
  the triggering event becomes a saga dead-letter entry, the saga is `FAULTED`, its later events are
  held, and nothing is compensated; the other sagas of the type go on. A naming refusal anywhere in
  the failure's cause chain decides it. `SagaDeadLetterReplayer.replayAll` after the fix runs the
  step again under the same forward keys, so the commands that ran before the refusal answer from
  the command inbox. The entry of a poison raised after forward commands of its event may have been
  stored — this quarantine, a fence refusal the step cannot route, a state-conversion failure of the
  event write or of the compensation claim — carries the earlier of the event's timestamp and the
  instant of publication as its first-replay anchor, so the replay's key-age guard counts the inbox
  window from it. A
  compensation command that fails with either exception is re-driven and counted toward the
  give-up horizon, logged at `ERROR` with the remedy.
- **A saga quarantines a lost command name.** A forward command refused with
  `UnregisteredCommandClassException`, `NoDeciderException`, or an `IdempotencyKeyConflictException`
  on its own stream stamped `UNKNOWN` (a command class renamed without keeping its stored name)
  quarantines the saga as an event naming mistake does; a compensation command is re-driven and
  counted. A key conflict on another stream, or `KNOWN`, still compensates.
- **A start event over another saga type's row is quarantined.** A start whose saga id is held by a
  row of another saga type (a saga that ended under a former name and was not retyped, or two types
  that derive one id) is quarantined as a null-saga dead-letter entry of its type, the saga id as
  its target, logged at `ERROR`, and the subscription goes on instead of meeting the store's
  `SagaTypeCollisionException` on every delivery. The target keeps the entry from retention and
  counts it in the faulted backlog gauge; a redelivery finds the entry and writes no second row. A
  replay before the repair answers `STILL_POISON` and writes no other entry: a null-saga entry that
  records the collision is kept as it is, one of another cause (a router's poison) and a named
  entry are given the collision as their cause; after the
  retype it discards the entry as moot. A poison start over such a row keeps its entry and stays
  row-less, logged at `ERROR`.
- **The stored error types of the saga holds are pinned.** The entries of a held event and of an
  event skipped while its saga is `FAULTED` store `org.streamrune.runtime.SagaEventHeldException`
  and `org.streamrune.runtime.SagaSkippedWhileFaultedException` as constants, and the entry of a
  start that met another saga type's row `org.streamrune.core.saga.SagaTypeCollisionException`, so
  moving any of the three classes changes nothing stored.
- **A replay restarts a saga's forward deadline.** `saga_state.deadline_from` (both baselines,
  checked by the schema validators; `LoadedSaga.deadlineFrom()`) is set by every create and reset
  by the write that takes a row from `FAULTED` back to `STARTED` or `RUNNING`. `findTimedOut`
  measures the forward deadline from it on every store (index `idx_saga_state_deadline_timeout`), so
  time spent `FAULTED` does not count toward `timeout()`.

- **Dependency scopes of the integrations.** `streamrune-quarkus` brings the Quarkus Security API
  (`io.quarkus.security:quarkus-security`) at `compile` scope and `quarkus-vertx` at `runtime`
  scope; `streamrune-micronaut` brings `micronaut-json-core` at `compile` scope and
  `micronaut-serde-jackson` at `runtime` scope. `verifyApiSurface` holds each module to a fixed list
  of optional dependencies its public signatures may name, and fails on one outside the list and on
  a listed one no signature names. `verifyQuarkusManagedVersions` fails when a version
  `streamrune-quarkus` publishes, the OpenTelemetry API's included, is above the one the Quarkus BOM
  manages; the modules publish the OpenTelemetry API floor, 1.47.0.
- **The integrations always register their startup checks.** Spring registers
  `SagaParallelismStartupCheck` whatever beans the application declares, as Quarkus and Micronaut do
  with their checks: a bean of such a type adds a bean and does not disable or replace the check.
- **Compatibility rules for 1.x.** The API stability section states how records, public enums,
  sealed hierarchies and the interfaces only StreamRune implements may grow in a minor release;
  `CommandBus.ShortCircuitReason`, `SortDirection` and `SpanKind` are closed.

### Removed

- **`ProjectionProcessorResolution`.** The one-processor-bean rule and the factory's separate
  projection-repository method: a projection's processor comes from the read-model store it is
  routed to.
- **`ProjectionStoreRouting.DEFAULT_STORE`.** Routing takes the default store's name from the
  backend, and `ReadModelStore.DEFAULT` routes to it.
- **`CommandInboxWiringValidator`** in `streamrune-integration-api`: the event store factory refuses
  an inbox it cannot write in its append.
- **`PostgresCommandInbox.tryClaim` and `PostgresCommandInbox.backfillOffsets`** as public methods.
- **Public constructors of the subscriptions.** `PollingEventSubscription`,
  `StreamEventSubscription` and `HybridEventSubscription` have no public constructor; build each
  with its `builder()`.
- **A factory of `EventType` from a class.** A stored event name comes from the `EventTypeRegistry`
  (`eventTypeOf`), or explicitly from `EventType.of(name)`.
- **`DeadLetterRetryRunner.Builder.registerCommand`.** The runner reads the registry of the bus it
  replays on.
- **`SagaType.fromClass`, `SagaTimeoutRunner.Builder.sagaType` and `sagaTypeName()` on the saga
  runners.** A saga declares its name (`sagaType()`); use `sagaType().value()` for the text.
- **The one-argument constructor of `BaseProjection`.** No constructor derives the name of the read
  models from the class name: every projection passes its name to `BaseProjection(repository,
  projectionName)`, so renaming a projection class leaves its read models where they are.
- **The `Forwarding*` decorators of `streamrune-test`** (`ForwardingEventStore`,
  `ForwardingSagaStore`, `ForwardingSagaDeadLetterStore`, `ForwardingDeadLetterQueue`,
  `ForwardingOffsetStore`, `ForwardingProjectionDeadLetterStore`, `ForwardingOutboxStore`,
  `ForwardingCommandBus`). The test kit's fault-injecting decorators are the `FaultInjecting*`
  classes, and `ForwardingCommandBus` is the production base class in `streamrune-core`.

### Fixed

- **A back-dated span ends on its own clock.** A span the tracing starts at a given instant (a
  read, a lock wait) ends on the same wall clock, on success and on failure, so it never records
  a negative duration under an OpenTelemetry SDK that ends a span on its parent's clock.
- **Projection keys in a file or a system property.** `streamrune.projections.<name>.enabled`,
  `streamrune.projections.<name>.error-strategy` and `streamrune.projections.auto-discovery.enabled`
  are accepted in `application.properties` and as a `-D` system property, without SmallRye's
  `SRCFG00050 … does not map to any root`: the configuration mapping declares the keys under
  `streamrune.projections.` (`StreamRuneQuarkusProperties#projections()`). A key there set anywhere
  but the process environment or a `.env` file fails the start, naming it, unless it is
  `auto-discovery.enabled`, or `<name>.enabled` or `<name>.error-strategy` for the name of a
  `@ProjectionConfig` projection bean of the running application (`ProjectionKeysValidator`; no name
  is checked while auto-discovery is off, and nothing with
  `quarkus.config.mapping.validate-unknown=false`, like SmallRye's own refusal).
- **Quarkus REST applications start.** An application with `quarkus-rest` passes its static
  initialization without `SRCFG00027: Could not find a mapping for StreamRuneQuarkusProperties`:
  Quarkus REST creates `StreamRuneRequestFilter` while the application initializes statically, and
  the filter reads `streamrune.metadata.baggage-allowlist`, the `RequestIdentityPolicy` and the
  `UserRoleResolver` when the first request arrives, from the runtime configuration — in a native
  image too, where `streamrune.security.trust-user-id-header` is the running application's setting,
  not the build's. Its injecting constructor takes `Instance`s of the three.
- **A begin the driver fails after it took effect is rolled back.** When sqlite-jdbc throws after
  a store's `BEGIN IMMEDIATE` took effect (an out-of-memory error in its own code, a failed
  statement close), the store rolls the transaction back before it releases the file's write mutex
  and rethrows the failure unchanged; a failed rollback closes the physical connection. So the
  connection is never left with the write transaction open, where it would hold SQLite's write lock
  (every other writer failing with `SQLITE_BUSY`), refuse its next begin, and keep the writes of a
  one-statement write on it from ever committing.
  A begin refused the write lock (`SQLITE_BUSY`) opened nothing and is not followed by a rollback,
  nor is one refused because the connection is in manual-commit mode or already has a transaction
  open: that transaction is not the store's.
- **Store writes and reads do not compete for the pool's connections.** A `SqliteDatabase` handle
  borrows one connection from the application's pool on its first store write and holds it until
  `close()`; every store write of the handle runs on it, one write of the file at a time, and
  reads borrow the pool's other connections. A store writer that queues behind another write holds
  no connection, so reads go on while a long projection batch holds the write lock and writers
  queue behind it, and a batch's updater can borrow a connection; reads that hold every other
  connection of the pool do not stop the store writes. The pool must allow at least two
  connections, and HikariCP's `leakDetectionThreshold` reports the held connection once. A store
  write made from inside a projection batch's updater on the batch's own file, without joining the
  batch, is refused at once with the failure that names the thread's own batch. A broken write connection is returned and replaced on the next write;
  `SqliteDatabase.close()` returns the write connection, waiting at most `busy_timeout` for a write
  in flight, which returns it when it ends. A store built on a closed handle borrows a connection
  for each write and returns it. The products of `SqliteCryptoBackend`, built on a handle it closes
  at once, write their keys and tombstones on the write connection of the open handle on the same
  `DataSource` (the bundle's), and borrow per write when none is open.
- **A store write whose COMMIT returned succeeds.** On PostgreSQL and SQLite, once a store
  write's COMMIT returned (on a connection in autocommit, once its statement returned), a
  `SQLException` or `RuntimeException` from closing the connection or restoring its autoCommit
  afterwards is logged at WARN on the store's logger and the call returns the write's result.
  A projection dead-letter replay whose close fails that way lets `ProjectionDeadLetterReplayer`
  discard its entry, so the range is applied once; a delivered outbox entry is reported
  delivered, so the relay does not publish it again; a compare-and-set that matched no row reports
  the stale view (`OptimisticLockException`), not a storage failure; a projection batch records
  the tables it created, on both backends. It covers every store write — the saga, saga
  dead-letter, command dead-letter, outbox, command inbox, audit, event audit, projection
  dead-letter and read-model stores, the checkpoint fence and offset store, the snapshot save and
  purge, the crypto key stores and forgotten-subject stores — and the appends, which log the WARN
  as well. A failure of the COMMIT itself throws (its outcome is unknown), and an `Error` from the
  cleanup propagates.
- **Telemetry never fails a command, a batch or a runner.** Every component of
  `streamrune-runtime` that records metrics (the stores' read path and subscriptions among them),
  and the PostgreSQL LISTEN listener, wrap their
  `StreamRuneMetrics` in one guard, built like `GuardedTracing`: an exception or an `Error` the
  metrics throw (a meter filter, a tag limit, a `NoClassDefFoundError` after a bad deployment) is
  logged at WARN by `org.streamrune.runtime.GuardedMetrics`, naming the operation and the
  component, the first at once and then at most once per five minutes, and the work goes on with
  its true outcome. A committed command returns its result instead of an `Error` of the metrics,
  so a caller does not retry it and append its events twice. Only a `VirtualMachineError`
  propagates: it carries an exception the work is already throwing as suppressed, and when the
  work is throwing an `Error`, that first `Error` stays the one thrown. The crypto engines and
  `CryptoShreddingModule` apply the same rule through a copy of their own (logged by
  `org.streamrune.crypto.CryptoMetricsGuard`): a decryption that recovered on its retry returns
  its plaintext, a failed self-check stays transient, and a forgotten subject's field is redacted
  and the systemic key-store alarm raised whatever the metrics throw.
- **An `Error` after a command's outcome is reported as such.** An `Error` that leaves a command
  whose outcome stands (an interceptor's `after()`, a lock release, the snapshot after the append,
  a `VirtualMachineError` of the metrics) is logged once at ERROR with the stream, the version the
  command reached and what that outcome was (events committed, none appended, answered from the
  inbox, vetoed). The command is not counted failed, and its interceptors get `after()`, not
  `onError()`, also when the `Error` came between the append and `after()`.
- **An after-commit action's `Error` is never demoted.** When a projection batch's COMMIT failed
  (its outcome unknown) and an action registered with `ProjectionRepository.afterCommit` then
  throws an `Error`, the `Error` is thrown, carrying the COMMIT's failure as suppressed, and the
  runner stops on it, as it does after a clean commit; a restart reads the checkpoint again. When
  the transaction's own failure is an `Error`, that first `Error` stays the one thrown.
- **One `Error` thrown twice stays that `Error`.** When the same `Error` instance comes from two
  places at once — the JVM throws one preallocated `OutOfMemoryError` — a saga page whose worker
  thread cannot start while its gauges fail, and a command whose aggregate lock and lock-wait meter
  both fail, propagate that `Error`, not an `IllegalArgumentException("Self-suppression not
  permitted")` in its place.
- **A `VirtualMachineError` of the tracing reaches the caller.** `GuardedTracing` catches,
  counts and logs every failure of the tracing it wraps, other `Error`s included, except a
  `VirtualMachineError` (`OutOfMemoryError`, `StackOverflowError`, `InternalError`,
  `UnknownError`): one thrown by the tracing, its scopes, the metrics backend counting the failure
  or the logging propagates to the caller as it is, neither counted nor logged. A propagated task
  is run once before such an error propagates when its wrapper failed before running it, whether
  the error came from the wrapper or from reporting the wrapper's failure, and a task failure the
  wrapper replaced is suppressed on the error. An `executeAsync` refused at submission — by such
  an error, by an `Error` of the `asyncTaskWrapper`, or by a command thread that cannot be started
  — frees its admission slot and is not waited for by `close()`; an `Error` there is thrown from
  `executeAsync` itself.
- **A failing metrics backend is reported with the tracing failure.** When `GuardedTracing`
  catches a failure of the tracing and `recordTracingFailure` throws as well, the WARN that reports
  the tracing failure carries the metrics failure as suppressed; the traced work goes on
  either way. An `Error` thrown by the tracing's `toString()` propagates; a `RuntimeException`
  there still gives `GuardedTracing`.
- **A plaintext cache that cannot evict is not served from.** When the eviction a peer's forget
  requires throws, `CachedCryptoEngine` evicts its whole cache; when that throws too, or the
  eviction of everything when its forget channel starts listening throws, the engine stops using its
  cache for the rest of its life: every decrypt goes to the key store, nothing is read from or
  stored in the cache, `CachedCryptoEngine.isCacheDisabled()` is `true` and the
  `crypto-plaintext-cache` health component (`RelayComponentNames.CRYPTO_PLAINTEXT_CACHE`,
  registered by `BackgroundRelayHealthContributor.registerCryptoEngine`) reads `DOWN` until the
  replica is restarted. The eviction's failure is thrown to the channel afterwards.
- **An `Error` ends the crypto-forget listen thread, and health says so.**
  `PostgresCryptoForgetSignal` logs a subscriber's `RuntimeException` and keeps listening; an
  `Error` from a subscriber or from the listen loop ends the thread for good, with an `ERROR` in
  the log. `CryptoForgetSignal.isListeningTerminated()` (a default method, `false` unless
  overridden) reports it, and the `crypto-forget-listen` health component reads `DOWN`, not
  `DEGRADED`, until the replica is restarted.
- **One failing subscriber does not stop an in-process forget.** `InProcessCryptoForgetSignal`, the
  forget signal on SQLite, isolates its subscribers: what one throws never keeps the forget from
  the engines of the other signals on the database file. An exception is logged at WARN. Any other
  `Error` ends the signal that owns the subscriber for good, with an `ERROR` in the log:
  `isListeningTerminated()` turns `true` and `crypto-forget-listen` reads `DOWN` until a restart,
  and the `deleteKey` that published the forget returns. A `VirtualMachineError` ends no signal and
  reaches the caller once every other subscriber had the forget, after the key deletion
  committed; such an erasure must be called again, which converges, since an engine the error
  stopped may still serve the subject's plaintext until then, with health `UP`. An `Error` of a
  subscriber's `onListening` ends
  the signal too, removes that subscriber and is thrown to the subscribing thread.
  `CachedCryptoEngine.deleteKey` catches anything a signal's publish throws, an `Error` included,
  except a `VirtualMachineError`.
- **A cleanup failure does not hide the original failure.** When `PgAdvisoryLocker` fails to take
  a lock and the connection's `rollback()` or `close()` throws an `SQLException` or a
  `RuntimeException` (a proxying or instrumented pool), the acquisition's own failure propagates
  with the cleanup failure suppressed on it, and the connection is closed. When releasing a held
  lock fails to commit and the connection's `close()` throws too, the commit failure propagates
  with the close failure suppressed on it. When a read of `PostgresEventStore` (`load`, the raw
  event read) or `JdbcProjectionRepository.findAll` fails and the rollback or the restore of
  autoCommit after it fails too, the read's failure propagates with the cleanup failure suppressed
  on it (unless the connection throws the read's own failure again). After an append's rollback,
  an unchecked failure to restore autoCommit is logged at DEBUG, in single flight and in group
  commit, and the append's own failure propagates. When `OpenTelemetryTracing` cannot hand a
  started span's scope to the caller, a failure to close that scope or end the span is suppressed
  on the original failure, and the span ends although the scope fails to close.
- **An erased key is overwritten in the SQLite file.** The SQLite backend requires
  `secure_delete=ON` on its connections (`secure_delete=true` in the JDBC URL), checked at startup
  with the other connection settings, so SQLite overwrites with zeros what it deletes and the pages
  a delete frees: an erased key, a purged read-model row. `SqliteCryptoEngine.deleteKey` reads the
  setting back on the connection that deletes and names it in the failure when it is off.
  `CryptoEngine.afterErasure`, which `ForgetSubjectService.forget` calls after the purgers and the
  query-cache eviction, truncates the `-wal` file on the SQLite key store (`PRAGMA
  wal_checkpoint(TRUNCATE)`), removing the earlier page images of the key and of the purged rows. It
  is best effort: it waits about 200 ms for readers, holds the write lock for that wait plus the
  checkpoint's copy, and never fails the forget: when a read keeps the file in use, it logs a WARN,
  and the next forget truncates it. The cost of `secure_delete`, measured: none for appends, +1.9 %
  written bytes for batched deletes, +36 % for updates of 10 KB rows.
- **The GDPR guide states what an erasure leaves behind, per backend.** On PostgreSQL a deleted key
  stays in the key table's pages until `VACUUM FULL encryption_keys` (or `pg_repack`) rewrites the
  table, in the WAL, the WAL archive and on replicas until recycled, and in base backups taken
  meanwhile; on the filesystem the freed blocks stay on the device; Vault deletes the transit key; on
  AWS KMS the erasure is a tombstone the engine enforces, which `reinstate` lifts, while the shared
  key can still decrypt for a holder of `kms:Decrypt`.
- **`Projections: <n> active` counts the projections the integration runs.** On Spring, Quarkus and
  Micronaut it counts `@ProjectionConfig` projections, leaving out one that
  `streamrune.projections.<name>.enabled=false` disables, all of them while projection
  auto-discovery is off, and those of a mode whose runner or inline interceptor the application
  declares itself; on Micronaut also the `CONTINUOUS` and `SCHEDULED` ones with
  `streamrune.runner-lifecycle-enabled=false`. A `Projection` bean without `@ProjectionConfig` is not
  counted. `StreamRuneStartupLogger`'s public constructor on Quarkus also takes the `Config` and the
  `BeanManager`.
- **An `INLINE` projection that needs the command bus refuses the start.** The command bus is built
  from its inline projections, so an `INLINE` projection bean that injects `CommandBus`, directly or
  through another bean, can be built neither before nor after the bus. Spring, Quarkus (a
  `@Singleton` or `@Dependent` projection) and Micronaut refuse the start, rather than start a
  Spring context without the projection or recurse into a `StackOverflowError` on Quarkus and
  Micronaut, with a message that names the projection and how to resolve the bus when the projection
  uses it: `ObjectProvider<CommandBus>` or a `@Lazy CommandBus` on Spring, an `@ApplicationScoped`
  projection or `Instance<CommandBus>` on Quarkus, `Provider<CommandBus>` or
  `BeanProvider<CommandBus>` on Micronaut. On Spring a `CONTINUOUS` or `SCHEDULED` projection that
  needs its own runner (`MultiProjectionRunner`, `ScheduledProjectionRunner`) is refused the same
  way.
- **A projection of another mode that injects the command bus starts on Quarkus and Micronaut.**
  The inline interceptor's discovery runs while the command bus is built, and it creates no
  projection bean whose declared type shows another mode in its `@ProjectionConfig`, so such a
  projection starts on its runner, as on Spring. Nor does it create a bean whose declared type shows
  a disabled configuration. The inline discovery reads the configuration a declared type shows, on
  Quarkus every discovery does. Micronaut's inline interceptor collects the projection beans as
  `getBeansOfType` does: a bean its factory disables is absent (when it was the only enabled one
  of its mode, the interceptor or runner is absent too), a `List<Projection>` bean gives its
  elements, and `@Order` or `Ordered` orders them. Its factory method,
  `ProjectionFactory.inlineProjectionInterceptor`, takes the `ApplicationContext`, not the
  list of projection beans.
- **The documented query for the GDPR audit rows escapes its underscore.** In a `LIKE` pattern an
  unescaped `_` matches any character, so the javadoc of `GdprAuditWriter` and the audit guide give
  `LIKE 'GDPR\_%' ESCAPE '\'`.

### Security

- **A system principal belongs to its own command, while its dispatch runs.** A dispatch that is a
  dead-letter replay's command — the runner's instance, an equal copy, or a copy of its class under
  the replay's key — claims the `dlq-replay` exemption for its run; a saga's principal belongs
  likewise to the dispatch of the saga's command. A later dispatch of that command after one
  returned — a decorator's retry after a transient failure — gets it again.
- **A command dispatched inside a dead-letter replay or a saga step is authorized like any other.**
  A command dispatched while a replay's or a saga's dispatch runs (from an interceptor, an inline
  projection, a listener, `executeAsync` or another bus), whatever it equals and whatever key it
  carries, and a decorator's own command of another class under the key, is authorized as the bound
  user, like any other dispatch, and during a replay its failure is dead-lettered as an entry of its
  own. A request-scoped role resolver, which cannot answer on the replay thread, denies such a
  command at once with an `AuthorizationException`; on a saga's background thread, with no user
  bound, it is refused (`Authentication required`), and on a step an operator drives from a request
  it is authorized as the operator. Dispatch a follow-up that needs the system's authority from the
  saga itself.
- **The framework's key prefixes are reserved.** `IdempotencyKey.of` and `IdempotencyKey.scopedTo`
  refuse a value (a scope) that starts with `saga:` or `dlq-replay:`
  (`IdempotencyKey.RESERVED_PREFIXES`), the prefixes of the keys the framework derives for a saga's
  commands and a dead-letter replay, so a client cannot record such a key for a command of its
  own. The framework derives its keys through the canonical constructor.
- **The Quarkus authorization and request-identity validators check qualified buses.** They read
  every `VirtualThreadCommandBus` bean whatever its qualifiers, so a second bus the application
  qualifies is checked like the default one.
- **A failed purge, cache eviction or export collector is recorded by type, not by message.** The
  GDPR audit row and the WARN line name the exception's type and, when a `SQLException` caused it,
  that exception's type and SQLState, for example `purge of read model 'customer-view' failed:
  org.streamrune.core.EventStoreException caused by org.postgresql.util.PSQLException (SQLState
  23503)`. A message can quote the subject's data — a JDBC driver quotes the key a foreign key still
  references — and the audit log is outside every erasure. The caller gets the message through
  `ForgetResult.PurgeOutcome.detail()` and the cause of `GdprExportException`.

### Modules

Eighteen published artifacts, one per Gradle project in `settings.gradle.kts` except the three
aggregator projects (`streamrune-crypto`, `streamrune-integration`, `streamrune-outbox`) and the
three test projects, which are not published: `streamrune-integration:streamrune-e2e` (the
end-to-end crash-recovery and broker suites),
`streamrune-integration:streamrune-quarkus-it` (a Quarkus application the Quarkus Gradle plugin
builds and starts on `streamrune-quarkus`) and
`streamrune-integration:streamrune-integration-tck` (the wiring contract, the configuration oracle
and the doc reading that the tests of the three integrations share). The artifact id is the project
name. Each jar declares a stable JPMS module name (four ship a `module-info.java`, the
other fourteen carry `Automatic-Module-Name`), bundles `LICENSE`, `NOTICE` and `LICENSE-COMMERCIAL.md`
under `META-INF`, and sets `SPDX-License-Identifier: BUSL-1.1` in its manifest.

| Artifact (`org.streamrune:`) | Gradle project | JPMS module | Contents |
|---|---|---|---|
| `streamrune-core` | `:streamrune-core` | `org.streamrune.core` | Contracts and value types: `EventStore`, `Decider`, `CommandBus`, `Projection`, `ProjectionDeliveryMode`, `QueryBus`, saga, subscription, outbox, audit, GDPR and `CryptoEngine` SPIs, typed ids, `MetricNames`. Depends only on Jackson. |
| `streamrune-runtime` | `:streamrune-runtime` | `org.streamrune.runtime` | `StreamRune` facade, `VirtualThreadCommandBus`, interceptors, projection runners, subscriptions, `SagaRunner` and its sweepers, outbox poller and replayer, GDPR services, retention sweepers, SSE publisher. |
| `streamrune-postgres` | `:streamrune-postgres` | `org.streamrune.postgres` | `PostgresEventStore` and its factory, the Flyway baseline, `SchemaValidator`, `PgAdvisoryLocker`, `LeaseBasedLeadership`, `JdbcProjectionRepository`, the PostgreSQL inbox, outbox, saga, dead-letter, audit and offset stores, LISTEN/NOTIFY subscriptions. |
| `streamrune-sqlite` | `:streamrune-sqlite` | `org.streamrune.sqlite` | `SqliteBackend`, the `SqliteDatabase` handle with its instance guard, the SQLite schema series, and every store on one SQLite file: event store, snapshots, offsets, sagas, outbox, inbox, dead letters, audit, `SqliteReadModelStore`. Brings the `sqlite-jdbc` driver. |
| `streamrune-crypto-api` | `:streamrune-crypto:streamrune-crypto-api` | `org.streamrune.crypto` | `CryptoShreddingModule` (Jackson), `CachedCryptoEngine`, `ForgottenSubjectStore`. |
| `streamrune-filesystem-crypto` | `:streamrune-crypto:streamrune-filesystem-crypto` | `org.streamrune.crypto.filesystem` | `FileSystemCryptoEngine` — AES-256-GCM keys on disk. |
| `streamrune-postgres-crypto` | `:streamrune-crypto:streamrune-postgres-crypto` | `org.streamrune.crypto.postgres` | `PostgresCryptoEngine`, `JdbcForgottenSubjectStore`, `PostgresCryptoForgetSignal`, `PostgresCryptoBackend`, the crypto Flyway baseline. |
| `streamrune-sqlite-crypto` | `:streamrune-crypto:streamrune-sqlite-crypto` | `org.streamrune.crypto.sqlite` | `SqliteCryptoEngine`, `SqliteForgottenSubjectStore`, the in-process forget signal, `SqliteCryptoBackend`, the SQLite crypto schema series. |
| `streamrune-vault-crypto` | `:streamrune-crypto:streamrune-vault-crypto` | `org.streamrune.crypto.vault` | `VaultCryptoEngine` — HashiCorp Vault transit engine. |
| `streamrune-aws-kms-crypto` | `:streamrune-crypto:streamrune-aws-kms-crypto` | `org.streamrune.crypto.aws` | `AwsKmsCryptoEngine` — AWS KMS customer managed key with per-subject tombstones. |
| `streamrune-test` | `:streamrune-test` | `org.streamrune.test` | `InMemoryEventStore`, fixtures (decider, event store, projection, saga, recorded event streams), in-memory doubles of every store and bus, fault-injecting forwarding stores, recording doubles, store contract suites. |
| `streamrune-integration-api` | `:streamrune-integration:streamrune-integration-api` | `org.streamrune.integration` | Shared integration pieces: `MicrometerStreamRuneMetrics`, `RequestIdentityPolicy`, `RequestEdgeAuthority`, `AuthenticatedUserResolver`, `SseAuthorizer`, the readers of the shared property values (`SingleActiveConsumerSetting`, `SagaForwardFenceSetting`, …), and the startup validators and wiring helpers the three integrations share, which are `@Internal`. |
| `streamrune-spring` | `:streamrune-integration:streamrune-spring` | `org.streamrune.spring` | Spring Boot 4 auto-configuration, health indicator, SSE controller, request filter, native-image hints. |
| `streamrune-spring-boot-starter` | `:streamrune-integration:streamrune-spring-boot-starter` | `org.streamrune.spring.boot.starter` | Dependency aggregator: `streamrune-spring` + `streamrune-postgres` + `streamrune-runtime`. |
| `streamrune-quarkus` | `:streamrune-integration:streamrune-quarkus` | `org.streamrune.quarkus` | Quarkus (ArC) producers, lifecycle, readiness check, SSE controller, request filter, reflection config; ships `META-INF/beans.xml` and a Jandex index, no extension build step. |
| `streamrune-micronaut` | `:streamrune-integration:streamrune-micronaut` | `org.streamrune.micronaut` | Micronaut factories, lifecycle, health indicator, SSE controller, request filter, `reflect-config.json`. |
| `streamrune-kafka-outbox` | `:streamrune-outbox:streamrune-kafka-outbox` | `org.streamrune.outbox.kafka` | `KafkaOutboxPublisher`. |
| `streamrune-rabbitmq-outbox` | `:streamrune-outbox:streamrune-rabbitmq-outbox` | `org.streamrune.outbox.rabbitmq` | `RabbitMqOutboxPublisher` (publisher confirms). |

The PostgreSQL event store module lives at `streamrune-postgres` in the repository root, so its Gradle project is `:streamrune-postgres`; its artifact id is `streamrune-postgres` and its package `org.streamrune.postgres`.

### API stability

From `1.0.0` on, StreamRune follows Semantic Versioning: a minor or patch release does not break
code written against the public API. The public API is the public types and members of the
published modules, except those annotated `@Internal` (`org.streamrune.core.Internal`), plus the
configuration keys and their units, the metric names, the health component names and the database
schema the migrations create. `@Internal` marks what is public only because another StreamRune
module uses it; it may change in any release and is left out of the generated API documentation.
The `@Bean`, producer and factory methods of the three integrations are wiring the container
calls, not API. The wiring helpers and startup checks that only the integrations use are
`@Internal`: the backend selection (`BackendSelection`) and the saga connection budget
(`SagaConnectionBudget`) of `streamrune-integration-api`, the pool-size reader `ConnectionPools` of
`streamrune-postgres`, and the integrations' saga parallelism check
(`SagaParallelismStartupCheck`), command validation check (`CommandValidationStartupCheck`,
Quarkus), projection key check (`ProjectionKeysValidator`, Quarkus) and
projection index declaration (`ProjectionIndexDeclarer`, Quarkus and Micronaut). The integrations
always register their startup checks and index declaration themselves: declaring a bean of such a
type adds a bean and does not disable or replace them. The Spring
auto-configuration classes listed in `META-INF/spring/…AutoConfiguration.imports`, whose names
`spring.autoconfigure.exclude` takes, are public API. Interfaces that applications
implement (`EventStore`, `CommandBus`, `CommandInterceptor`, `SagaStore` and the other ports) may
gain `default` methods in a minor release. The interfaces StreamRune alone implements
(`StreamRuneBackend`, `BackendStores`, `CryptoBackend`, `StreamSubscription`, `RetentionSweeper`,
`ListenDataSource`) may gain abstract methods. Records may gain components (the
existing constructors stay; record patterns are not covered), public enums may gain constants
except the closed `CommandBus.ShortCircuitReason`, `SortDirection` and `SpanKind`, and sealed hierarchies may gain permitted
subtypes. A `CommandBus` or `EventStore` decorator forwards every
method, the defaults included, on the calling thread (the class javadoc of each says why).
`ForwardingCommandBus` in `streamrune-core` is the base class of a production bus decorator: it
forwards every `CommandBus` method, the wiring probes included, and forwards a method added in a
later release as well, so a decorator that extends it keeps reporting the wrapped bus's answers.
`FaultInjectingCommandBus` and `FaultInjectingEventStore` in `streamrune-test` (the former built on
the core class) forward every method too, and inject faults. Every decorator StreamRune ships (the
caching crypto engine, the query-bus and projection decorators, the Micronaut default read-model
store and the others) forwards every method as well: `check` fails when one leaves a method of the
interface it decorates to the interface's default. See [API stability](README.md#api-stability).

### Requirements

- **Java 25** (virtual threads and `ScopedValue` are used throughout; every jar is built with the Java
  25 toolchain).
- **No Graal JIT on JDK 25.** The Graal JIT (GraalVM's default compiler) is not reliable with
  StreamRune on JDK 25 and is not supported: StreamRune refuses to start on a JDK 25 JVM that runs it,
  and on a later JDK release with it, as not verified. The check accepts a JVM only when it reads its
  JVMCI compiler as off (`UseJVMCICompiler=false`) or finds none; run GraalVM with
  `-XX:+UnlockExperimentalVMOptions -XX:-UseJVMCICompiler`, the documented way to turn it off, which
  every JDK 25 HotSpot build we ran accepts. JVMs whose JIT is C2 (Temurin, Zulu) and native images
  were unaffected in our runs. The check (`org.streamrune.runtime.GraalJitGuard`, an `@Internal` class
  that applications do not call) runs when a command bus is built and when an integration starts. A runtime without the module `jdk.management` that
  identifies as GraalVM is refused even with the JVMCI compiler off — add the module, or set the
  opt-out below once the compiler is off — and one that does not identify as GraalVM starts with a
  `WARN` line. `streamrune.jvm.allow-graal-jit=true` (default `false`; for a runtime built by hand the
  system property of that name, or `VirtualThreadCommandBus.Builder.allowGraalJit(true)`) starts
  anyway, at your own risk, with one `ERROR` line. See
  [Supported JVMs](docs/guide/production.md#supported-jvms).
- **PostgreSQL 17 or newer** for `streamrune-postgres` and `streamrune-postgres-crypto` — tested on 17
  and 18, and enforced at startup. The in-memory stores of `streamrune-test` need no database.
- **SQLite 3.45.0 or newer** for `streamrune-sqlite` and `streamrune-sqlite-crypto`, enforced at
  startup. `streamrune-sqlite` brings `org.xerial:sqlite-jdbc` 3.54.1.0 (an `api` dependency), which
  bundles SQLite 3.54.1, and Flyway 13.13.0 (`flyway-core`). Start the JVM with
  `--enable-native-access=ALL-UNNAMED`. The database file must be on a local disk, not NFS or SMB.
  The instance guard supports Linux, macOS and Windows; the project's tests run on Linux and macOS.
- **Jackson 2.19.2** (`jackson-databind` 2.19 or newer). `streamrune-core` depends on `jackson-annotations` only; `streamrune-runtime`, `streamrune-postgres`, `streamrune-sqlite` and `streamrune-crypto-api` bring `jackson-databind` (an `api` dependency, because their public signatures name `ObjectMapper`).
- `streamrune-postgres` brings Flyway 13.13.0 (`flyway-core`, `flyway-database-postgresql`), HikariCP
  6.2.1 (an `api` dependency, Maven `compile` scope: the module builds HikariCP pools for its
  dedicated LISTEN and lock pools, and the convenience
  `PgAdvisoryLocker.withDedicatedPool(url, user, password, max, MetricsTrackerFactory)` takes a
  HikariCP type, the only public signature that names one;
  `PgAdvisoryLocker.withDedicatedPool(DataSource)` takes a lock pool of any library and
  `PostgresNotificationSubscription.createListenDataSource` returns a `ListenDataSource`), the
  PostgreSQL JDBC driver 42.7.10 and SLF4J 2.0. At runtime scope only, it also brings Dropwizard
  Metrics 4.2.40 and 5.0.8 (`metrics-core` and `metrics-healthchecks` of each) and Micrometer
  1.16.3: HikariCP checks for those types, and a GraalVM native-image build of the Quarkus and
  Micronaut integrations fails unless they resolve. StreamRune never creates them, and HikariCP uses
  them only when the application hands it a registry of its own.
- `streamrune-runtime` brings, at runtime scope, cron-utils 9.2.1 (the cron schedules of
  `CronExpression`) and Jackson's `jackson-datatype-jsr310`; and, as `api` dependencies (Maven
  `compile` scope), the Jakarta Validation API 3.0.2 (`BeanValidationInterceptor` and
  `ValidatingProjectionDecorator` take a `jakarta.validation.Validator`, and validate only with a
  provider the application adds) and Caffeine 3.3 (`CachingQueryBusBuilder.ticker` takes a Caffeine
  `Ticker`).
- **Dependency scopes.** Every type a public signature of a published module names is the JDK's, the
  module's own, or comes from a dependency the POM lists at `compile` scope (an `api` dependency of
  the Gradle build), so an application compiles every documented call with the StreamRune module
  alone. The one exception is an optional dependency that the application adds to use the feature
  that names it, which the POM leaves out. Each module accepts a fixed list of them, by the jar
  whose types its public signatures name: the Servlet API (`jakarta.servlet-api`), Spring MVC
  (`spring-webmvc`) and the health module of Spring Boot Actuator (`spring-boot-health`) in
  `streamrune-spring`; OpenTelemetry (`opentelemetry-api`) in `streamrune-runtime`
  (`OpenTelemetryTracing.of(OpenTelemetry, TracingSettings)`); Quarkus REST, by the Jakarta REST API
  (`jakarta.ws.rs-api`), and SmallRye Health, by the MicroProfile Health API
  (`microprofile-health-api`), in `streamrune-quarkus`; Micronaut Management
  (`micronaut-management`) and Micronaut Security (`micronaut-security`) in `streamrune-micronaut`.
  Spring Security and OpenTelemetry in `streamrune-spring`, the Quarkus Security extension and
  Agroal in `streamrune-quarkus`, and OpenTelemetry in `streamrune-micronaut` are optional too, and
  no public signature names their types. The Bean Validation API reaches the compile scope through
  `streamrune-runtime` all the same (the validation provider stays the application's).
  `streamrune-quarkus` brings the Quarkus Security API (`io.quarkus.security:quarkus-security`) at
  compile scope, because its producers name `SecurityIdentity`; the Quarkus Security extension
  that authenticates stays optional.
  `check` holds every module to this (`verifyApiSurface`), and fails on an optional dependency a
  signature names that the module's list leaves out, and on a listed one no signature names. So
  `streamrune-integration-api` brings Micrometer (`micrometer-core`) at `compile` scope;
  `streamrune-spring` brings `spring-boot-autoconfigure`, `streamrune-quarkus` brings `quarkus-core`,
  `quarkus-arc`, the Quarkus Security API and the OpenTelemetry API, and `streamrune-micronaut`
  brings `micronaut-runtime`, `micronaut-inject`, `micronaut-json-core` (the `JsonMapper` the SSE
  controller takes) and Reactor, each at `compile` scope; each of the three integrations brings
  `streamrune-postgres` at `compile` scope. `quarkus-vertx` (`streamrune-quarkus`) and
  `micronaut-serde-jackson` (`streamrune-micronaut`) are at `runtime` scope.
- Frameworks: Spring Boot 4.2.x (built and tested against 4.2.0, Spring Security 7.2.x), Quarkus
  3.40.x, Micronaut 5.2.x (Micronaut Security 5.4, Validation 5.2, Serde 3.2). Micrometer 1.16 or
  newer: the framework declares 1.16.3, the floor it is built against, and an application runs the
  version its framework manages (1.18 with Spring Boot 4.2, 1.17 with Quarkus 3.40). OpenTelemetry API 1.47 or
  newer (optional for Spring and Micronaut; Quarkus brings it).
- **A framework's BOM decides the library versions above.** The versions named in this list are the
  ones the framework is built and tested with; an application whose build imports a BOM (Spring
  Boot's `spring-boot-dependencies`, through `io.spring.dependency-management` or
  `spring-boot-starter-parent`) runs the BOM's versions of the libraries it manages instead. Spring
  Boot 4.2.0 manages Flyway 12.11.0 (`streamrune-postgres`, `streamrune-sqlite`), HikariCP 7.1.0
  (`streamrune-postgres`), PostgreSQL JDBC 42.7.14 (`streamrune-postgres`,
  `streamrune-postgres-crypto`), `sqlite-jdbc` 3.53.4.0 with SQLite 3.53 (`streamrune-sqlite`),
  Jackson 2.21.8 (`streamrune-runtime`, `-postgres`, `-sqlite`, `-crypto-api`, `-vault-crypto`),
  Caffeine 3.3.1 (`streamrune-runtime`, `-crypto-api`), Micrometer 1.18.0
  (`streamrune-integration-api`, `-postgres`) and Kafka clients 4.4.0 (`streamrune-kafka-outbox`),
  so a Spring Boot application runs those, not the versions the modules are built with. StreamRune
  calls only the basic API of each (Flyway's `configure()...migrate()`, a HikariCP pool, a JDBC
  connection, `KafkaProducer.send`). Of its own tests, one runs on the Spring Boot BOM: it starts
  the Spring Boot application of the quick start on the versions above and places an order on
  PostgreSQL; the Kafka clients 4.x line is not exercised by it. An application that needs the
  framework's version pins it, with `ext["flyway.version"] = "13.13.0"` (Gradle,
  `io.spring.dependency-management`) or `<flyway.version>13.13.0</flyway.version>` (Maven,
  `spring-boot-starter-parent`) and the property of each other library (`hikaricp.version`,
  `sqlite-jdbc.version`, `kafka.version`, `caffeine.version`, `jackson-2-bom.version`).
- Outbox brokers: Kafka clients 3.9 (`streamrune-kafka-outbox`), RabbitMQ `amqp-client` 5.25
  (`streamrune-rabbitmq-outbox`), each an `api` dependency (Maven `compile` scope): the publisher's
  builder takes the application's `KafkaProducer` or `Channel`. Crypto backends: AWS SDK v2 KMS 2.60.4 (`streamrune-aws-kms-crypto`);
  HashiCorp Vault with the transit engine enabled, over its HTTP API (`streamrune-vault-crypto`).
  `streamrune-crypto-api` brings Caffeine 3.3.
- GraalVM native image: GraalVM CE 25.0.1.
- `streamrune-test` runs on JUnit Jupiter 5.12.2 or newer, 6.x included: it requires
  `junit-jupiter-api` at 5.12.2 (an `api` dependency) and brings no JUnit BOM of its own, so an
  application's tests run on the JUnit (5.12.2 or newer) its own build manages.
- Docker is needed only to run the framework's own PostgreSQL-backed test suites (Testcontainers).

### Known limitations

- **One global write lane per event store.** Every append locks the one row of
  `global_offset_lock` and holds that lock until commit, so appends to unrelated streams serialize
  and the global append rate does not grow with application instances. Offsets follow
  `max(event_stream.global_offset)`: deleting the newest events, or restoring `event_stream` alone
  from an older backup, hands their offsets out again; startup validation refuses a checkpoint above
  the highest offset, but a deletion at runtime is not detected. Other rows written under a long
  snapshot (projection checkpoints, outbox status, snapshots of hot aggregates) still slow down
  while it lasts. The measured rates above are one
  environment's, not a capacity envelope. Scale by partitioning into separate event stores; there is
  no global order across partitions.
- **SQLite serves one instance.** The SQLite backend has no subscription leadership, no statement
  timeout and no push subscription, and one write lock serializes every write to the file. Of the
  native images of a whole application on SQLite, only a Quarkus one has been built and run.
- **Single writable primary.** No multi-master; use primary/standby failover. No backup/restore drill
  against a production deployment has been performed and no RPO/RTO figures are published.
- **PostgreSQL needs a running server.** `streamrune-postgres` needs a running PostgreSQL 17+; the
  SQLite backend (`streamrune-sqlite`) runs in-process on one file, for one instance only;
  `InMemoryEventStore` is for tests, in-process only, not durable and not a throughput proxy.
- **LISTEN/NOTIFY needs a session-stable connection** and `NOTIFY` is best-effort; under PgBouncer
  transaction or statement pooling use `pollingOnly`.
- **Statement bounds.** Only the event store bounds its own statements, and only the first page (500
  events) of a long stream's load; the projection repository and the other stores run under the
  session's `statement_timeout`.
- **Call StreamRune outside JTA / `@Transactional`.** The stores commit their own writes on the
  connection they borrow; inside a JTA transaction (for example Quarkus with Agroal) that commit is
  refused. Event appends never join an application transaction; derive read models from events.
- **`LocalStripedLocker` is single-JVM.** Multi-instance deployments use `PgAdvisoryLocker`, which
  holds a lock connection for the whole command.
- **No cross-aggregate transaction.** `append` writes one stream; cross-aggregate workflows go through
  sagas.
- **`INLINE` projections have no checkpoint, no dead letters and no replay** — a failing `process` is
  logged and the command still succeeds.
- **Write-through is declared, not fully verified.** For a projection that exposes no
  `writeTarget()`, the runner takes `writesThroughRepository()` at its word: it does not check that
  the two-argument `process` writes through the handed repository rather than through a repository
  the projection captured itself.
- **The circuit breaker is per-JVM, in-memory state**; each replica opens and closes independently.
- **`SnapshotPolicy` is global per `VirtualThreadCommandBus`.**
- **Subscriptions are at-least-once across `pause()`/`resume()`**; listeners must be idempotent.
- **An event a replica cannot read holds its whole page.** A subscription reads the global stream in
  pages, so the readable events before such an event in its page wait with it until a deployment
  makes the event readable; nothing skips or dead-letters it automatically. To skip it, deploy the
  subscription with `fetchSize(1)` and move its checkpoint to the event's offset
  (`OffsetStore.saveOffset`), as the production guide describes under "Subscription resilience
  configuration". A `PostgresNotificationSubscription` has no health entry of its own and counts no
  failed read: the entry of a projection runner whose factory builds one reads `UP` while its live
  reads fail.
- **Projection dead-letter replay is an at-least-once, out-of-order patch** behind the checkpoint
  and requires an idempotent `process`. The replay's commit and the entry's discard are two steps.
- **Nothing compares a projection processor's `DataSource` with the offset store's at startup.** The
  mismatch surfaces on the second batch, as a halted projection and health `DOWN`.
- **The plain `StreamRune` facade has no health surface**: a projection thread started by
  `startProjections()` that dies is reported only as an ERROR log.
- **Outbox**: one channel per application in the shipped integrations, hence one ordering mode;
  `OutboxStore.save(entry)` outside `append` is outside the commit-order promise; replaying on an
  `AVAILABILITY_FIRST` channel reorders within a stream; a post-hand-off failure parks an entry for a
  full claim lease; a hot stream's delivery rate is one in flight; a change to a `payload` schema or
  `payloadType` breaks entries still pending under the old shape — drain the outbox first.
- **Sagas**: `SagaRunner` is designed for one subscription per saga type; write undo commands as
  idempotent cancel/void operations; a saga exposed to veto-style interceptors must configure
  `timeout()` — without one, a retry-later refusal that persists holds the saga's subscription
  until its cause is fixed; a bus decorator hands the bus the saga's command instance or its key,
  since one that replaces both makes the saga's command neither compared nor fenced; a drain
  assumes it is the only recovery actor on its saga; within one timeout population, many failing
  rows can delay the rest of a batch; the dead-letter `errorMessage` column is outside
  crypto-shredding — keep personal data out of orchestrator exception messages.
- **Crypto**: `@Encrypted` applies to `String` record components only; no key rotation; postgres and
  filesystem store key bytes unwrapped (no envelope encryption); the filesystem backend has no
  replication and shares a key directory safely only within one kernel's view of the filesystem;
  Vault supports token auth only and refuses `reinstate` after a completed erasure; on AWS KMS
  `reinstate` makes pre-erasure ciphertext readable again, and cached plaintext data keys stay in a
  replica's heap for up to the data-key cache window plus the time to the next sweep (a replica
  that serves no encrypt or decrypt keeps them until it does); `[REDACTED]` is an in-band marker — confirm
  erasure with `isKeyAvailable`; property-level `@JsonSerialize`/`@JsonDeserialize` on a field of an
  `@Encrypted`-carrying record type is unguarded and leaks plaintext on write; a restore brings
  erased keys back — re-apply the erasures; on postgres an erased key stays in the key table's
  pages until `VACUUM FULL encryption_keys`, and in the WAL, the WAL archive, replicas and base
  backups until they are recycled or expire, and on the filesystem in the freed blocks of the key
  file (see the GDPR guide); on SQLite a page rebuild can, rarely, leave a stale copy of an erased
  key in the database file and in an online backup until a `VACUUM` (back up with `VACUUM INTO`),
  a WAL-shipping replicator keeps the shipped `-wal` frames for its own retention, and with an
  engine other than the SQLite key store nothing truncates the `-wal` file after a forget;
  cross-replica cache eviction depends on the forget
  signal's LISTEN connection, bounded by the cache TTL; with `PostgresCryptoEngine` on the
  application pool, a `TRANSACTIONAL_LOCAL` or `EXTERNAL_EFFECT` projection over `@Encrypted` read
  models holds two connections while its batch runs, so P such projections catching up at once
  need at least P+1 connections (2P recommended).
- **GDPR**: a dead-lettered command's personal data is protected only by its own `@Encrypted`
  components (otherwise plaintext until the dead-letter retention sweeper deletes the row); the query
  cache eviction reaches this process only; `ForgetSubjectService` and `ExportSubjectDataService`
  record the requester but do not authorize it — authorize the caller first; nothing re-drives an
  interrupted erasure on its own — call `forget` again.
- **Audit**: an `AuditStore.save()` failure does not fail the command — it is logged at ERROR and that
  audit row is lost; `userId` is plaintext; the raw idempotency key is the primary key of
  `command_inbox` and is stored on a dead-letter row.
- **Query cache**: TTL and event-driven invalidation are caching controls, not security controls;
  eviction is per query type; without a `QueryAuthorizer` a cache hit skips the handler's
  authorization. `QueryAuthorizer.authorize(UserId user, Query<?> query)` takes the caller first,
  as `CommandAuthorizationPolicy` does.
- **Metrics**: `stream.id` is never a metric tag; `subscriptions.listener.reconnects` cannot signal a
  dead push path — use the health detail.
- **Integrations**: `@StreamRuneComponent` needs component scan; the `StreamRune` facade is a
  programmatic bootstrap, not an injectable bean (inject `CommandBus`); SSE is live and not durable
  — at-most-once to connected clients, no replay, and a slow subscriber is disconnected; Quarkus needs Quarkus REST for the request filter and SSE and selects
  crypto backends, SSE and the query cache at build time; a permanent takeover stamp failure keeps a
  leader in a WARN-and-retry standby loop rather than turning health `DOWN`.
- **Native image**: sealed hierarchies must be registered at the sealed type in
  `reachability-metadata.json`; Micronaut needs `-H:+SharedArenaSupport`.
- **JPMS**: `streamrune-core`, `streamrune-test`, `streamrune-crypto-api` and
  `streamrune-aws-kms-crypto` are explicit modules; the other fourteen are automatic modules with
  declared names. Each explicit module requires transitively the modules its exported signatures
  name, so an application module that requires it alone reads them: `org.streamrune.crypto` brings
  `org.streamrune.core`, Jackson's `databind` and `core` and SLF4J; `org.streamrune.test` brings
  `org.streamrune.core`, `org.streamrune.runtime`, `org.streamrune.crypto`, JUnit's
  `org.junit.jupiter.api` and Jackson's `databind` and `core`. An application module makes the
  packages of its events, snapshot states, saga states, read-model rows and commands readable: it
  exports them (enough for public records), or opens them to `com.fasterxml.jackson.databind`,
  which serializes them, and to `org.streamrune.crypto`, which reads the subject id an `@Encrypted`
  component names. Without that the first append fails with an `EventStoreException` whose cause
  quotes the `InaccessibleObjectException` and the module that lacks the access (through a
  `CryptoMappingException` when that module is `org.streamrune.crypto`). A command record that is
  not public, or whose package is not exported, has its package opened to `org.streamrune.runtime`
  as well: the dead-letter retry reads a command's components before it replays it, and it does not
  replay a command with an `@Encrypted` component it cannot read (a `WARN` names the component, and
  the attempt counts as failed).

### License

StreamRune is dual-licensed.

- **Business Source License 1.1** (`LICENSE`; SPDX `BUSL-1.1`). Licensor: Martin Bednář. You may copy,
  modify, create derivative works, redistribute and make non-production use of the Licensed Work. The
  **Additional Use Grant** permits use by any organization whose total annual gross revenue, combined
  with that of its affiliates, does not exceed **USD 5,000,000**. **Change Date:** four years from the
  date the Licensed Work is published under the License, after which that version is governed by the
  **Change License, Apache License, Version 2.0**. The License applies separately to each version.
  BSL 1.1 is source-available, not an OSI open source license, until the Change Date.
- **Commercial license** (`LICENSE-COMMERCIAL.md`) for organizations above the revenue threshold:
  production use without the Additional Use Grant's restriction, negotiated per customer. Contact
  **licensing@streamrune.com** with your organization, intended use case, expected scale and a contact
  person.

Every published jar, sources jar and Javadoc jar bundles `LICENSE`, `NOTICE` and
`LICENSE-COMMERCIAL.md` under `META-INF`, and the POM's single `<license>` entry names `Business
Source License 1.1`. External code contributions are not accepted until a Contributor License
Agreement is in place; issues and bug reports are welcome (`CONTRIBUTING.md`).
