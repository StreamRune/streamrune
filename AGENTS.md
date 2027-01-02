# AGENTS.md

Instructions for coding agents, and a reference for anyone who works on the StreamRune framework.
Licensing, the Developer Certificate of Origin and the contribution policy are in
`CONTRIBUTING.md`.

## 1. The repository

StreamRune is a CQRS and event-sourcing framework for Java 25 with PostgreSQL (or, for a single
instance, one SQLite file) as its event store and integrations for Spring Boot, Quarkus and Micronaut. Applications wire it with builders and
plain constructors, and the integrations use the same builders. It is one Gradle build: the root
`build.gradle.kts` configures every module (there are no convention plugins), versions live in
`gradle/libs.versions.toml` and the module list in `settings.gradle.kts`.

| Module | What it holds | Its tests need Docker |
|---|---|---|
| `streamrune-core` | The API: event store contracts, aggregate types, envelopes, upcasting | no |
| `streamrune-runtime` | Command bus, projections and their runners, sagas, the outbox poller, dead-letter retry, subscriptions | no |
| `streamrune-test` | The test kit: in-memory stores and buses, fixtures, contract suites | no |
| `streamrune-postgres` | The PostgreSQL event store and stores, the schema migrations | yes |
| `streamrune-sqlite` | The SQLite backend: the database handle with its instance guard, every store, the schema series | no |
| `streamrune-crypto/streamrune-crypto-api` | Encryption at rest for `@Encrypted` components in events, snapshots, saga state, read models and dead-lettered commands: the crypto-shredding Jackson module and the caching engine | no |
| `streamrune-crypto/streamrune-filesystem-crypto` | The crypto engine with keys in a directory | no |
| `streamrune-crypto/streamrune-postgres-crypto`, `streamrune-vault-crypto`, `streamrune-aws-kms-crypto` | Crypto engines with keys in PostgreSQL, HashiCorp Vault and AWS KMS | yes |
| `streamrune-crypto/streamrune-sqlite-crypto` | The crypto engine with keys in a SQLite file, and the SQLite forgotten-subject store | no |
| `streamrune-integration/streamrune-integration-api` | What the three integrations share: metrics, request identity, startup validators | no |
| `streamrune-integration/streamrune-spring`, `streamrune-quarkus`, `streamrune-micronaut` | The three integrations | yes |
| `streamrune-integration/streamrune-spring-boot-starter` | The Spring Boot starter: dependencies only, no sources | — |
| `streamrune-integration/streamrune-quarkus-it` | A Quarkus application built and started by the Quarkus Gradle plugin on `streamrune-quarkus`, Quarkus REST and Agroal: what only a full Quarkus start shows (configuration validation, static initialization, a refused start); not published | yes |
| `streamrune-integration/streamrune-quarkus-headless-it`, `streamrune-quarkus-classic-it` | The same on SQLite without the optional extensions, and with RESTEasy Classic in the place of Quarkus REST; not published | no |
| `streamrune-integration/streamrune-e2e` | End-to-end crash-recovery and broker suites, not published | yes |
| `streamrune-integration/streamrune-integration-tck` | What the three integrations' tests share: the wiring contract each of them runs, the configuration oracle and the doc reading of their doc-lint tests; not published | no |
| `streamrune-outbox/streamrune-kafka-outbox`, `streamrune-rabbitmq-outbox` | Transactional outbox publishers for Kafka and RabbitMQ | yes |

Where each topic is written down:

- `README.md`: the overview and the module table. `docs/QUICKSTART.md`: a first application.
- `docs/guide/`: `concepts.md`, `getting-started.md`, `testing.md` (the test kit), `production.md`
  (PostgreSQL setup, health checks, the metrics table, duration properties, operations runbooks),
  `configuration.md` (every configuration property and its default), `migrating-from-axon.md` and
  `advanced/`, one guide per feature (outbox, sagas, GDPR erasure, idempotency and more).
- Each module's `README.md`: its API and, for an integration, the configuration keys most
  applications set. Every key and its default are in `docs/guide/configuration.md`; the Quarkus
  README also lists every key, in an `application.properties` listing.
- `docs/adr/`: architecture decisions. `docs/reference/api.md`: the API reference.
  `CHANGELOG.md`: what each version changes. `docs/reference/release-1.0.0.md`: what `1.0.0`, the
  first release, ships, area by area; its `CHANGELOG.md` entry links to it.

A change to behaviour updates the guide and the README that describe it in the same pull request.

## 2. Build and test

Gradle provisions the Java 25 toolchain; running Gradle itself needs JDK 17 or newer.

| Command | What it runs | Typical wall time |
|---|---|---|
| `./gradlew quickCheck` | Compiles every source set of every module, runs `spotlessCheck`, the tests of the nine modules listed as Docker-free in the root build script (`dockerFreeModules`), every doc-lint test and the public API check (`verifyApiSurface`, section 3). No JaCoCo, no Javadoc, no Testcontainers. | about 3 minutes when the runtime and SQLite tests run, under a minute when they are up to date |
| `./gradlew build` | What the `build` check runs in CI: every test suite, Javadoc (a warning fails it, such as a public method whose comment lacks a `@param` or `@return`), the coverage gates, `spotlessCheck` and the build's own verification tasks. Needs Docker. | about 7 minutes; `streamrune-postgres`'s suite is the longest |
| `./gradlew :streamrune-core:test` | One module's tests | |
| `./gradlew :streamrune-core:test --tests "DeadLetterRetryPolicyTest"` | One test class; `--tests` also takes a pattern such as `"*RetryPolicy*"` | |
| `./gradlew :streamrune-integration:streamrune-spring:test` | A nested module's tests | |
| `./gradlew postgresTest -PpostgresImage=postgres:17-alpine` | The PostgreSQL-backed suites on another server version, as the `postgres-17` check runs them | |
| `./gradlew :streamrune-integration:streamrune-quarkus-it:test -PquarkusTestVersion=4.0.2.1` | A Quarkus module's tests on another Quarkus version than the one `streamrune-quarkus` is compiled against, as the `quarkus-4` job runs them | |
| `./gradlew :streamrune-integration:streamrune-micronaut:test -PmicronautTestVersion=5.3.3` | The Micronaut integration's tests on a newer micronaut-core than the one it is compiled against, as the `micronaut-5.3` job runs them | |
| `./gradlew frameworkLibrariesTest -PlibrariesOf=quarkus` | The suites of the core, the runtime and the stores on the Jackson, Flyway, pool and driver versions the BOM of `spring-boot`, `quarkus` or `micronaut` manages, as the `framework-libraries` job runs them | about 20 minutes |
| `./gradlew :streamrune-integration:streamrune-e2e:brokerTest` | The Kafka and RabbitMQ end-to-end suite, which is not part of `check` | |
| `./gradlew docLintTest` | The doc-lint tests of every module (section 5); `check` and `quickCheck` run them too | seconds |
| `./gradlew apiDump` | Rewrites each published module's `api/<module>.api` from its compiled public API, after a deliberate API change (section 3) | seconds |
| `./gradlew spotlessApply` | Formats the Java sources | |
| `./gradlew :streamrune-runtime:jmh -PjmhIncludes=ProjectionRunnerBenchmark` | The JMH benchmarks of a module whose name matches; `-PbenchCi` gives them the nightly settings (section 2, Benchmarks) | seconds to minutes per benchmark |

- **`quickCheck` is the inner loop, `build` is the gate.** A green `quickCheck` says nothing about
  the Testcontainers suites, the coverage gates or Javadoc: run `./gradlew build` before every pull
  request. Every task `quickCheck` runs is one `build` runs as well, and a `build` after a green
  `quickCheck` reuses its test results.
- **Docker** is needed by the modules marked "yes" above: their tests start PostgreSQL, Kafka,
  RabbitMQ, Vault or LocalStack through Testcontainers. Every PostgreSQL container comes from
  `PostgresTestImage.container()` (`gradle/test-support/`): the image from `-PpostgresImage`, no SSL
  request, the port published on loopback. `verifyPostgresTestImage`, part of `check`, fails the
  build on a test that constructs a container or names an image of its own.
- **Coverage gate.** `check` fails a module below 0.80 instruction or 0.80 branch coverage
  (`streamrune-spring-boot-starter` is exempt; `streamrune-e2e` and `streamrune-quarkus-it` have
  no main sources). A build that fails after all its tests passed has usually failed this gate;
  the module's report is `build/reports/jacoco/test/html/index.html`.
- **Test summary.** Every test task writes `<module>/build/test-summary.txt` (for a test task not
  named `test`: `test-summary-<task>.txt`): the totals, one line per failure (the test, the first
  line of its exception, joined with the lines after it when it ends in a colon as an AssertJ
  message does — each line cut to 120 characters, and a message longer than 600 cut in its middle,
  so the verdict at its end stays — and the first stack frame in `org.streamrune`) and the ten slowest tests. A failure
  outside any test, such as a test JVM that stops, is listed under the run's name and counted on its
  own. Every test task, `check`, `build` and `quickCheck` ends with the line
  `N tests, F failed — see build/reports/test-summary.txt`, where F counts both kinds of failure;
  that file collects the summaries of the build's test tasks, each with the time and the build that
  wrote it. The counts are those of the test tasks that ran in this build: their tests ran, or their
  result was up to date or came from the build cache. A test task that fails after it starts and
  before its tests do, when Gradle cannot provision its toolchain or resolve its test classpath,
  counts with the summary an earlier build left; Gradle's failure block below the line names the
  cause. A test task of the build that did not run — its test sources do not compile, or the build
  stopped before it without `--continue` — is named in the file with its last summary, which is not
  counted, and the line says how many: `N tests, F failed, K test tasks did not run — see …`. A
  test task skips on a condition of its own through `enabled`, which the summary lists as not run,
  never through an `onlyIf` of its own (the root build script says why). A test task that fails for
  a reason of its own prints the line too: with no test matching `--tests` it reads
  `0 tests, 0 failed`, and Gradle's failure block below it says "No tests found for given
  includes". Read the summary before the HTML reports under `build/reports/tests/`.
- **Mutation testing.** `./gradlew :streamrune-core:pitest` and `./gradlew :streamrune-runtime:pitest`
  run PIT, which changes the compiled code one small mutation at a time and lists every mutant no
  test detects; the task prints the path of its report (`build/reports/pitest/index.html`). It is
  not part of `check`. `-PpitestTargets=` narrows the mutated classes and `-PpitestTests=` the tests
  run against them, both comma-separated globs that default to `org.streamrune.*`:
  `./gradlew :streamrune-core:pitest -PpitestTargets=org.streamrune.core.DeadLetterRetryPolicy`.
  PIT first runs every selected test once to see what it covers: about three minutes over all of
  `streamrune-runtime`'s tests, seconds with `-PpitestTests` narrowed to the class's own test. A
  narrowed run can report a mutant as surviving that a test outside the selection kills, so confirm
  a survivor without `-PpitestTests` before writing a test for it.
- **Exit codes.** Never pipe Gradle through `tail`, `grep` or `head` when its result matters: the
  pipeline reports the status of its last command, not Gradle's. Redirect and print the status
  instead, `./gradlew build > build.log 2>&1; echo "EXIT=$?"`, and start a full build in the
  background.
- **Benchmarks.** `streamrune-runtime`, `streamrune-postgres` and `streamrune-filesystem-crypto`
  have JMH benchmarks in `src/jmh` (`jmhModules` in the root build script; the README in each
  `src/jmh` describes them). `check` compiles them and runs their smoke tests (`jmhSmokeTest`,
  which invokes every benchmark method twice outside the harness); the harness itself runs only on
  demand (`./gradlew :<module>:jmh`) and in the nightly `benchmark.yml` workflow, which runs the
  three modules with `-PbenchCi` (average time per operation in microseconds, two forks of three
  warmup and five measurement iterations of a second) and records the results on the `gh-pages`
  branch; a judge job compares the newest point of each benchmark with the median of its previous
  nine points and fails the run, with a warning and a job summary table, on a clear regression
  (over 2.5 times that baseline in the two newest points, or over 1.5 times it relative to its run
  in three of the last four). Nothing is commented on a commit.
  `streamrune-runtime/src/jmh/README.md` says how to read that history.
- **Reused results.** The build cache and the configuration cache are on, so an unchanged test task
  reports `UP-TO-DATE` or `FROM-CACHE` without running. `--rerun` runs one task again:
  `./gradlew :streamrune-core:test --rerun`.

## 3. Conventions

- **Explicit code, no hidden behaviour.** Every component exists because a builder or a constructor
  created it, and the three integrations create theirs with the same builders. An annotation is
  configuration that a named component reads: `@RequireRole` and `@RequirePermission`
  for the authorization check, `@Encrypted` for the crypto-shredding module, `@Auditable` and
  `@Cacheable` for the auditing and caching query buses, `@ProjectionConfig` for an integration's
  projection registration. A new annotation comes with the component that reads it.
- **Comments and javadoc state what the code does now, and why,** in the present tense (section 5).
- **No `--enable-preview`.** Published class files must load on any Java 25 runtime, so the
  framework uses finalized language features only.
- **Commits** follow Conventional Commits with a scope, for example `fix(outbox): …`; the types and
  a template are in `.gitmessage` and `CONTRIBUTING.md`. Sign off every commit with
  `git commit --signoff`: the `dco` check verifies that the trailer names the commit's author.
- **Pull requests** go to `main` and are squash-merged. The required checks are `build`,
  `postgres-17` and `dco`.
- **Formatting** is google-java-format through Spotless. `check` runs `spotlessCheck`, so `build`
  and the `build` check in CI fail on a formatting violation; the pre-commit hook
  (`gradle/hooks/pre-commit`, installed by `./gradlew installGitHooks` and by every `build`) runs
  the same check before each commit, and `./gradlew spotlessApply` fixes what it reports.
- **The public API is recorded.** Each published module has `api/<module>.api`: its public types
  (in an exported package, not marked `@Internal`) with their supertypes and their public members,
  and the protected members of a non-final type, with generic signatures, annotation defaults, the
  retention and targets of annotation types and the order of enum constants. `verifyApiSurface`,
  part of `check` and `quickCheck`, fails when the compiled module differs from that file, and
  lists type by type the removed or changed lines apart from the added ones; a removed or changed
  line can break code written against the API, unless it only widens what the API declares. After
  a deliberate change, `./gradlew apiDump` rewrites the file and the pull request carries it, so
  every API change is visible in review; from `1.0.0` on, a breaking change waits for a major
  version unless it is outside the public API (README, "API stability": the integrations' `@Bean`,
  producer and factory methods and the constructors of their properties types are listed but are
  wiring). The same task enforces the rules of `@Internal`: no public signature names a StreamRune
  type that is `@Internal`, nested in one, not exported, not reachable or not on the class path,
  and every `@Internal` declaration carries the `@hidden` javadoc tag (read from the parsed sources
  and counted against the class files). The checker is `gradle/api-check/ApiSurfaceCheck.java`;
  `testApiSurfaceCheck`, part of `check` and `quickCheck`, runs `ApiSurfaceCheckTest.java` beside
  it on compiled fixtures.
- **Code compiled against the last release keeps running.** `verifyBinaryCompatibility`, part of
  `check` in the modules `binaryCheckedModules` lists in the root build script, compares the
  module's jar with the released one and fails on a member a caller cannot link to, and on a
  method without a body added to an interface. The released version is the newest one `CHANGELOG.md`
  lists. The report is `build/reports/binary-compatibility.html` of the module.
- **Twin backends.** `streamrune-postgres` and `streamrune-sqlite`, and their crypto modules,
  implement the same stores. The stores' backend-neutral logic lives once in
  `org.streamrune.runtime.jdbc` of `streamrune-runtime`: the event read path (`EventReadPath`) and
  append support (`EventAppendSupport`), the checkpoint fence's decisions (`CheckpointFenceRules`),
  the saga store's rules and reads (`SagaRows`), the projection repository's rules
  (`ReadModelRules`, `AfterCommitActions`) and the outbox store's rules (`OutboxRules`), with the
  stream keys (`StreamKeys`), the object mappers (`StoreObjectMappers`), the cause walker
  (`Causes`) and the batch loop of the retention deletes (`RetentionBatches`). Each backend plugs
  into them through narrow seams: its `JdbcInstantCodec` for timestamps and flags, its
  `AppendFailureClassifier` for append failures; the rules every value an append or a snapshot
  save stores meets, on every backend alike, are `StorableJson`. The crypto cipher with its self-check and retries
  (`VerifiedCipher`), the v1 wire format (`AesGcmV1Format`) and the JDBC key store and
  forgotten-subject SQL (`JdbcSubjectKeyStore`, `JdbcForgottenSubjects`) live once in
  `streamrune-crypto-api`; each backend supplies only its `JdbcCryptoDialect`. A change to a store
  of one backend mirrors by hand only its backend shell (SQL text, connections, transactions and
  locks, clock and id-set binding, claim ordering, the statement of each retention batch, the
  append overloads and Postgres NOTIFY, the saga writes, the outbox claim and status writes,
  SQLite's batch joining and jsonb emulation) in its twin of the other backend, in the same pull
  request, in either direction, or the pull request says why the twin needs none. A behaviour both must share gets a case in the
  store's contract suite in `streamrune-test`, which runs on both.
- **Build scripts and the configuration cache.** Code that runs at execution time (`doLast`,
  `onlyIf`, a test listener) captures plain values computed at configuration time, never `project`
  or a top-level declaration of the script; the root `build.gradle.kts` keeps such helpers in nested
  `object`s.

## 4. Testing conventions

- **A failing test first.** Every behaviour change starts with a test that fails without it.
- **One mutant per fix.** Prove that the test guards the change: remove the change, run the covering
  tests, see them fail, restore it. `pitest` does the same for every mutation of a class.
- **The kit instead of hand-written doubles.** `streamrune-test` (package `org.streamrune.test`)
  provides the following; `docs/guide/testing.md` shows the most used ones in examples:
  - in-memory stores and buses: `InMemoryEventStore`, `InMemoryEventStoreFactory`,
    `InMemoryCommandBus`, `InMemoryQueryBus`, `InMemoryEventSubscription`, `InMemoryOffsetStore`,
    `InMemoryOutboxStore`, `InMemoryDeadLetterQueue`, `InMemoryProjectionDeadLetterStore`,
    `InMemoryProjectionRepository`, `InMemorySagaStore`, `InMemorySagaDeadLetterStore`,
    `InMemoryCommandInbox`, `InMemoryCryptoEngine`;
  - fixtures: `DeciderFixture`, `EventStoreFixture`, `ProjectionFixture`, `SagaFixture` (a saga
    over in-memory stores, a bus that records its commands, a `MutableClock` and the timeout
    runner), `EventStreamFixtures` (an event stream recorded to a JSON file and replayed);
  - `MutableClock`: tests advance time instead of sleeping. The runners, the outbox poller, the
    subscriptions and `StreamRune` take it through `clock(Clock)` on their builders;
  - fault injection: `FaultInjectingEventStore`, `FaultInjectingSagaStore`,
    `FaultInjectingSagaDeadLetterStore`, `FaultInjectingDeadLetterQueue`, `FaultInjectingOffsetStore`,
    `FaultInjectingProjectionDeadLetterStore` and `FaultInjectingOutboxStore` forward every method of
    their port to a delegate and consult a `FaultSchedule` (`failOnce`, `failAt`, `failAlways`,
    `crashAfter`; `InjectedFaultException`); `FaultInjectingCommandBus` does the same for the
    command bus and is the base class of a bus decorator in a test. It extends
    `ForwardingCommandBus` of `streamrune-core`, the fault-free base class of a bus decorator in an
    application;
  - recording doubles: `RecordingStreamRuneMetrics` (every metrics call under its `MetricNames`
    meter) and `ScriptedSubscriptionLeadership` (a lease the test grants, denies and revokes);
  - `EventPayloadAssertions` for payload round trips and `SagaEnvelopes` for the envelopes of a
    saga's replies.
- **Contract suites.** A new implementation of a store interface extends the matching abstract
  suite of `streamrune-test` in its test sources (`OutboxStoreContract`, `SagaStoreContract` and the
  others that [docs/guide/testing.md](docs/guide/testing.md) lists) and so passes the tests every
  implementation passes.
- **The wiring contract.** `IntegrationWiringContract` (`streamrune-integration-tck`) holds the
  rules the Spring, Quarkus and Micronaut integrations keep alike: the startup refusals, the
  fail-closed request identity, the health check's name and details, the warning for a saga runner
  without a lease, runners stopped before the database closes, the bound defaults, the dead-letter
  rules the command bus and its retry runner answer a keyed re-send by. Each
  integration's `*IntegrationWiringContractTest` starts its own container through the contract's
  hooks, on the test kit's in-memory stores or on PostgreSQL, and its
  `*SqliteIntegrationWiringContractTest` runs the same contract on SQLite (`supportsMultiInstance()`
  answers `false` there, leaving out what needs several instances on one database). The read-model
  routing scenarios are `MultiReadModelStoreScenario` (two PostgreSQL databases, real leases) and
  `SingleInstanceMultiReadModelStoreScenario` (two SQLite files, no leadership). A behaviour that
  crosses the three integrations gets a contract test first; the beans such a test adds are in
  `ContractBeans`. `IntegrationParityContract` (beans in `ParityBeans`) holds further rules, among
  them the choice between several beans of one type, refused values and names, and the stop order
  of the sweepers; each integration's `*IntegrationParityContractTest` runs it through the hooks of
  its wiring contract.
- **Durable multi-step flows.** A flow that writes in more than one step (an append and an offset, a
  claim and a publish, a saga step and its command) lists its crash points, one after each write,
  and has a test per crash point that stops the flow there, runs it again and asserts that it
  converges. `FaultSchedule.crashAfter(method)` on the fault-injecting store of the write stops it
  there; `SagaFixture.redeliver()` delivers a saga's events again at the same offsets.
- **PostgreSQL containers** come from `PostgresTestImage.container()` (image from
  `-PpostgresImage`, no SSL request, port published on loopback), and a module whose tests start
  one is listed in `postgresBackedModules` in the root build script.

## 5. Public text

Everything in this repository is published: code, comments, javadoc, test names, log messages,
build files, guides, commit messages and pull request descriptions. All of it follows three rules:

- Present tense. Say what the code does and why, not how it came to be.
- No labels from issue trackers, reviews or private notes, and no reference to material a reader
  cannot open.
- No space before a period.

`InternalTrackerIdRatchetTest` in `streamrune-core` reads every `.java`, `.md` and build file in the
repository, and the files without an extension it publishes (`.gitmessage`, `.gitignore`,
`LICENSE`, `NOTICE`, `CODEOWNERS`, the git hook, `gradlew`), and fails on tracker and review labels
(review-finding labels included, and a work-item, audit-round or review-area label at the front of
an identifier, a test name or a string id, in either letter case and in test sources too, or glued
inside a camel-case name), on
references to private review material and on history wording: a reviewer named by role, a
numbered roadmap stage, work deferred to the roadmap, and outside test sources and code samples
the state before or after a fix and the words that narrate an earlier behaviour (the test's
javadoc lists them). It also fails on a space before a period in prose — the comments of a
`.java` file (javadoc, a one-line comment, a line comment on a line of its own) and markdown outside
fenced blocks — and it reads a phrase across a line break, so a reflowed comment does not hide one.
Write a state as it is: "cannot", "is not", "has lost it", and "the clock that computes" for a
purpose. Its failure message lists every offending `file:line` with the rule it breaks. The other
repository-wide ratchets:

- `LogSinkPolicyRatchetTest` (`streamrune-core`): an identifier reaches a log record or a thread name
  only through the sanitizer.
- `LoggingFacadeRatchetTest` (`streamrune-core`): logging goes through SLF4J, never `System.Logger`
  or `java.util.logging`.
- `SagaProvenanceWriterRatchetTest` (`streamrune-core`): only the listed files bind a dispatch cause
  or create a saga origin.
- `SagaStateWriteRatchetTest` (`streamrune-postgres`, in its own task
  `:streamrune-postgres:sagaStateWriteRatchetTest`, which `check` and `quickCheck` run): every
  statement of any module that writes `saga_state` is classified, and a write that can end a saga's
  forward phase belongs to its backend's saga store (on Postgres it takes the saga's fence lock).

Prose that mirrors code changes in the same commit as the code; the doc-lint tests (`*DocLintTest`,
run by `./gradlew docLintTest`, `check` and `quickCheck`) fail when it does not:

- a meter constant in `MetricNames` and the `### Metrics` table of `docs/guide/production.md`
  (`MetricNamesDocLintTest`, which also checks the integration-api README's meter table and every
  meter name in the guides and on the pages `gradle/doc-lint-pages.txt` lists: the README,
  `docs/QUICKSTART.md` and `docs/reference/api.md`);
- the kind of meter `MicrometerStreamRuneMetrics` registers and the `Type` column of both meter
  tables (`MeterTypeDocLintTest` in `streamrune-integration-api`);
- a relay component name in `RelayComponentNames`, or an integration's health check name, and the
  two health tables of `docs/guide/production.md` (`RelayComponentNamesDocLintTest`);
- a public type of the test kit and `docs/guide/testing.md` and `streamrune-test/README.md`
  (`TestKitDocLintTest`): a heading or a code span of the type's name alone in the guide, a heading
  or the first cell of a row of the type table in the README;
- a configuration property or its default and `docs/guide/configuration.md`, the configuration
  metadata of Spring and Micronaut (`additional-spring-configuration-metadata.json`,
  `configuration-metadata.json`) and the Quarkus README's listing, and every guide table with a
  `Default` column (`ConfigurationDocLintTest` in each integration). Its oracle is what the
  integration binds and reads: the properties types as the framework binds them, every bean
  condition and injected property, the keys looked up in code, its own and those it reads through
  the constants of `streamrune-integration-api`. Every `streamrune.` name of the guides, the README,
  the quickstart and the API reference is a key, a meter or a span attribute. A default is written
  the way the configuration reference describes (`7d`, `1m`, `—` for none);
- a change a user notices and `CHANGELOG.md`.

## 6. Pitfalls

- **`git stash` is shared** by every worktree of a clone, so another session can pop an entry. In a
  worktree, set work aside with a commit on your branch.
- **Quarkus client proxies.** A normal-scoped or intercepted `BaseProjection` subclass needs
  `quarkus.arc.transform-unproxyable-classes=true`, the Quarkus default, because
  `BaseProjection.process(List, ProjectionRepository)` is final.
- **Quarkus beans as the module's tests boot them.** The container tests run Arc without the
  bytecode transformation of a Quarkus build, and the classes Arc generates live in another
  classloader. A normal-scoped bean class therefore has a non-private no-argument constructor beside
  the one marked `@Inject` and no final method, and every observer, disposer and lifecycle callback
  (`@PostConstruct`, `@PreDestroy`) method is public; `QuarkusIntegrationWiringContractTest` checks
  every bean class of the module's main sources.
- **Micronaut collection injection.** A singleton registered at runtime
  (`ApplicationContext.registerSingleton`) is not reliably collected into an injected `List`; a
  test that needs a bean in such a list declares it as a compile-time bean in a `@Factory`.
- **`LogSinkPolicyRatchetTest` and `InternalTrackerIdRatchetTest` fail outside Gradle by design.**
  One test of each compares the files it reads with the files Gradle declares as the inputs of the
  `test` task, a list the task hands over (`-Dstreamrune.logsink.declared-sources`,
  `-Dstreamrune.publictext.declared-sources`): Gradle's default excludes leave a `.gitignore` out of
  every file tree, so the build declares the repository's one on its own. Run them with
  `./gradlew :streamrune-core:test`, not from an IDE.
- **Broker suites.** Kafka and RabbitMQ containers boot slowly under parallel container start, so the
  `@Tag("broker")` tests run in `brokerTest` (nightly and on release tags), not in `check`.
- **Testcontainers without Docker.** No test skips itself when Docker is missing: without a running
  Docker daemon the container suites fail, most of them in class setup, which the summary lists as
  `initializationError`.
- **The e-commerce demo** (a separate repository) builds against a sibling `../streamrune` checkout
  when one exists. A change to the public API is checked against the demo by building the demo with
  this checkout as that sibling.
