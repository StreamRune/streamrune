# Contributing to StreamRune

## Contributions — please read first

StreamRune is dual-licensed (Business Source License 1.1 and a commercial license). Until a
Contributor License Agreement (CLA) is in place, **we do not accept external code contributions**
(pull requests with code). Bug reports, reproducers, questions and feature ideas are very welcome —
please open an issue. Security problems: see `SECURITY.md`.

The build and test commands, the conventions and the known pitfalls of this repository are in
`AGENTS.md`, written for coding agents and people alike.

## Licensing of Contributions

By contributing to StreamRune, you agree that your contributions are
licensed under the Business Source License 1.1 (see `LICENSE`).

## Developer Certificate of Origin (DCO)

All commits must be signed off using the Developer Certificate of
Origin. The DCO is a lightweight legal statement: by signing off, you
certify that you wrote the code or otherwise have the right to submit
it under the project's license.

Full DCO text: <https://developercertificate.org/>

### How to sign off

Add a `Signed-off-by` trailer to every commit:

    git commit --signoff

This appends `Signed-off-by: Your Name <your-email@example.com>` using
the name and email from `git config user.name` / `user.email`. The `DCO`
check on a pull request requires that trailer to carry the name and
e-mail of the commit's author, so sign off as the author of the commit.

To retroactively sign off the most recent commit:

    git commit --amend --signoff --no-edit

## Commit messages

We use [Conventional Commits](https://www.conventionalcommits.org/): `<type>(<scope>): <summary>`,
for example `fix(outbox): release a claim once its lease expires`. Types: `feat`, `fix`, `docs`,
`test`, `refactor`, `perf`, `build`, `ci`, `chore`. Run `git config commit.template .gitmessage`
once to get the template in your editor.

### Pre-commit hook

StreamRune installs a pre-commit hook (via `./gradlew installGitHooks`,
run automatically on `./gradlew build`) that runs `spotlessCheck`
before every commit. If it fails, run:

    ./gradlew spotlessApply
    git add -u
    git commit --signoff

### PostgreSQL versions

StreamRune requires PostgreSQL 17 or newer, and CI runs every PostgreSQL-backed test suite of
`postgresTest` on 18 (the default) and on 17 (the `@Tag("broker")` suite runs on 18 only). To run those suites against another server version locally (Docker
required):

    ./gradlew postgresTest -PpostgresImage=postgres:17-alpine

A test never names a PostgreSQL image or constructs a container itself: it takes its container from
`PostgresTestImage.container()`, which reads the image from that property (default
`postgres:18-alpine`), sends no SSL request and publishes the port on loopback; on macOS on
every address, under a free port from 20000 to 32767, because Docker Desktop drops connections to a
port published on loopback when a suite connects often (set
`STREAMRUNE_TEST_POSTGRES_BIND_LOOPBACK=false` when the Docker endpoint on loopback is a tunnel to a
daemon elsewhere).
`./gradlew verifyPostgresTestImage` (part of `check`) fails the build on a hard-coded image, on a
container a test constructs itself, or on a module outside the PostgreSQL-backed list in the root
`build.gradle.kts` (`postgresBackedModules`) that starts a PostgreSQL container — add the module
there, and `.github/workflows/build.yml`'s `postgres-17` job picks it up through `postgresTest`.

### Quarkus versions

`streamrune-quarkus` is compiled against Quarkus 3.40 and its POM asks for that version. The
`quarkus-4` job (`.github/workflows/quarkus-4.yml`) runs the same compiled classes and tests on
Quarkus 4, and the test applications (`streamrune-quarkus-it`, `streamrune-quarkus-headless-it`,
`streamrune-quarkus-classic-it`) built and started by the Quarkus 4 Gradle plugin. To run them on
another version locally (Docker required for the first two modules):

    ./gradlew :streamrune-integration:streamrune-quarkus:test \
        :streamrune-integration:streamrune-quarkus-it:test \
        :streamrune-integration:streamrune-quarkus-headless-it:test \
        :streamrune-integration:streamrune-quarkus-classic-it:test -PquarkusTestVersion=4.0.2.1

The property raises the runtime classpath of the module's tests and the Quarkus of the test
applications: neither the compile classpath of `streamrune-quarkus` nor its published POM changes.

### Micronaut versions

`streamrune-micronaut` is compiled against micronaut-core 5.2 and its POM asks for that version. The
`micronaut-5.3` job (`.github/workflows/micronaut-5.3.yml`) runs the same compiled classes and tests on
micronaut-core 5.3. To run them on another version locally (Docker required):

    ./gradlew :streamrune-integration:streamrune-micronaut:test -PmicronautTestVersion=5.3.3

The property raises the runtime classpath of the module's tests and nothing else: neither the
compile classpath nor the published POM changes.

### Library versions of the frameworks

The core, the runtime and the stores are tested on the Jackson and Flyway of the version catalog, the
versions their POMs ask for. An application that imports the BOM of Spring Boot, Quarkus or
Micronaut runs them on the versions that BOM manages. The `framework-libraries` job
(`.github/workflows/framework-libraries.yml`) runs their suites once per BOM. To run one locally
(Docker required):

    ./gradlew frameworkLibrariesTest -PlibrariesOf=quarkus

`-PlibrariesOf` takes `spring-boot`, `quarkus` or `micronaut`. It reads Jackson and Flyway, and the
connection pool, the JDBC drivers and Caffeine where the BOM manages them, from the BOM at its
version in the catalog, and pins them on the runtime classpath of the tests: neither the compile
classpath nor a published POM changes.

### Benchmarks

Three modules have JMH benchmarks in `src/jmh`: `streamrune-runtime`, `streamrune-postgres` and
`streamrune-filesystem-crypto`. Run a module's benchmarks with, for example:

    ./gradlew :streamrune-runtime:jmh -PjmhIncludes=ProjectionRunnerBenchmark

`check` compiles every benchmark and invokes each benchmark method twice outside the JMH harness
(`jmhSmokeTest`). The `Benchmarks` workflow (`.github/workflows/benchmark.yml`) runs all of them
every night and records the results on the `gh-pages` branch, which GitHub Pages shows as a chart
per benchmark at <https://streamrune.github.io/streamrune/dev/bench/>. A judge job then compares each
benchmark of the newest point with the median of its previous nine points and fails the run, with a
warning and a table in the job summary, when a benchmark is over 2.5 times that baseline in the two
newest points, or over 1.5 times it relative to the median of its run in three of its last four
points; nothing is commented on a commit. A change to a hot path is
worth a run of the benchmarks that cover it, on the change and on its base, on one machine.
`streamrune-runtime/src/jmh/README.md` describes the benchmarks, the nightly settings
(`-PbenchCi`) and how to read the history.
