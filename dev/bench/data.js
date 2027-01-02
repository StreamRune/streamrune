window.BENCHMARK_DATA = {
  "lastUpdate": 1798878176268,
  "repoUrl": "https://github.com/StreamRune/streamrune",
  "entries": {
    "StreamRune JMH": [
      {
        "commit": {
          "author": {
            "name": "Martin Bednář",
            "username": "xxBedy",
            "email": "martin.bednar@streamrune.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "a36e28a2d634f08cd6f10401ee21da2160021684",
          "message": "ci(bench): nightly benchmarks with a history on gh-pages, and benchmarks for the Postgres store, crypto, serialization and projections (#99)\n\n## What changed\n\n**Benchmarks.** Four new JMH families, so the regression baseline covers the production hot paths and not only the in-memory ones:\n- `streamrune-postgres` (new `src/jmh`): `PostgresEventStore` append of 1 and 10 events, to a fresh and to an existing stream, and load of 10 and 100 events, against a real PostgreSQL built from the framework's migrations. `loadWithUpcasting` runs 1 and 2 upcast steps on that read path.\n  - Each trial recreates the schema, and each append iteration truncates the event table, so the database does not grow across iterations.\n  - Locally the benchmark starts a Testcontainers PostgreSQL. In CI it takes the `STREAMRUNE_BENCH_JDBC_URL` / `_USER` / `_PASSWORD` service container.\n- `streamrune-filesystem-crypto` (new `src/jmh`): serialization (encrypt) and deserialization (decrypt) of events with one and several `@Encrypted` fields. It goes through the production Jackson crypto-shredding path on the real AES-GCM filesystem engine, with keys in a temporary directory.\n- `streamrune-runtime`:\n  - `EventSerializationBenchmark`: loads 100 events through `InMemoryEventStore.serializing(...)` with 0, 1 and 2 upcast steps. It runs the same Jackson and `UpcasterChain` mechanism as `PostgresEventStore` without a database, so it is the low-noise CPU signal. The Postgres variant stays the production path.\n  - `ProjectionRunnerBenchmark`: one catch-up call of `PollingProjectionRunner.run` over a batch of events.\n\nEach module has a smoke test that runs every benchmark method twice outside the harness, wired into `check` (`jmhSmokeTest`). The Postgres smoke test follows `PostgresTestImage`.\n\n**JMH setup.** The JMH configuration is shared by the three modules, and results are written as JSON.\n- `-PbenchCi` forces one mode and unit for every benchmark (average time, µs/op) with fixed fork, warmup and measurement settings, and leaves out `PerfCandidatesBenchmark`.\n- `-PjmhIncludes=<regex>` selects benchmarks. It replaces a `-Pjmh.include` that two javadocs named but the plugin never supported.\n\n**`.github/workflows/benchmark.yml`.** Nightly at 01:30 UTC and on demand. It has two jobs.\n- `benchmark`:\n  - runs the three modules' JMH suites with `-PbenchCi` against a `postgres:18-alpine` service;\n  - merges the JSON results and uploads them as an artifact kept for 90 days;\n  - has a read-only token, and its checkout does not keep credentials.\n- `record` (`contents: write`, runs no build code):\n  - feeds the results to `benchmark-action/github-action-benchmark` v1.22.2, pinned by commit SHA;\n  - attributes each data point to the benchmarked commit (`ref: github.sha`);\n  - pushes the history to `gh-pages` (`dev/bench`) only for runs on `main`;\n  - comments on the commit when a benchmark is more than 30% slower than the previous point. It does not fail the run and mentions nobody.\n  - It records each commit once: when `main` has not moved, it adds no point and no repeated comment.\n  - The first run on `main` creates `gh-pages` as one empty commit. Once GitHub Pages serves that branch, the chart is at https://streamrune.github.io/streamrune/dev/bench/.\n  - Shared runners vary by about 10–20%, which is why the threshold is 130%.\n- Every action is pinned to a commit SHA.\n\n**Docs.**\n- The runtime JMH README covers every benchmark, local runs, `-PbenchCi` and the nightly history. Each new `src/jmh` has its own README.\n- CONTRIBUTING.md mentions the nightly benchmarks.\n- `production.md` no longer calls the JMH suite in-memory only.\n\n## Why\n\nThe JMH benchmarks ran only by hand and their numbers were kept nowhere, so a gradual slowdown would go unnoticed. Now every commit on `main` gets a nightly data point, and a large regression produces a comment on the commit.\n\n## How it was tested\n\n- `./gradlew build`: BUILD SUCCESSFUL, 9076 tests, 0 failed. This includes the three `jmhSmokeTest` tasks and the coverage gates.\n- The workflow's commands were run locally with `-PbenchCi` against a `postgres:18-alpine` container through the `STREAMRUNE_BENCH_*` variables:\n  - the JMH runs exited 0;\n  - the workflow's `jq` merge gives 32 results, all avgt in µs/op;\n  - the benchmark time is about 9 minutes, an estimated 14–18 minutes on `ubuntu-latest`.\n- actionlint 1.7.12 (with shellcheck) is clean.\n- The record step's history check was run against a valid, an empty, a malformed and a missing `data.js`. The workflow itself first runs after merge.\n- A review covered:\n  - workflow permissions;\n  - every pinned SHA, peeled through the API;\n  - the action's smaller-is-better semantics for JMH, checked in its source;\n  - the gh-pages bootstrap, replayed against a local bare remote;\n  - benchmark validity and the build integration.\n  - Its findings are fixed and it approves.\n\n\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-10T19:02:11Z",
          "url": "https://github.com/StreamRune/streamrune/commit/a36e28a2d634f08cd6f10401ee21da2160021684"
        },
        "date": 1794338048013,
        "tool": "jmh",
        "benches": [
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"0\"} )",
            "value": 190.0896966605098,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 272.47453344857644,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 283.16467435965404,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapPublishedEvent",
            "value": 0.31364210178476104,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapSkippedEvent",
            "value": 0.0012291222526578985,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"10\"} )",
            "value": 3.6440088257976675,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"100\"} )",
            "value": 13.133434087759118,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.commandBusThroughput",
            "value": 15.413971747813116,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.deciderDecide ( {\"stateSize\":\"0\"} )",
            "value": 0.048305348381744946,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.deciderDecide ( {\"stateSize\":\"10\"} )",
            "value": 0.04819076840778043,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.deciderDecide ( {\"stateSize\":\"100\"} )",
            "value": 0.04834281313151162,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"1\"} )",
            "value": 13.649521408471756,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"10\"} )",
            "value": 137.93009941424268,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"100\"} )",
            "value": 1395.201110001343,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"1\"} )",
            "value": 0.12927910759441574,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"10\"} )",
            "value": 0.2990665167943255,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"100\"} )",
            "value": 2.1286330599408876,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"1\"} )",
            "value": 0.21266435656051405,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"10\"} )",
            "value": 0.2183187026588072,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"100\"} )",
            "value": 0.35329359407981176,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"1\"} )",
            "value": 1293.7936157492834,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"10\"} )",
            "value": 1618.9453213194834,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"1\"} )",
            "value": 1294.951055113025,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"10\"} )",
            "value": 1593.9748968040808,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"10\"} )",
            "value": 624.4792515131237,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"100\"} )",
            "value": 1199.8051117140294,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 1296.6326781319517,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 1311.0866132377262,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.crypto.filesystem.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 13.929475638719802,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.crypto.filesystem.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 65.26532769133338,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.crypto.filesystem.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 22.253546323448948,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.crypto.filesystem.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 109.27696725788,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Martin Bednář",
            "username": "xxBedy",
            "email": "martin.bednar@streamrune.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "a32ee27a8e22ede941fccbfcce02488c96772f86",
          "message": "feat(tracing)!: events carry their command's span, outbox/publish links to it, and the tracing seam takes no nulls (#102)\n\n## What changed\n\nTrace links that work without application help, and a tracing seam without nulls.\n\n**Events carry the span of their command**\n- `EventMetadata` gains `spanContext` (a `SpanLink`, `SpanLink.NONE` by default, never null). The command bus writes the current command span into it. It reads that span from the first `OpenTelemetryCommandInterceptor` in the chain whose command area is on, whether the builder added the interceptor or the application registered it.\n- `TraceScope.link()` returns the ids of the span a scope started, or `NONE`. A span the sampler dropped still yields its link when its context is valid, so links hold under parent-based sampling.\n- Every link reads only `spanContext`, through `SpanLink.of(EventMetadata)`. This covers `subscription/{name}/deliver`, `saga/{type}/step` (live and replay), and the new `outbox/publish` link.\n- `traceId` (the caller's `X-Trace-Id`) is correlation data and never builds a link. Before this change the bus always wrote a null `spanId`, so no link ever formed with the shipped command bus.\n- What a client can influence is documented: the span id is always the server's. The trace id follows the request's OpenTelemetry context, so a `traceparent` header that the server's instrumentation accepts chooses it. No StreamRune header, baggage entry or request-context value is copied into it.\n\n**`outbox/publish` links to the command that wrote the entry**\n- `OutboxEntry` gains `traceLink()` (`NONE` by default). `outbox_events` gains nullable `trace_id` / `span_id` columns, added in the V001 baseline (pre-1.0).\n- In the append path the store always sets the entry's link from the source event's `spanContext`, so a mapper or caller cannot plant a link.\n- The relay passes the link to each entry's `outbox/publish` span.\n\n**The seam takes no nulls**\n- `SpanLink.NONE` (with `isPresent()`) replaces a null link everywhere.\n- The new `SpanBaggage` (`KEEP` / `replace(Map)`) replaces the nullable baggage parameter.\n- With `SpanAttributes.empty()`, those are the seam's empty values. `start(...)` rejects a null link, baggage or start time.\n- `NONE` and `KEEP` never reach OpenTelemetry. The output of the existing emitters is unchanged apart from the new links.\n\n**Robustness**\n- A malformed stored `spanContext` (a string, number, array, empty object, wrong types or invalid ids) reads back as `NONE`. Loading and replay never fail on it.\n- Only W3C ids are written, and `NONE` is left out of JSON entirely. The Spring and Quarkus admin outbox listings therefore show no `traceLink` for an unlinked entry.\n- A tracing whose `link()` throws yields `NONE` and never fails a command.\n\n**Docs:** `production.md` (the \"What a client controls\" table, links, the outbox link, the seam's empty values), `api.md`, `outbox.md`, the Javadoc of `EventMetadata` / `SpanLink` / `StreamRuneTracing` / `OutboxEntry`, and the CHANGELOG lines for every change above. The CHANGELOG also corrects the earlier claim that \"trace and span ids propagate into `EventMetadata`\".\n\n## Why\n\nThe subscription, saga and outbox links never formed with the framework's own command bus. A link built from the caller-supplied `traceId` would let a client attach its events to any trace. The null objects make the seam safe to implement and call before the 1.0 freeze.\n\n## How it was tested\n\n- `./gradlew build`: BUILD SUCCESSFUL, 9305 tests, 0 failed. `brokerTest`: 4/4, and every `outbox/publish` span carries its entry's link.\n- New tests, none of them with hand-built metadata:\n  - a command's events carry its span: through `.tracing(...)` and through `.interceptors(...)`; for a command dispatched from an interceptor's `after()` while the outer span is open; and for `executeAsync`;\n  - the subscription, saga step and outbox publish spans link to the command span;\n  - a client `X-Trace-Id` never reaches a link;\n  - NOOP or an area switched off gives `NONE`;\n  - a real bus against PostgreSQL stores the same link in `spanContext` and in the outbox columns;\n  - every malformed JSON shape reads back as `NONE`;\n  - a mapper- or caller-set outbox link is replaced.\n- Mutant checks (restored):\n  - a `peekLast()` in the hand-off fails the nested-command test;\n  - the old map-only JSON reader fails 8 malformed-value cases;\n  - a bus writing `NONE` fails 5 tests.\n- A review covered the security of the span context, the hand-off under nesting, retries, sagas, async and virtual threads, the null objects, persistence and JSON. Its findings are fixed.\n- The e-commerce demo builds and passes its tests against this branch, with no change needed.\n\n\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-12T06:01:48Z",
          "url": "https://github.com/StreamRune/streamrune/commit/a32ee27a8e22ede941fccbfcce02488c96772f86"
        },
        "date": 1794473501098,
        "tool": "jmh",
        "benches": [
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"0\"} )",
            "value": 109.1118015927248,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 170.29923938976842,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 171.7004615168467,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapPublishedEvent",
            "value": 0.17666903717202215,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapSkippedEvent",
            "value": 0.0009553135351049738,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"10\"} )",
            "value": 1.9217162363797933,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"100\"} )",
            "value": 7.418297826233294,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.commandBusThroughput",
            "value": 10.975261645539645,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.deciderDecide ( {\"stateSize\":\"0\"} )",
            "value": 0.03476003566039865,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.deciderDecide ( {\"stateSize\":\"10\"} )",
            "value": 0.034197067649755615,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.deciderDecide ( {\"stateSize\":\"100\"} )",
            "value": 0.03401627319040573,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"1\"} )",
            "value": 9.420400169468072,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"10\"} )",
            "value": 93.50110364002296,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"100\"} )",
            "value": 970.0653930166831,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"1\"} )",
            "value": 0.06398396848366064,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"10\"} )",
            "value": 0.1700732902656616,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"100\"} )",
            "value": 1.404824258910847,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"1\"} )",
            "value": 0.11805474389743101,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"10\"} )",
            "value": 0.12533837625909677,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"100\"} )",
            "value": 0.18006766384350664,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"NOOP\"} )",
            "value": 11.297839927101304,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_OFF\"} )",
            "value": 13.267126575464909,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_ON\"} )",
            "value": 13.552179844033711,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"1\"} )",
            "value": 677.380825492323,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"10\"} )",
            "value": 854.5946162115475,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"1\"} )",
            "value": 673.081705150651,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"10\"} )",
            "value": 862.900159689971,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"10\"} )",
            "value": 293.33194262717575,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"100\"} )",
            "value": 626.3421346550406,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 684.9414524045743,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 684.5770642314229,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.crypto.filesystem.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 10.567850966095792,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.crypto.filesystem.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 48.140160369656755,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.crypto.filesystem.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 14.677704694584014,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.crypto.filesystem.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 72.4339194825985,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Martin Bednář",
            "username": "xxBedy",
            "email": "martin.bednar@streamrune.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "5c373d1a3423c9ca5359bc101c4b2fb738897bc2",
          "message": "ci(snapshot): repeat a rate-limited upload after a pause, up to three attempts (#106)\n\n## What changed\n\nThe Publish Snapshot workflow repeats a failed upload after a 180-second pause, up to three attempts in all. Each attempt publishes a complete new timestamped snapshot.\n\n## Why\n\nUploading one module at a time (StreamRune/streamrune#105) cut the `429 Too Many Requests` answers from the Central Portal snapshot repository down to one file per run. That single file still fails the run, and rerunning it at once hit the limit again. A pause lets the repository's rate window pass.\n\n## How it was tested\n\n- The workflow only runs on `main` after a green Build. The run after this merge is the test.\n- The change touches only the publish step.\n\n\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-12T12:20:15Z",
          "url": "https://github.com/StreamRune/streamrune/commit/5c373d1a3423c9ca5359bc101c4b2fb738897bc2"
        },
        "date": 1794504543408,
        "tool": "jmh",
        "benches": [
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"0\"} )",
            "value": 141.3982331622555,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 216.024321624449,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 217.5944554448587,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapPublishedEvent",
            "value": 0.23754522973807987,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapSkippedEvent",
            "value": 0.0009270123438042651,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"10\"} )",
            "value": 2.3003834869448485,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"100\"} )",
            "value": 10.33650804297225,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.commandBusThroughput",
            "value": 13.062324396807966,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.deciderDecide ( {\"stateSize\":\"0\"} )",
            "value": 0.040621752318527785,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.deciderDecide ( {\"stateSize\":\"10\"} )",
            "value": 0.04066619164184432,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.deciderDecide ( {\"stateSize\":\"100\"} )",
            "value": 0.04064654023728135,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"1\"} )",
            "value": 11.64156071316265,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"10\"} )",
            "value": 113.54396757877718,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"100\"} )",
            "value": 1136.3027256356725,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"1\"} )",
            "value": 0.08966825018210213,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"10\"} )",
            "value": 0.23773904760974385,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"100\"} )",
            "value": 1.749416480584036,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"1\"} )",
            "value": 0.1667728529787455,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"10\"} )",
            "value": 0.16689825519882623,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"100\"} )",
            "value": 0.26136393999765306,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"NOOP\"} )",
            "value": 13.43727285902404,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_OFF\"} )",
            "value": 15.770953700415351,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_ON\"} )",
            "value": 16.40961852513692,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"1\"} )",
            "value": 977.4648773410379,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"10\"} )",
            "value": 1338.0851015094238,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"1\"} )",
            "value": 1046.4185762959976,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"10\"} )",
            "value": 1158.3416033263907,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"10\"} )",
            "value": 392.52485997418876,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"100\"} )",
            "value": 790.0473400555068,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 862.6993346683103,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 878.7674285421224,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.crypto.filesystem.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 11.705833914443959,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.crypto.filesystem.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 54.413400485928705,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.crypto.filesystem.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 17.0460263079719,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.crypto.filesystem.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 83.38056325113118,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Martin Bednář",
            "username": "xxBedy",
            "email": "martin.bednar@streamrune.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "f3d720219452e2fcae828c220eec5696c8d07b80",
          "message": "fix(tracing): what a span records, one trace per poll, async and switched-off SDK, vendor-neutral names, and texts that say what is true (#110)\n\nTracing data, semantics, names and texts: what a span records, which spans a deployment gets, and what the documentation says about both.\n\n## What changes\n\n**Names**\n- `OpenTelemetryCommandInterceptor` is `TracingCommandInterceptor`, and `CommandInterceptorOrdering.ORDER_OPEN_TELEMETRY` is `ORDER_TRACING`: the interceptor takes a `StreamRuneTracing` and names no OpenTelemetry type, like `TracingEventListener` and `TracingProjectionDecorator`. Breaking rename, no alias (pre-1.0); `api/streamrune-runtime.api` records it.\n\n**What a span records**\n- An exception's own message passes the free-text sanitizer and the 256-character trace cap wherever a span records it: the `exception.message` attribute, the first line of `exception.stacktrace` and the status description.\n- A command that a `DomainException` rejects (validation and authorization included) keeps the unset status, records no exception event and no message, and carries `streamrune.command.rejection.type`. A saga forward command that the forward fence refuses also keeps the unset status, with `streamrune.command.outcome` `FENCED`, which is the outcome its append span already records. Every other failure records the exception and the `ERROR` status. An operator who alerts on failed spans is not paged for a command's expected answer, as with a `4xx` on an HTTP server span.\n- A saga's refused compensation stays `ERROR` on `saga/{SagaType}/compensate`, because it is a failure of the saga. The span now records the rejection by type alone (a message-less `CompensationRejectedException` around it, plus `streamrune.command.rejection.type`), so neither a command span nor a compensation span exports a rejection message (a listener or projection that lets a `DomainException` escape still records it, as any escaping failure).\n- A subscription's delivery span clears the OpenTelemetry baggage while the listener runs. Before, it used the first event's metadata baggage, including the caller's `role`, for the whole batch, and that batch can hold events from many callers.\n- `SpanLink.toJson()` / `fromJson(Object)` are public, so a mapper with `CAN_OVERRIDE_ACCESS_MODIFIERS` disabled can read and write event metadata. They are Jackson's entry point, not an application's, so they are `@Internal` and kept out of the recorded API.\n\n**Which spans a deployment gets**\n- `eventstore/read` starts only as a child of a current span, through the new seam method `StreamRuneTracing.startChild` (the default starts the span as before; `OpenTelemetryTracing` needs a valid current span). A read made by a request or a listener still nests under its span. A subscription's or projection runner's poll is now one trace, where before it also produced an unattributable root `eventstore/read` trace.\n- An `executeAsync` command continues the caller's trace on every bus, including the ones an integration builds. The new seam method `StreamRuneTracing.propagating(Runnable)` is the identity by default and `Context.current().wrap(task)` in `OpenTelemetryTracing`. The bus captures it on the submitting thread and applies it around any `asyncTaskWrapper`, so a span the wrapper opens nests under the caller's span. A wrapper that makes another context current (a root one) decides the command's trace.\n- An OpenTelemetry SDK that its own settings disable counts as no OpenTelemetry. Those settings are `otel.sdk.disabled=true`, Spring Boot 4's `management.opentelemetry.enabled=false` (Spring Boot maps `OTEL_SDK_DISABLED` onto it), and `quarkus.otel.enabled` / `quarkus.otel.sdk.disabled` / `quarkus.otel.traces.enabled` on Quarkus. Each value is read the way its owner reads it: Spring Boot treats any value but `true` as off, and SmallRye Config's boolean spellings apply to the Quarkus keys. The integration's tracing bean is then `StreamRuneTracing.NOOP`, logged once at `INFO`, so no span starts and no event or outbox row gets a span context. The switch list is the internal `OpenTelemetrySwitches` in `streamrune-integration-api`. Settings that only remove the exporter are not switches, because span processors still receive the spans. That includes `management.tracing.export.enabled` and Spring Boot 3's `management.tracing.enabled`, which Spring Boot 4 no longer reads.\n\n**Texts**\n- The production guide's Tracing section now says what a span carries and what it does not. Ids are exported as they are, so an id that names a person appears in every trace of its aggregate. A failure exports its own message. A delivery carries no caller's baggage. A new subsection covers telling replicas apart (`service.instance.id`).\n- `TraceAttributes` now states that same rule instead of an absolute one. The span context's source is now stated exactly in the CHANGELOG, the release notes, `EventMetadata` and the bus: the command span, never a StreamRune header, the request context or baggage; its trace id is the request's, which a `traceparent` header chooses. The release notes' wiring line and the `SpanId`/`TraceId` javadoc now describe what the code does.\n\n## Tests\n\nEach change has a test that fails without it. Each test was checked by removing the change and watching the test fail:\n- runtime: `TracingErrorRecordingTest` (message sanitized and bounded), `TracingEventListenerTest` (a batch from several callers runs with no baggage), `AsyncCommandTracingTest` (async command a child of the caller's span: built by the builder, registered by the application, a span the wrapper opens in between, a root-context wrapper), `TracingCommandInterceptorTest` (rejections, fenced command), `VirtualThreadCommandBusForwardFenceTest` (fenced command through the real bus), `SagaTracingTest` (rejected compensation by type), `EventStoreTracingTest` and `OpenTelemetryTracingTest` (`startChild`, one trace per poll);\n- core: `EventMetadataTest` (an access-checking mapper), `StreamRuneTracingTest` (seam defaults);\n- postgres: `PostgresEventStoreTracingTest` (read span only under a current span);\n- integrations: two new wiring-contract tests run on Spring, Quarkus and Micronaut, `anAsyncCommandContinuesTheCallersTrace` and `anOpenTelemetrySwitchedOffBySdkSettingsStartsNoSpan`. The TCK's reference application gained the two rules, so the contract proves both tests fail on an application that breaks them. Each integration also has its own switch tests. On Spring, these run Spring Boot's own `OpenTelemetrySdkAutoConfiguration`: switched off it gives NOOP, while the default and the old key keep tracing. `OpenTelemetrySwitchesTest` covers the switch list and every spelling.\n\n`./gradlew build` passes locally (every suite, Testcontainers, coverage gates, Javadoc, `verifyApiSurface`, doc-lint).\n\n\n\n\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-13T19:44:57Z",
          "url": "https://github.com/StreamRune/streamrune/commit/f3d720219452e2fcae828c220eec5696c8d07b80"
        },
        "date": 1794643292339,
        "tool": "jmh",
        "benches": [
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"0\"} )",
            "value": 115.33374203672797,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 161.34142956793977,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 172.6338303193566,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapPublishedEvent",
            "value": 0.2152878557578231,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"10\"} )",
            "value": 2.241016073042029,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"100\"} )",
            "value": 8.193762312488731,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.commandBusThroughput",
            "value": 15.832278449731621,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"1\"} )",
            "value": 14.746004253768714,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"10\"} )",
            "value": 148.1836204206638,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"100\"} )",
            "value": 1498.1166965902444,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"1\"} )",
            "value": 0.10347910426012838,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"10\"} )",
            "value": 0.18223553176687993,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"100\"} )",
            "value": 1.5085575403200537,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"1\"} )",
            "value": 0.136823506103447,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"10\"} )",
            "value": 0.1387478927107822,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"100\"} )",
            "value": 0.2143963616632175,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"NOOP\"} )",
            "value": 16.293282360031753,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_OFF\"} )",
            "value": 18.131547156147995,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_ON\"} )",
            "value": 18.68546133238958,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"1\"} )",
            "value": 604.3415266391354,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"10\"} )",
            "value": 789.7659222808787,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"1\"} )",
            "value": 591.1588132909578,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"10\"} )",
            "value": 793.7990112296251,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"10\"} )",
            "value": 249.83373712914295,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"100\"} )",
            "value": 548.3315290417238,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 603.2795337940973,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 608.1367609666228,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 6.187634883255663,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 27.58949684712734,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 9.89189873390731,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 48.68386162518526,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Martin Bednář",
            "username": "xxBedy",
            "email": "martin.bednar@streamrune.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "f76eccf811fdb9574c1319577a9fa0786339e246",
          "message": "fix(test): InMemoryEventSubscription takes an append from another thread during a delivery (#117)\n\n## Why\n\nCode that runs several listener steps at once appends events from worker threads while the test kit's `InMemoryEventSubscription` is still delivering a page on another thread. Until now such an append waited for the delivery in progress — and the delivery waits for the workers, so a test of parallel processing deadlocked.\n\n## Change\n\n- `InMemoryEventSubscription` serialises deliveries with a `ReentrantLock` and a \"delivery requested\" flag instead of a monitor:\n  - an append notification from another thread no longer waits — it marks a delivery as requested and returns;\n  - the thread that holds the lock keeps draining until an empty page;\n  - a re-check after unlocking catches an append that landed after the last read, so no wake-up is lost.\n- `poll()` and `start()` still wait for a delivery in progress and then deliver.\n- A failed delivery returns without retrying; its events stay pending for the next notification or poll.\n- The lock and the delivering-thread state are released on every path, including an `Error` from the listener.\n- The class Javadoc, `docs/guide/testing.md` and the 1.0.0 reference state the delivery rule exactly, including:\n  - when events appended during a delivery are delivered;\n  - that work handed to another thread must neither call `poll()` nor need a lock the delivering thread holds;\n  - which thread the listener runs on.\n\n## Tests\n\nNew cases in `InMemoryEventSubscriptionTest`:\n- an append from another thread during a delivery returns at once and is still delivered;\n- a failed delivery is not retried at once;\n- `poll()` waits for a delivery in progress;\n- an append that lands after a delivery's last read is still delivered (fails without the re-check);\n- an `Error` from the listener leaves no lock held (a poll from another thread completes).\n\n`:streamrune-test:check` (incl. doc lint and coverage) is green.\n\n\n\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-14T15:00:11Z",
          "url": "https://github.com/StreamRune/streamrune/commit/f76eccf811fdb9574c1319577a9fa0786339e246"
        },
        "date": 1794730984739,
        "tool": "jmh",
        "benches": [
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"0\"} )",
            "value": 162.70916396148698,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 229.07196558553514,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 236.85731569426721,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapPublishedEvent",
            "value": 0.2660047955181625,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"10\"} )",
            "value": 18.46199260052486,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"100\"} )",
            "value": 164.2355964403313,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.commandBusThroughput",
            "value": 17.620195465874012,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"1\"} )",
            "value": 16.041029253923377,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"10\"} )",
            "value": 57.40442396831905,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"100\"} )",
            "value": 401.3590151101164,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"1\"} )",
            "value": 1.4363949237749227,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"10\"} )",
            "value": 13.183604082390497,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"100\"} )",
            "value": 127.82006721898472,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"1\"} )",
            "value": 7.282776916503359,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"10\"} )",
            "value": 7.305151462872416,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"100\"} )",
            "value": 7.309364961393213,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"NOOP\"} )",
            "value": 17.70311018990575,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_OFF\"} )",
            "value": 20.743371552878983,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_ON\"} )",
            "value": 21.71559139931488,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"1\"} )",
            "value": 1040.832481602463,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"10\"} )",
            "value": 1320.819807130897,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"1\"} )",
            "value": 1046.3798251499002,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"10\"} )",
            "value": 1317.537083199854,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"10\"} )",
            "value": 396.4521307189967,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"100\"} )",
            "value": 889.9126289569728,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 941.4139597729452,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 962.6834807301027,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 8.386937405874729,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 37.90313734556802,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 13.775316379160452,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 66.11093099836407,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Martin Bednář",
            "username": "xxBedy",
            "email": "martin.bednar@streamrune.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "264a65c96bf9dd95b62820592b4a67a21ce7d101",
          "message": "fix(saga): a hold keeps the poison's dead-letter cause; a crash or a stale row cannot misplace a fault (#128)\n\n## What this fixes\n\nThree defects in how a saga records events in the saga dead-letter store.\n\n**A redelivery replaced the poison's cause.** When a correlated event's `evolve` (or another orchestrator method) throws, the runner records the event with the exception's class name and message and marks the saga `FAULTED`. The subscription delivers a page again whenever it retries it (a retry-later failure later in the page, a crash before the checkpoint, a handover). The poison event then met the `FAULTED` row it had faulted and was held, and the hold re-published over the poison's own entry: the store's upsert replaced the error type and message with `SagaSkippedWhileFaultedException` and a message saying the event was delivered while the saga was faulted. A held event delivered again refreshed its entry the same way.\n\n**A crash inside the poison handler did not converge.** The handler wrote the row's shield on its own, then the entry with the shield, then the fault write. A process that stopped after the first shield write or after the entry left the row shielded but `RUNNING`; the redelivery held the poison event behind the shield, so the saga stayed `RUNNING` until someone drained it, where a run without the crash ends `FAULTED`.\n\n**A hold decided on a stale row recorded an applied event.** A hold is decided on the row the delivery read. A drain running in another process could feed and discard the event, and clear the shield, between that read and the hold's write; the hold then recorded an event the row had applied, and the next drain evolved it a second time.\n\n## The change\n\n- `SagaDeadLetterStore.publishShieldedIfAbsent(entry)` returns a `HoldResult`. In one write against the owner row as the store sees it:\n  - when the row's `last_applied_offset` is at or above the event's offset, nothing is written and the result is `AlreadyApplied`;\n  - when an entry of the same saga type is stored at `(sagaId, eventOffset)`, it is kept exactly as stored, and the result is `Kept` with that entry;\n  - otherwise the entry and the shield are written and the result is `Written`.\n\n  PostgreSQL does it in one transaction: the upsert's conflict arm (`DO UPDATE … WHERE saga_type <> EXCLUDED.saga_type`), then the shield `UPDATE … RETURNING last_applied_offset`, rolled back when the event is applied. The in-memory store does it under its entries monitor. `SagaDeadLetterStoreContract` pins the rules for every store.\n- `SagaStore.loadRowFacts(sagaId, sagaType)` reads a row's status, shield and `last_applied_offset` without its state. The test kit's `InMemorySagaDeadLetterStore` reads only these facts, so it works over any saga store, `PostgresSagaStore` included: its hold, shield clear, retention and backlog count never bind the state to a class.\n- `SagaRunner`'s holds use it. They write no shield on their own; the entry and the shield are one write. A redelivery of an event already recorded, or of one the saga has applied, changes nothing, counts in no metric and logs at `DEBUG`. The poison path keeps `publishShielded` and its refresh, so a replay that still fails records the newest failure.\n- The poison handler writes no shield before its entry, so a crash before the entry write leaves nothing and the redelivery runs the event again.\n- A redelivery over a shielded live row whose kept entry was written by the poison handler (its error type is not one of the two hold types, which are one constant set) makes the fault write the crashed run did not make. It does so with one compare-and-swap at the version it read; if the CAS is lost, the event is routed again on the row that won. That way a drain in another process that applied the event first is never followed by a fault.\n\nCrash points of a correlated poison, each ending where the uninterrupted run ends (row `FAULTED`, entry with the poison's own class name and message):\n\n| The process stops | What is left | What the redelivery does |\n|---|---|---|\n| before the entry write | nothing | runs the event again, meets the poison, records it and faults the row |\n| after the entry write, before the fault write | entry, row shielded and `RUNNING` | holds the event, keeps the entry, makes the fault write |\n| after the fault write | entry, row `FAULTED` | keeps the entry, changes nothing |\n| after the next event's hold | entry, row `FAULTED`, the next event's entry | keeps both, changes nothing |\n\n## Tests\n\n- `SagaCorrelatedPoisonCrashPointTest` runs each crash point and compares the full end state with a run that does not crash. The page is delivered again until it completes, then twice more. It also checks that no shield is written on its own.\n- `SagaRunnerHoldTest` (both routes):\n  - a redelivered poison keeps its cause;\n  - a start-event poison is unchanged;\n  - a held event redelivered counts nothing;\n  - a drain's clear before the hold's write cannot strand the entry, with or without a crash after it;\n  - a kept entry of another saga type is not taken for this saga's poison;\n  - a redelivery after two lost fault writes faults the saga;\n  - the hold error types are exactly the two documented class names, and any other hold cause is refused.\n- `SagaDeadLetterReplayerTest`, two processes (two runners over one set of stores):\n  - an interrupted fault completed beside another process's drain never faults an applied event;\n  - a hold decided on a stale row beside another process's drain records nothing, and each event evolves once.\n- `SagaStoreContract` (in-memory and PostgreSQL) covers `loadRowFacts`. `SagaDeadLetterStoreContract` also runs against the in-memory dead-letter store over a `PostgresSagaStore`.\n- A runner test: a fault completion that loses its compare-and-swap to a writer that leaves the row live is routed again and faults the saga.\n- `SagaDeadLetterStoreContract` (in-memory and PostgreSQL) covers writing, keeping, refreshing by the poison path, replacing another type's entry, an absent owner row, and an applied event.\n- PostgreSQL-specific tests:\n  - the hold's entry and shield are one transaction;\n  - the hold fails at the saga-row write bound behind a held row;\n  - the hold's shield write is among the bounded statements;\n  - two-connection interleavings: a hold queued behind an uncommitted poison keeps the poison, and a hold queued behind an uncommitted apply records nothing.\n\nRemoving each change turns its tests red: the hold refreshing, the stand-alone shield, the fault completion off or reloading, the applied check off, the entry without its shield, the saga-type filter off, and the hold and shield split into two transactions on PostgreSQL.\n\n## API\n\n`SagaDeadLetterStore` gains the abstract method `publishShieldedIfAbsent` and the sealed `HoldResult`; `SagaStore` gains the abstract method `loadRowFacts` and the record `RowFacts`. They are implemented by `PostgresSagaDeadLetterStore`, `InMemorySagaDeadLetterStore` and the test kit's `ForwardingSagaDeadLetterStore`, and the `.api` baselines are updated. The saga guide, the metric javadoc and table, and the release notes describe the behaviour.\n\n\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-15T20:32:52Z",
          "url": "https://github.com/StreamRune/streamrune/commit/264a65c96bf9dd95b62820592b4a67a21ce7d101"
        },
        "date": 1794817802380,
        "tool": "jmh",
        "benches": [
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"0\"} )",
            "value": 128.761238261364,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 192.60616142763573,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 201.29921154423263,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapPublishedEvent",
            "value": 0.22239835498705704,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"10\"} )",
            "value": 21.514863744525574,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"100\"} )",
            "value": 206.286939242788,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.commandBusThroughput",
            "value": 17.8491200376947,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"1\"} )",
            "value": 16.49193315868712,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"10\"} )",
            "value": 58.069881472452195,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"100\"} )",
            "value": 376.68008427821394,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"1\"} )",
            "value": 1.2255604688940807,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"10\"} )",
            "value": 10.423335387098975,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"100\"} )",
            "value": 102.88360672071906,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"1\"} )",
            "value": 6.001582091396301,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"10\"} )",
            "value": 6.37999809369295,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"100\"} )",
            "value": 6.102215135394614,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"NOOP\"} )",
            "value": 17.75197139926926,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_OFF\"} )",
            "value": 20.364860039561187,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_ON\"} )",
            "value": 21.00535299501546,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"1\"} )",
            "value": 1027.460066696763,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"10\"} )",
            "value": 1276.1728483642105,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"1\"} )",
            "value": 1033.8812826905726,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"10\"} )",
            "value": 1278.088342213206,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"10\"} )",
            "value": 411.091308405236,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"100\"} )",
            "value": 779.4870381204212,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 840.1474382705621,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 839.981895976556,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 7.20640997956149,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 31.884079228260724,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 11.057433170635807,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 54.28300693339405,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Martin Bednář",
            "username": "xxBedy",
            "email": "martin.bednar@streamrune.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "b9fbf11d9b06918d977fb82de56705dcaa2c01b8",
          "message": "feat: read-model stores — checkpoint with the read model, per-registration routing, several stores per application (#130)\n\n* feat(core): ReadModelStore, CheckpointTarget, split supportsFencing into transactional/fencesCheckpoint\n\nAtomicBatchProcessor.supportsFencing() is removed. transactional() (shared\ntransaction, non-null handed repository) gates TRANSACTIONAL_LOCAL and\nEXTERNAL_EFFECT in ProjectionDeliveryPolicy; fencesCheckpoint() (durable\nstamp, epoch rejected before the updater, epoch-conditional checkpoint)\ngates real leadership in ProjectionFencingPolicy, whose message now points\nat routing to a fencing store instead of defining a bean.\n\nNew core types ReadModelStore (name, repository, checkpoints, processor,\ncheckpointTarget(), of(...)) and CheckpointTarget, plus\n@ProjectionConfig.readModelStore. JdbcProjectionRepository and\nInMemoryProjectionRepository declare both capabilities;\nAtomicBatchProcessorContract asserts both.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* feat(postgres): subscription_checkpoint rename and read-model migration series\n\nCo-Authored-By: Claude Sonnet 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* refactor(postgres): extract the checkpoint-row fence into PostgresCheckpointFence\n\nThe epoch fence, the first-offset overlap guard and the monotonic offset\nguard move out of JdbcProjectionRepository into the package-private\nPostgresCheckpointFence. The fence is parameterised by the CheckpointTable\nenum (subscription_checkpoint | readmodel_checkpoint), the only source of\nthe identifier it splices into SQL. The statements are byte-identical to\ntoday's, with only the table substituted.\n\nJdbcProjectionRepository gets a package-private CheckpointTable constructor\nparameter. Its public constructors keep SUBSCRIPTION, so behaviour is\nunchanged (ruling R2: the default flips in Task 2.8). The fence also\ncarries lastOffset/saveUnlocked for PostgresOffsetStore (Task 2.4).\nSagaStateWriteRatchetTest lists the fence's composed-target writes.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* refactor(postgres): lift the checkpoint transaction shell out of JdbcProjectionRepository\n\nCheckpointTransaction (BATCH, REPLAY) now owns the one shell a checkpoint\ntransaction runs in: autocommit off, the body, commit, a single\nrollback-or-abort in finally, autocommit restore, and the same\nEventStoreException messages and wrap points. JdbcProjectionRepository\ncalls it unchanged in behaviour; the subscription-checkpoint processor\nwill share it.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* test(postgres): pin the fence's row seeding, regression message and guard order\n\nWhere a case claims no row or a seeded row it now asserts the row itself\n(a (0,0) row reads like no row by value); the epoch-regression case\nasserts the stored-epoch phrase instead of a bare \"6\"; and a batch that\nis both stale and overlapping is pinned to EPOCH_FENCE over both tables.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* feat(postgres): fencing at-least-once processor over subscription_checkpoint\n\nPostgresSubscriptionCheckpointProcessor fences its checkpoint without\nbeing transactional: in the shared CheckpointTransaction shell it locks\nthe subscription_checkpoint row, rejects a stale epoch or an overlapping\nbatch before the updater runs, hands the updater null, then advances the\ncheckpoint under the monotonic guard and commits. A replay takes the same\nlock and moves neither offset nor epoch. A save or commit failure after\nthe updater returned is a ProjectionCheckpointSaveException (applied,\ncheckpoint not moved). PostgresOffsetStore now delegates to the same fence.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* feat(postgres): PostgresReadModelStore with its own checkpoint series\n\nPostgresReadModelStore is the Postgres ReadModelStore and the factory of\nthe read-model schema: server-version check, the read-model series on\nflyway_schema_history_readmodel, validation (each schema step\nswitchable). Its JdbcProjectionRepository (repository and processor)\ncommits to readmodel_checkpoint, read by PostgresReadModelCheckpoints.\n\nThe one-series Flyway runner (baseline 0, migrateConverging) moves from\nPostgresEventStoreFactory into package-private SeriesMigration, used by\nboth factories; the event-store factory's behaviour is unchanged and it\nnever applies the read-model series.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* test(postgres): sharpen subscription checkpoint processor tests\n\n- the batch-waits-for-replay test commits the checkpoint row first, so\n  the batch waits on FOR UPDATE rather than the seed INSERT (M13)\n- an updater's EventStoreException propagates unwrapped (M14)\n- a close failure after the commit is a ProjectionCheckpointSaveException\n  and the offset did advance (M15)\n- executeAtomically's @throws names the close-after-commit leg (M17)\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* feat(integration): per-registration store routing\n\nProjectionStoreRouting routes one registration to a CheckpointTarget by\nspec §5.6 rules 1-4 in order (explicit readModelStore, writeTarget()\nidentity match, the single transactional store, the subscription\ncheckpoint), then checks transactional() for transactional modes and\nfencesCheckpoint() under real leadership. validateStores refuses\nduplicate names and duplicate write-target identities. Every refusal\nnames the projection, its mode, the stores with their capabilities and\nthe fix.\n\nINLINE_INFO and requireInlineMode now live here; ProjectionProcessorResolution\ndelegates to them until the integrations move over (Task 2.8).\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* feat(runtime): per-registration checkpoint targets\n\nEach MultiProjectionRunner / ScheduledProjectionRunner registration reads\nits checkpoint from and commits through one pair: its own CheckpointTarget,\nor the runner-wide offsetStore + atomicProcessor (default pair). Delivery\nand fencing policies run per registration against that registration's\nprocessor and name it (and its target) on refusal. Both runners gain a\nregister(..., CheckpointTarget) overload and reset(ProjectionName), which\nrewinds the checkpoint in the registration's own store.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(runtime): atomic reset claim, processor-half routing tests, half-pair message\n\nreset() and start()'s claim of the started flag are now mutually exclusive\nthrough a dedicated lock held for the whole rewind (stop() clears the flag\nunconditionally, so the flag itself cannot be reset's claim). Routing tests\nnow use a distinct runner-wide processor and a (store, nonAtomic) target so\na commit through the wrong half fails; Multi gains a per-target epoch-stamp\ntest. Both half-pair messages offer the route-every-registration way out.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* feat(spring): wire default postgres read-model store and subscription checkpoint\n\nReplace the JdbcProjectionRepository bean with a lazy PostgresReadModelStore\nbean \"postgres\" (migrate per streamrune.read-model.schema.auto-initialize,\ndefaulting to the event-store switch; validate always) and a\nProjectionRepository bean that is its repository. Add the\nstreamRuneSubscriptionCheckpoint CheckpointTarget (PostgresOffsetStore +\nPostgresSubscriptionCheckpointProcessor with a DataSource, otherwise the\nOffsetStore bean + nonAtomicAtLeastOnce). ProjectionAutoConfig routes each\ncontinuous and scheduled registration through ProjectionStoreRouting and\nsets no runner-wide offset store or processor.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(spring): build the subscription checkpoint processor from its offset store\n\nPostgresOffsetStore#subscriptionCheckpoint() pairs the offset store with a\nPostgresSubscriptionCheckpointProcessor on its own DataSource, so the\nstreamRuneSubscriptionCheckpoint bean no longer looks up a DataSource and a\nPostgresOffsetStore on a second database is committed and read in the same\ndatabase.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* feat(quarkus): wire default postgres read-model store and subscription checkpoint\n\nReplace the JdbcProjectionRepository producer with a @DefaultBean\nReadModelStore named \"postgres\" (PostgresReadModelStore.create with the\ncrypto-aware mapper; migrate per streamrune.read-model.schema.auto-initialize,\ndefaulting to the event-store switch; validate always) and a ProjectionRepository\nproducer that is its repository. Add the named streamRuneSubscriptionCheckpoint\nCheckpointTarget built from the OffsetStore bean (PostgresOffsetStore ->\nsubscriptionCheckpoint(), otherwise nonAtomicAtLeastOnce). ProjectionProducer\nroutes each continuous and scheduled registration through ProjectionStoreRouting\nand sets no runner-wide offset store or processor. Register CheckpointTarget for\nnative reflection.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* refactor(integration): share default-repository selection and subscription checkpoint pairing\n\nOffsetStore gets a default subscriptionCheckpoint() (this store + the nonatomic\nprocessor, named subscription_checkpoint); PostgresOffsetStore overrides it with\nits fencing processor. ProjectionStoreRouting.defaultRepository holds the by-name\nselection of the default store's repository and its error message. Spring and\nQuarkus call both instead of carrying their own copies.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* feat(micronaut): wire default postgres read-model store and subscription checkpoint\n\nThe module defines the default read-model store (PostgresReadModelStore\nnamed postgres, on the DataSource, crypto-aware mapper, migrated under\nstreamrune.read-model.schema.auto-initialize which follows the event-store\nkey when unset), the injectable ProjectionRepository as that store's\nrepository, and the event store's subscription checkpoint\n(offsetStore.subscriptionCheckpoint()). ProjectionFactory routes every\nregistration on its own through ProjectionStoreRouting and registers it\nwith its CheckpointTarget; the runners get no runner-wide offset store or\nprocessor. Stores are collected with BeanContext.getBeansOfType so a\nruntime-singleton store counts. CheckpointTarget is registered for\nreflection.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* feat(postgres): JdbcProjectionRepository checkpoints in readmodel_checkpoint\n\nThe public constructors now fence and advance readmodel_checkpoint (read\nthrough PostgresReadModelCheckpoints on the same DataSource); the\npackage-private CheckpointTable constructor is gone. Postgres suites are\nre-pointed: transactional pairs read readmodel_checkpoint, unrouted\nat-least-once runs on PostgresOffsetStore#subscriptionCheckpoint(). Stale\nfence method names in JdbcProjectionRepositoryAtomicityTest renamed (M11);\nits save-failure test now really fails the save after the write; new test\npins the takeover stamp waiting for an open batch.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* refactor(integration): delete ProjectionProcessorResolution\n\nNo integration uses it since per-registration routing; every case its test\ncovered is in ProjectionStoreRoutingTest (rules 3/4, leadership capability,\nduplicate stores, arguments, INLINE).\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* docs(guide): read-model schema property and checkpoint tables\n\nDocuments streamrune.read-model.schema.auto-initialize in the configuration\nguide and names readmodel_checkpoint as the JDBC processor's lock row in the\nreplay and fencing sections.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* test(e2e): re-point the framework-free suite to the routed checkpoint pairs\n\nTransactional ITs read readmodel_checkpoint through PostgresReadModelCheckpoints\n(E2ETestBase applies the read-model series); HaDualInstanceAtLeastOnceIT runs\non PostgresOffsetStore#subscriptionCheckpoint(). New\nReadModelStoreOnAnotherDatabaseLeadershipIT: leases in the event-store\ndatabase, the epoch stamped into and fencing in a read-model store's own row\non another database.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(test): forward subscriptionCheckpoint and list the read-model series\n\nForwardingOffsetStore now overrides OffsetStore#subscriptionCheckpoint()\n(forwarded, under the schedule), as it does every other method; the\nShippedMigrationScripts fixtures include db/readmodel-migration. Both were\nleft red by earlier PR-2 commits and surfaced in the full build.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* docs(guide): state no default for the read-model schema key\n\nThe key binds no value of its own (it follows the event-store key when\nunset); the doc lints and wiring contracts compare the default column with\nthe bound default.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(runtime): halt message names the matching checkpoint pairs\n\nProjectionCheckpointDivergedException recommended a PostgresOffsetStore for a\nJdbcProjectionRepository, the pairing that now causes the halt. It names one\ncheckpoint table and the two matching pairs (PostgresReadModelStore#\ncheckpointTarget(), PostgresOffsetStore#subscriptionCheckpoint()); a test pins\nthe remedy text.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(test): keep the fault schedule on ForwardingOffsetStore's subscription checkpoint\n\nsubscriptionCheckpoint() returned the delegate's pair, whose checkpoints are the\nraw delegate, so an application OffsetStore bean built as a ForwardingOffsetStore\ninjected nothing into the integrations' subscription checkpoint. It now rebuilds\nthe pair around the decorator (the delegate's name and processor). The decorator\nharness gains a documented rebuilt-answer exception for that one method; a test\nproves a saveOffset fault fires when committing through the pair.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* feat(postgres)!: PostgresEventStoreFactory#createReadModelStore replaces createProjectionRepository\n\ncreateProjectionRepository() returned a JDBC repository whose checkpoints need\nthe read-model series, which the factory never applied (ruling R11). The\nfactory now builds the default store: PostgresReadModelStore \"postgres\" on its\nDataSource, with its crypto-aware mapper, migrating under its\nautoInitializeSchema switch and always validating. Pre-1.0, no deprecation.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* docs: pair JdbcProjectionRepository with its read-model checkpoints everywhere\n\nThe flip made every documented JdbcProjectionRepository + PostgresOffsetStore\npairing read the wrong table. Recipes and samples (concepts hand-built and\nintegration recipes, runtime README, QUICKSTART) now use PostgresReadModelStore\nand its checkpointTarget()/checkpoints()+processor(); QUICKSTART says how the\nread-model series is applied; the divergence section, the checkpoint-row\nrunbook, the backup pairs, the Flyway series table and the fencing/wiring\nparagraphs of the production guide name the right table and the routed pairs;\nrunner javadoc says which offset store a JdbcProjectionRepository needs.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* feat: several read-model stores per application (#131)\n\n* feat(integration): select read-model stores by name and route registrations once\n\nProjectionStoreRouting.selectStores keeps the default 'postgres' store\nunless an application store takes its name, without creating a replaced\ndefault, and validates the stores once. ReadModelStores holds that\nselection per application; ProjectionRoutes routes every runner\nregistration once and tells the index declaration which store each\nprojection is routed to.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* feat(spring): discover every ReadModelStore; default store replaced only by name\n\nThe default postgres store is always defined (lazily) as\nstreamRuneDefaultReadModelStore; the streamRuneReadModelStores bean\nleaves it out by bean name and creates it only when no application\nstore is named postgres. The runners and the index declaration share\none streamRuneProjectionRoutes bean: each ProjectionIndex is declared\non the store its projection is routed to.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* feat(quarkus): discover every ReadModelStore; default store replaced only by name\n\nThe default postgres store is produced as\n@Named(\"streamRuneDefaultReadModelStore\"); the ReadModelStores bean\nreads the application's stores through Instance handles, leaving the\ndefault out by bean name and looking it up only when no application\nstore is named postgres. The runners and ProjectionIndexDeclarer share\none ProjectionRoutes bean. Without a usable database the default store\nsays that such an application produces its own store named postgres.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* feat(micronaut): discover every ReadModelStore; default store replaced only by name\n\nThe default postgres store is defined as\n@Named(\"streamRuneDefaultReadModelStore\") with no missingBeans back-off;\nthe ReadModelStores bean collects the application's stores with\ngetBeansOfType under a qualifier that leaves the default out by bean\nname, and resolves the default only when no application store is named\npostgres. The runners and ProjectionIndexDeclarer share one\nProjectionRoutes bean. README: a store registered before the context\nstarts counts too.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* chore(integration): keep the store-routing plumbing out of the public API\n\nBean methods and constructors whose signatures name the @Internal\nReadModelStores / ProjectionRoutes are marked @Internal (@hidden), and\nthe three integrations' API baselines are rewritten.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(integration): validate the read-model stores once per collection\n\nRouting a registration from ProjectionRoutes no longer re-validates the\nstore set, and selectStores compares each pair of stores once (the\ndefault store against the application's, not the whole set again). The\npublic route keeps its own validation.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(spring): the default read-model store is a fallback bean\n\nAn unqualified ReadModelStore injection point resolves to the\napplication's store again when the default store is defined beside it,\nas on Quarkus (@DefaultBean) and Micronaut (@Secondary).\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(quarkus): give only an unreadable server version the no-database hint\n\nA readable but unsupported server version is a real, old server: its\nUnsupportedServerVersionException is rethrown as is. Adds the parity test\nthat an unqualified ReadModelStore injection resolves to the\napplication's store.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(micronaut): never create a replaced default store, even with eager singletons\n\nMicronaut has no lazy singleton: eagerInitSingletons(true) created the\ndefault store and migrated onto the application's DataSource although a\nstore named postgres replaced it. The default bean is now a\nDeferredReadModelStore that creates the PostgresReadModelStore on first\nuse of a part. Adds the parity test that an unqualified ReadModelStore\ninjection resolves to the application's store.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* docs(integration): index placement routes declarations of runners you own\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* feat(runtime): health lag reads each registration's own checkpoints\n\nA projection routed to a read-model store keeps its checkpoint in that\nstore (readmodel_checkpoint), but the health contributor read every\nentry's checkpoint from its one OffsetStore (subscription_checkpoint),\nso a caught-up TRANSACTIONAL_LOCAL projection showed lag = head and\nwent DEGRADED.\n\nThe runners now register each projection with the offset store of the\npair they read and commit through, and the target's name:\nSubscriptionHealthContributor.register(name, lifecycle, checkpoints,\nstore). Lag and the lag gauge read that store; the source survives\nreplaceLifecycle and unregister (the gauge outlives the entry).\nSubscriptionHealth gains a nullable store component naming it.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* feat(runtime): dead-letter replay on each projection's own target\n\nProjectionDeadLetterReplayer(eventStore, deadLetterStore, targets)\ntakes each projection's CheckpointTarget - the pair its runner\nregistration reads and commits through - and replays a projection on\nits own target's processor, so one replayer serves projections of\nseveral read-model stores and never replays one on another store's\nprocessor. Refusals name the target. A projection with no target is\nrefused before any entry is read. The single-processor constructor\nstays for a runner with one default pair.\n\nNo integration constructs a replayer; the docs show the per-projection\nform with ReadModelStore#checkpointTarget() and\nOffsetStore#subscriptionCheckpoint().\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* feat(integration): health details name each projection's store\n\nSpring, Quarkus and Micronaut render SubscriptionHealth#store as the\n`store` detail of a projection's entry (subscription.<name>.store on\nQuarkus). A real-Postgres wiring test per framework proves a caught-up\nTRANSACTIONAL_LOCAL projection (checkpoint in readmodel_checkpoint, no\nrow in subscription_checkpoint) reports lag 0 and UP under a lag\nthreshold of 1, naming store `postgres`; without the runtime fix each\nfails with lag 1. The production guide's health section says where lag\nis measured and documents the detail; it also shows the per-projection\nreplay targets.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* feat(runtime): register a projection on an explicit read-model store\n\nProjectionRunner gains run(name, projection, mode, CheckpointTarget); its\ndefault refuses with UnsupportedOperationException instead of running the\nprojection on the runner's own pair. ContinuousProjectionRunner and\nPollingProjectionRunner route it: the run reads and commits through the\ntarget, checks name, mode and fencing against the target's processor, and\nreset() rewinds where the projection last ran. ContinuousProjectionRunner's\noffsetStore + atomicProcessor become an optional both-or-neither pair.\n\nStreamRune.Builder.registerProjection takes a ReadModelStore (the explicit\ndeclaration; a disagreeing writeTarget() is refused at the call) or a\nCheckpointTarget (the subscription checkpoint form); startProjections()\nhands it to the runner. Javadoc, QUICKSTART, getting-started, concepts and\nthe API reference show the new forms; api dumps regenerated.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(runtime): reset a routed projection on its target; fresh rejection state per run\n\nProjectionRunner gains reset(name, CheckpointTarget), refusing by default.\nContinuousProjectionRunner and PollingProjectionRunner rewind the target's\ncheckpoints with the read-back guard, independent of what ran on the\ninstance: reset(name) on a fresh runner rewound the runner's own offset\nstore, and a rebuild then resumed from the target's old checkpoint.\nreset(name) is documented as knowing only what ran on this instance.\n\nContinuousProjectionRunner clears its commit-rejection tracker at run\nstart, so a run on a new target never takes its first rejection for a\nrepeat of the previous run's and halts.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* test(tck): two read-model stores on two databases scenario\n\nMultiReadModelStoreScenario: event store and the default postgres store\non database A, a user-defined PostgresReadModelStore 'secondary' on\ndatabase B; p1 (TRANSACTIONAL_LOCAL on the injected repository), p2\n(TRANSACTIONAL_LOCAL declaring 'secondary') and p3 (at-least-once, no\ntarget). Four tests: checkpoints land in each store's own table with\nhealth naming the store at lag 0, dropping B resets only p2, a takeover\nstamps B's row and fences a stale commit there, and an ambiguous\ntransactional projection fails startup naming both stores.\n\nContractBeans.injected marks a constructor-injected contract bean. The\nTCK's own docker-free tests cover the refusal rule against stub\napplications; the database-bound tests run in the three integrations.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* test(spring): run the two-store scenario\n\nSpringMultiReadModelStoreScenarioTest starts each application exactly as\nthe wiring contract does. The contract adapter declares a\nconstructor-injected contract bean with its constructor autowired. Each\ncontract adapter's PostgreSQL container can now be stopped by the\nscenario's test class as well. The scenario declares its event types:\nthe projections read the events back.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* test(quarkus): run the two-store scenario\n\nQuarkusMultiReadModelStoreScenarioTest starts each application exactly\nas the wiring contract does, in a real Arc container: the scenario's\nconstructor-injected projection is a Singleton class bean whose single\nconstructor Arc injects, its suppliers synthetic beans.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* test(micronaut): run the two-store scenario\n\nMicronautMultiReadModelStoreScenarioTest starts each application exactly\nas the wiring contract does. The scenario's constructor-injected\nprojection is declared in the adapter's compile-time ApplicationBeans,\ngated by a property: a runtime singleton is built before the context\nexists. Any other constructor-injected contract bean fails loudly.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* test(tck): name the scenario's projections in words\n\nThe tracker-id ratchet reads a bare P2 as a priority label: the\nconstants are now ON_DEFAULT, ON_SECONDARY and UNROUTED.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* docs(javadoc): non-transactional processors produce ProjectionCheckpointSaveException\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* docs: replace supportsFencing with transactional/fencesCheckpoint; list readmodel-migration in native resources\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* docs: read-model stores guide\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* docs(changelog): read-model stores\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* docs: reword read-model stores guide for the history-narration ratchet\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* docs(javadoc): readModelStore does not rescue an unowned writeTarget\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* docs: fix read-model stores guide (Spring primary DataSource, unowned writeTarget, replay wording)\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* docs: state exactly when an unowned writeTarget is refused; link per-store replay\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(postgres): name the history table when a series migration runs again (M18)\n\nThree series (event store, crypto, read model) converge through\nSeriesMigration.migrateConverging; the INFO line now says which.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix: fencing refusal no longer calls a transactional checkpoint inert; tidy Quarkus comment (M3, M5)\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(runtime)!: hand SubscriptionFactory the run's checkpoints; plain health register keeps a routed source (F2, M70)\n\nA factory-built live subscription read and saved through whatever\nOffsetStore the factory captured, so run(..., target) mixed the pair:\nlive started from a store catch-up never committed to, and the overlap\nguard halted the run as diverged (or a stale row ahead skipped events).\ncreate(...) now takes OffsetStore checkpoints (pair.checkpoints()).\n\nSubscriptionHealthContributor#register(name, subscription) no longer\ndrops a checkpoint source set by the 4-arg register: a subscription\nself-registering on start() kept repointing a routed projection's lag\nat subscription_checkpoint (DEGRADED forever).\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(integration): routing refusals offer a declaration only where it can work (M23)\n\nA projection that exposes writeTarget() moves by what it writes: rule 1\nrefuses a readModelStore declaration naming another store. The rule-3\nforeign-writeTarget, non-transactional-target and non-fencing-target\nrefusals now tell such a projection to return the store's repository\nfrom writeTarget() instead of offering the declaration.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* docs(javadoc): health lag is against the run's shared checkpoint; reset note out of @throws (M71, M34)\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(postgres): read-model checkpoints refuse to be the subscription checkpoint\n\nPostgresReadModelCheckpoints inherited OffsetStore#subscriptionCheckpoint(),\nwhich paired readmodel_checkpoint with the non-fencing at-least-once\nprocessor under the name subscription_checkpoint. It now refuses, naming\nthe store's checkpointTarget() and PostgresOffsetStore instead; the\nOffsetStore javadoc says the method is meaningful only on the event\nstore's offset store.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(micronaut): create the default store when the stores are selected (M68, M69)\n\nMicronaut selected the DeferredReadModelStore without creating it, so an\napplication whose projections never used a part of the store skipped the\nread-model migration and validation that Spring and Quarkus run at\nselection. The readModelStores default supplier now creates it and selects\nthe Postgres store itself, so messages also name PostgresReadModelStore.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* docs: Spring two-DataSource snippet binds spring.datasource.hikari.*; QUICKSTART on createReadModelStore validation (F3/M87, M58)\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* docs: reset, rebuild, mode-switch and restore point at the projection's own checkpoint target (F1)\n\nThe pages told DI users to call offsetStore.reset(name), whose bean is\nPostgresOffsetStore over subscription_checkpoint; a projection routed to\na read-model store checkpoints in that store's readmodel_checkpoint, so\nthe reset rewound nothing and the mode-switch truncate emptied the read\nmodel for good. Reset now goes through the runner that holds the\nregistration, runner.reset(name, store.checkpointTarget()) or\nstore.checkpoints().reset(name), and each page says how to find a\nprojection's target (startup INFO line, health store detail). The\nrestore runbook adds the event_stream <-> every store's\nreadmodel_checkpoint pair, whatever database the store is in. OffsetStore\nreset caveat and ProjectionRunner's refusal updated the same way.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* docs: replay target map must follow the routes; at-least-once BaseProjection over the injected repository is on the postgres store (M73)\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* chore(api): regenerate postgres api dump (PostgresReadModelCheckpoints#subscriptionCheckpoint)\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* docs: state the replay-map and health-register behaviour in the present tense\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n---------\n\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>\n\n---------\n\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-17T13:38:51Z",
          "url": "https://github.com/StreamRune/streamrune/commit/b9fbf11d9b06918d977fb82de56705dcaa2c01b8"
        },
        "date": 1794992645216,
        "tool": "jmh",
        "benches": [
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"0\"} )",
            "value": 143.88716373611447,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 209.03441080969583,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 218.41520074302161,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapPublishedEvent",
            "value": 0.2384155760917141,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"10\"} )",
            "value": 23.76869014569051,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"100\"} )",
            "value": 216.04608669097473,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.commandBusThroughput",
            "value": 13.219648877961768,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"1\"} )",
            "value": 11.856762748402906,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"10\"} )",
            "value": 43.465659320828195,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"100\"} )",
            "value": 375.55905985348375,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"1\"} )",
            "value": 1.3462934235418693,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"10\"} )",
            "value": 12.056606801315093,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"100\"} )",
            "value": 113.46341866296083,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"1\"} )",
            "value": 6.346422319075155,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"10\"} )",
            "value": 6.643001672418263,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"100\"} )",
            "value": 6.809535004711047,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"NOOP\"} )",
            "value": 13.28058819882583,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_OFF\"} )",
            "value": 15.845408959004669,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_ON\"} )",
            "value": 16.277586126716706,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"1\"} )",
            "value": 901.2148762282874,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"10\"} )",
            "value": 1180.7514373624515,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"1\"} )",
            "value": 937.3431575548011,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"10\"} )",
            "value": 1535.0172622600953,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"10\"} )",
            "value": 396.38840019763563,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"100\"} )",
            "value": 788.1591615418303,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 864.6284800287831,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 879.6486502260207,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 12.022695605750002,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 56.878672691973634,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 17.678723123851583,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 86.1592262613693,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Martin Bednář",
            "username": "xxBedy",
            "email": "martin.bednar@streamrune.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "cf1db4f330a4aec8980b1b6c302f5f711b45a86e",
          "message": "feat(saga): the runner executes the sagas of a page in parallel (#134)\n\nA `SagaRunner` now executes the sagas of one delivered page in parallel: steps of different sagas run at once, at most `parallelism` of them (default **4**, range 1–64), while each saga's own events stay in offset order, one step at a time. A saga type is no longer capped at one step at a time.\n\n## How a page runs\n\n- The runner routes the page on the delivering thread, groups the items by saga and hands them to a package-private `KeyedPageExecutor`: the items of one saga run in order on one virtual thread, at most `parallelism` sagas at once, and the page is acknowledged only when every item ended. Checkpoint, lease, stores and schema are unchanged; nothing durable is added.\n- A failed item ends its own saga's group. The page stops starting items on a connection-class failure, on its third failed item, or on an `Error`; the other sagas' steps that already started finish. The page then throws, is not acknowledged, and its redelivery is answered from the saga rows. At `parallelism(1)` the runner behaves as before, apart from routing the whole page before its first step.\n- Connection-class is portable (SQLState class `08`, `SQLTransientConnectionException`, `SQLNonTransientConnectionException`); a store adds its own codes through the new `SagaStore.connectionFailureClassifier()` — PostgreSQL contributes `57P01`, `57P02`, `57P03`, `53300`.\n- A page whose workers end without running their items, or a worker that dies while recording a failure, fails the page; nothing is acknowledged that did not run.\n- Orchestrators are now called from several threads at once; the `SagaDecider` contract says so. `SagaFixture` keeps parallelism 1 unless its customizer sets it.\n\n## Configuration\n\nParallelism comes from a per-subscription setting, the builder (`SagaRunner.Builder.parallelism`), a global setting, or the default 4, in that order; a subscription binds the runner's value when it is built, an unknown subscription name is refused, and a new value applies from the next page. A runner bound to several subscriptions can have one page per subscription in flight. A startup line states the value, where it came from and the connection budget.\n\n## Metrics\n\n`streamrune.saga.steps.in_flight` and `streamrune.saga.page.pending` (gauges, across the runner's pages), `streamrune.saga.page.effective_parallelism` (distribution summary, median published) and `streamrune.saga.page.failed` (counter, tag `stop` = `connection`, `third_failure` or `none`), all tagged by `saga.type` and recorded at parallelism above 1. The page WARN is rate-limited.\n\n## Tests\n\n- The executor, the stop rule, the classifier, the accounting and the parallelism sources each have their own tests.\n- A seeded equivalence test: parallel runs end in exactly the state of serial runs (rows, commands in order, inbox keys, dead letters with their error types).\n- One crash-point test per point where a parallel page can be cut (in memory and on PostgreSQL): the rerun converges to the uninterrupted run.\n- PostgreSQL and two-node tests: 200 sagas at parallelism 8, 50 sagas on one aggregate, a deadline claim while workers step (the forward fence holds), a pool smaller than the budget, a lease lost mid-page, an `Error` on a worker; the leadership ITs run at parallelism 1 and 8.\n\n## Docs\n\n`docs/guide/advanced/saga.md` (parallel steps, failure rule, connection budget per locker, pool threshold), `production.md` (pool sizing), `subscription-lifecycle.md`, `testing.md`, the 1.0.0 release notes and the CHANGELOG.\n\n\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-23T07:59:05Z",
          "url": "https://github.com/StreamRune/streamrune/commit/cf1db4f330a4aec8980b1b6c302f5f711b45a86e"
        },
        "date": 1795426852714,
        "tool": "jmh",
        "benches": [
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"0\"} )",
            "value": 97.99090930007772,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 154.79261044699234,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 156.21371722159634,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapPublishedEvent",
            "value": 0.176198627568539,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"10\"} )",
            "value": 16.65209650274495,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"100\"} )",
            "value": 149.2996005914239,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.commandBusThroughput",
            "value": 10.95878157265861,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"1\"} )",
            "value": 9.820572210062837,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"10\"} )",
            "value": 48.39497100953297,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"100\"} )",
            "value": 326.80226046763966,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"1\"} )",
            "value": 0.983324839899207,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"10\"} )",
            "value": 8.227043513838371,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"100\"} )",
            "value": 78.62459205649097,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"1\"} )",
            "value": 4.512709936558317,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"10\"} )",
            "value": 4.4504268715060125,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"100\"} )",
            "value": 4.865387663185179,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"NOOP\"} )",
            "value": 10.945770664298248,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_OFF\"} )",
            "value": 13.020775235960935,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_ON\"} )",
            "value": 13.46654577224121,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"1\"} )",
            "value": 636.2657717201978,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"10\"} )",
            "value": 802.4175249497346,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"1\"} )",
            "value": 638.0127361620841,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"10\"} )",
            "value": 785.2640516050511,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"10\"} )",
            "value": 331.98719802782205,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"100\"} )",
            "value": 770.9963932971007,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 799.4132507654624,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 825.4187445380039,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 10.528244217999907,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 50.32601492966393,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 14.483187924249895,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 70.3530755922069,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Martin Bednář",
            "username": "xxBedy",
            "email": "martin.bednar@streamrune.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "090e2717af7b54d35620edd92ae7316d3712bf5b",
          "message": "fix(saga): key saga dead-letter entries by saga type too (#137)\n\n## Summary\n\nNamed saga dead-letter entries were keyed by saga id and event offset only. Two saga types that derive the same `SagaId` — a configuration error the framework refuses at the second type's `create`, but only after both may have recorded entries — could have one type's hold or poison record replace the other's. Entries are now keyed by saga id, saga type and offset:\n\n- **Key.** The baseline unique constraint and the PostgreSQL upsert's conflict target are `(saga_id, saga_type, event_offset)`; the in-memory store keys by the same three. `publishShieldedIfAbsent` means \"no entry at that full key\"; the hold reads the kept entry back by the full key under the conflict's row lock.\n- **Indexed statements.** The typed discard and the first-replay anchor write are one statement per shape (`saga_id = ?` and `saga_id IS NULL`), so an index serves each (index scans instead of sequential scans on large tables).\n- **Contract.** The case that pinned the type-less key is flipped: two types at one saga id and offset keep two entries; reads, discards, anchors and clears reach only their own type, for named and null-saga entries.\n- SPI and store Javadoc, the saga and production guides, the test-kit docs, CHANGELOG and 1.0.0 release notes describe the full key. Pre-1.0: the baseline changes in place.\n\n## Test plan\n\n- [x] Flipped and new `SagaDeadLetterStoreContract` cases on the in-memory and PostgreSQL stores; every key predicate of the discard and anchor statements fails a test when dropped\n- [x] The hold's read-back by the full key and its row lock (a concurrent discard waits until the hold commits)\n- [x] A runner crash-point case: the poison entry is written, the process stops before the fault write, another type records an entry at the same key; the rerun faults the saga with the poison's own cause and a further redelivery changes nothing\n- [x] Plan pin: the discard and anchor statements have the saga id as an index condition\n- [x] `check` of the touched modules; full `./gradlew build` on the first commit\n- [ ] CI: `build`, `postgres-17`, `dco`\n\n\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-24T10:38:13Z",
          "url": "https://github.com/StreamRune/streamrune/commit/090e2717af7b54d35620edd92ae7316d3712bf5b"
        },
        "date": 1795520141961,
        "tool": "jmh",
        "benches": [
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"0\"} )",
            "value": 112.32240515724295,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 166.20205691351526,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 171.18322458813134,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapPublishedEvent",
            "value": 0.2240313031374542,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"10\"} )",
            "value": 19.2467801636627,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"100\"} )",
            "value": 171.66566423260147,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.commandBusThroughput",
            "value": 16.277680493132422,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"1\"} )",
            "value": 15.143148875640932,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"10\"} )",
            "value": 54.13550731707876,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"100\"} )",
            "value": 374.595098534149,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"1\"} )",
            "value": 1.0237173410088958,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"10\"} )",
            "value": 9.122622860324995,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"100\"} )",
            "value": 91.27186737474506,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"1\"} )",
            "value": 5.118759992539039,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"10\"} )",
            "value": 5.167391154648396,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"100\"} )",
            "value": 5.20188493030106,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"NOOP\"} )",
            "value": 16.207955983827286,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_OFF\"} )",
            "value": 18.17400879366919,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_ON\"} )",
            "value": 18.768097621665316,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"1\"} )",
            "value": 606.0069051100857,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"10\"} )",
            "value": 805.5283270027747,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"1\"} )",
            "value": 596.1268235171112,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"10\"} )",
            "value": 794.6522687972545,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"10\"} )",
            "value": 255.87584059429258,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"100\"} )",
            "value": 556.3733714192506,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 616.3004074371188,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 621.3056414586183,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 6.083413345186996,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 27.37851146071742,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 10.097098186579405,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 49.184479324754044,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Martin Bednář",
            "username": "xxBedy",
            "email": "martin.bednar@streamrune.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "881207631ef604f3cb520e74d297219e405a916b",
          "message": "feat(sqlite): select the SQLite backend; TCK, e2e and docs (#142)\n\n* feat(sqlite): SqliteBackend\n\nSqliteBackend (\"sqlite\") opens one SqliteDatabase per bundle and builds\nevery SQLite store on that one handle, so the saga store and the saga\ndead-letter store can never sit on different files. Mappers come from the\ncontext's crypto engine as on Postgres; stores take the context's clock\nwhere their constructor has one; leadership is NOOP (the instance guard\nkeeps a second instance off the file).\n\neventStoreFactory(options) narrows the outbox, inbox and event audit store\nto the SQLite types and refuses any other with the foreign-store message\n(a Postgres store is named 'postgres'); the outbox is set only with its\nmapper; the statement timeout is ignored. Each create() builds a new store\nand migrates/validates again.\n\nopen() runs only the setup checks and takes the guard; schema SQL runs\nlazily in create() and in the first defaultReadModelStore(). close()\ncloses the handle (idempotent). verify() checks the product and runs the\nsame read-only setup checks as open(), shared as\nSqliteDatabase.checkSetup, without taking the guard.\n\nSqliteDatabase.requireOpen() is checked first in\nSqliteEventStoreFactory.create and SqliteReadModelStore.create: with both\nschema switches off a closed handle went unnoticed and the store wrote\nwithout the guard.\n\nThe streamrune-postgres test stand-in in package org.streamrune.sqlite is\nreplaced by a real SqliteEventAuditStore (test-scope dependency both\nways, no main-source cycle).\n\nCrash points: none new. open() and verify() read only; a refused\nrequireOpen() throws before any write; the lazy migrations keep their\nexisting per-script transactions (a crash leaves the script unapplied and\nthe next start reapplies it).\n\nCo-Authored-By: Claude <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(sqlite): a closed SqliteBackend bundle refuses every store\n\nAfter close() every store accessor of the SQLite bundle refuses with an\nIllegalStateException, memoized stores included: the guard is released,\nso a store handed out then would write without it. backendName() still\nanswers and leadership stays NOOP, as BackendStores documents.\n\nSqliteReadModelStore.create gains a Clock overload, and the default\nread-model store stamps with the context's clock like every other store.\n\nThe SqliteBackend Javadoc now says what close() cannot do: stores keep\nonly the DataSource and the file, so a store obtained before close()\nkeeps writing, unguarded; close the bundle only after every user of its\nstores has stopped. The check-then-act race of the closed checks is\ndocumented on both factories and the bundle.\n\nMinors: test renamed to what it proves (same DataSource, saga file);\nPostgresBackendTest names the source of truth of the SQLite settings;\nthe verify message uses the backend name constant throughout.\n\nCrash points: none new; the refusals throw before anything is written.\n\nCo-Authored-By: Claude <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* feat(integration): select the SQLite backend, fail-fast checks, native registration\n\nstreamrune.backend=sqlite now works in Spring, Quarkus and Micronaut.\n\nShared (integration-api):\n- BackendSelection.resolve refuses a backend whose name() differs from the\n  selected name; new generic resolveCrypto loads SqliteCryptoBackend by name\n  and names streamrune-sqlite-crypto when it is missing.\n- SingleActiveConsumerSetting.enabled(value, backend): unset means true on\n  postgres and false on sqlite; an explicit true on sqlite fails the start.\n- BackendStartup: open() verifies every backend but postgres before opening\n  (Postgres opens nothing; verifying it would add a connection borrow to every\n  Postgres context) and refuses a bundle whose name differs from the backend's;\n  one WARN for a configured statement timeout on SQLite; the key-store engine\n  of the other backend is refused.\n\nIntegrations: bundle beans open through BackendStartup; the SQLite key-store\nengine (streamrune.crypto.sqlite.enabled) in each; crypto backend chosen by\nbackend name; backend-neutral crypto and forget-signal messages; Quarkus's\ndefault read-model producer calls backend.verify; property metadata, spelling\nswitches, docs and the Quarkus README list the new key.\n\nNative image: SqliteBackend/SqliteCryptoBackend constructors and the three\nSQLite script directories are registered in each integration; the instance\nguard's FFM downcalls (open, flock, close, strerror) are registered in\nreachability metadata (Spring RuntimeHints and Micronaut's legacy files cannot\nexpress them).\n\nShutdown: retention sweepers' close() now waits (bounded, 30 s) for a sweep in\nflight, so no sweep writes a SQLite file after its bundle released the guard.\nSpring and Micronaut destroy every store user before the bundle; Quarkus\n(Arc destroys producer products before class beans) does so for\n@ApplicationScoped users, documented on the bundle producer.\n\nAn append inside an application transaction stays refused on SQLite (it never\njoins the application's transaction, as on Postgres).\n\nCrash points: no new durable write path. The sweeper change only delays\nclose() until a running delete returns; a crash mid-sweep leaves the delete\ncommitted or rolled back by the store's own transaction, and the next sweep\ndeletes what is left, so a rerun converges.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(quarkus): the postgres default read-model store keeps its version-only check\n\nThe default read-model producer called StreamRuneBackend.verify, which on\nPostgres adds a product-name refusal that today's Quarkus/Postgres path never\nmade. Postgres keeps PostgresServerVersion.requireSupported and its\n\"not a usable PostgreSQL database\" hint; any other backend verified the\nDataSource when its stores were opened, so the producer skips the check.\n\nNo durable write path changes.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(integration): open the SQLite backend's stores at startup, explicitly\n\nThe sqlite fail-fast checks (a non-SQLite DataSource, a wrong connection\nsetup, another process holding the file) run when the stores are opened.\nMicronaut and Quarkus opened them only as a side effect of other startup\nbeans. Micronaut now has a StartupEvent listener (order 1050, before the\nrunners' 1100) that opens them whenever a DataSource exists; Quarkus a\nStartupEvent observer at LIBRARY_BEFORE. On Postgres opening touches no\ndatabase.\n\nTests: in each integration a commands-only application fails at start, with\nno bean asked for, on a PostgreSQL DataSource, on a wrong SQLite setup, and\nwhile a forked JVM holds the file's instance guard. The Quarkus test that\nclaimed to run the validator but called the parser directly is removed (the\nvalidator test is in the next commit).\n\nNo durable write path changes.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(sqlite): the busy message names an application transaction as the likely cause\n\nAn append inside an application transaction on the same SQLite file is not\nsupported: StreamRune's stores never join an application's transaction. With\ntransaction_mode=IMMEDIATE a Spring @Transactional method on the same\nDataSource holds the write lock, so every store write waits busy_timeout and\nfails. The busy message now names that cause first (\"an application\ntransaction on the same database file holds the write lock\") and how to\navoid it. The per-write refusal of a connection in manual-commit mode stays.\n\nSpringSqliteApplicationTransactionTest pins it: a @Transactional method that\nwrites and then appends fails with the message, its own write rolls back and\nno event is stored; the same append outside the transaction is stored.\n\nCrash points: none new; the message only changes.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* chore(quarkus): API dump of the startup observer\n\nThe public observer method openBackendStoresAtStartup of the previous\nstartup-check commit, recorded in the API dump.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* test(integration): FFM parity expectations come from the guard's descriptors\n\nSqliteNativeDowncalls (streamrune-sqlite, internal) holds the four downcalls\nthe instance guard binds (open, flock, close, strerror) and their one-line\nreachability-metadata form. FlockFileLock binds from it, and the three\nintegrations' parity tests compare their metadata with that list instead of\na hand-written copy, so a changed descriptor fails them until the metadata\nfollows.\n\nNo durable write path changes.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* docs(integration): shutdown-order, opening and validator wording\n\n- Quarkus: the destroy order within Arc's singleton context is unspecified;\n  an application @Singleton must not write through a store in @PreDestroy.\n- Spring and Quarkus bundle Javadoc: opening builds no store; on SQLite it\n  verifies the DataSource and takes the instance guard.\n- Spring: the SQLite statement-timeout paragraph is no longer inside @throws.\n- Quarkus: a test runs StreamRuneConfigValidator for sqlite with an explicit\n  single-active consumer.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(quarkus): open the backend stores strictly after the startup validators\n\nopenBackendStoresAtStartup observed StartupEvent at LIBRARY_BEFORE, the\nvalidators' own priority, so CDI left their relative order unspecified: a\nconfiguration a validator refuses could open the database first (on SQLite,\ntake the instance guard first). It now runs at LIBRARY_BEFORE + 50, after\nevery validator and before the runner starters at LIBRARY_BEFORE + 100, as\nMicronaut's startup check (order 1050) does.\n\nStreamRuneLifecycleOrderingTest pins the order from the event parameters'\n@Priority, the annotation Arc reads.\n\nNo durable write path changes.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* test(tck): integration wiring and multi-store scenarios on SQLite\n\nIntegrationWiringContract runs on SQLite in all three integrations\n(*SqliteIntegrationWiringContractTest): each start on a database selects\nstreamrune.backend=sqlite and gets a HikariCP pool on a new SQLite file with\nthe required connection settings (SqliteTestDatabases).\n\nContract hooks: postgresql() becomes database() (an empty database of the\nsubclass's backend); backendName() replaces the \"postgres\" literal of the\nBackendStores test; supportsMultiInstance() (default true) leaves out what\nneeds several instances on one database. On SQLite the only case left out is\nthe LEADING run of the health test (no real lease): the default run reports\nUNGATED there instead.\n\nSingleInstanceMultiReadModelStoreScenario (*SqliteMultiReadModelStoreTest):\nevent store and default store on file A, a second read-model store on file B\nwith its own SqliteDatabase, NOOP leadership, no takeover case. Same routing,\nper-store checkpoint, read-model and health assertions as the PostgreSQL\nscenario, plus epoch 0 on every row and both files' instance guards held\n(a forked JVM is refused). Dropping file B's tables resets only p2.\n\nThe TCK runs the scenario itself on real SQLite files against a\nframework-free reference application, and the contract single-instance\nagainst ReferenceApplication, which now reads streamrune.backend.\n\nTest code only: no durable write path changes.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* test(tck): tighter guard probe, explicit-lease refusal on SQLite\n\n- The guard probe of SingleInstanceMultiReadModelStoreScenario reports\n  REFUSED only when the refusal says the database is in use by another\n  process; any other SqliteGuardException (no FFM access in the child, an\n  unopenable lock file, a second hard link) fails assertGuardHeld with its\n  message. A self-test links the file twice and expects the failure.\n  assertGuardHeld is public, for the e2e module.\n- IntegrationWiringContract: on a single-instance backend an explicit\n  streamrune.subscription.single-active-consumer.enabled=true is refused\n  (\"SQLite is single-instance\"). ReferenceApplication keeps the rule\n  (SINGLE_INSTANCE_REFUSES_A_LEASE), and the single-instance self-test shows\n  that an application which starts anyway fails the health test.\n- Quarkus: the startup opener's Javadoc and the ordering test no longer\n  claim that no database is opened before a validator refuses: a validator\n  at LIBRARY_BEFORE that resolves a store opens the stores itself.\n\nTest code and Javadoc only: no durable write path changes.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* test(e2e): framework-free SQLite end-to-end\n\nSqliteEndToEndIT runs a plain-Java application, with no DI container, on one\nSQLite file: a HikariCP pool with the required connection settings, a\nSqliteCryptoEngine from SqliteCryptoBackend, and everything else built from\nnew SqliteBackend().open(context) — an event store with an outbox and a\ncommand inbox, a command bus with two deciders, a TRANSACTIONAL_LOCAL\nprojection over the default read-model store, and a saga whose step\ndispatches a command. Closing stops the runners and the bus, then closes the\nbundle, then the pool.\n\nIt asserts: one event under an idempotency key sent twice (the second is an\nIDEMPOTENT_REPLAY), the email ciphertext at rest; the read model and its\ncheckpoint at the head; the saga COMPLETED and its command's event carrying\nthe saga origin; the outbox row claimed and marked delivered through the\nOutboxStore API; after a ForgetSubjectService forget from application code,\nthe @Encrypted field of the event and of the read model reads [REDACTED] and\nthe erasure is audited; while the application runs, a forked JVM cannot open\nthe file. Reopened with a new pool and bundle, the projection resumes from\nits checkpoint and is handed no committed offset again (applied-count pin),\nthe saga row, the outbox state and the command inbox survive, and a new\nregistration flows through every part.\n\nThe e2e test JVM gets --enable-native-access=ALL-UNNAMED; the module takes\nstreamrune-sqlite-crypto and the TCK (guard probe, connection settings) as\ntest dependencies.\n\nTest code only: no durable write path changes.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* docs(runtime): retention sweeper close() Javadoc in the present tense\n\nThe close() Javadoc of the four retention sweepers and of\nRetentionSweeperThreads said a returned sweeper \"no longer touches its\nstore\", wording InternalTrackerIdRatchetTest refuses as history narration.\nIt now says what holds once close() returns: without its timeout WARN, no\nsweep of the sweeper runs.\n\nJavadoc only: no durable write path changes.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* docs(runtime): retention sweeper close() names when a sweep can outlive it\n\nThe close() Javadoc of the four retention sweepers and of\nRetentionSweeperThreads said that once close() returns without its WARN no\nsweep runs. That is false when close() runs on the sweep thread itself (a\nstore calling back): stop() returns at once, without a WARN, while that\nsweep finishes. The Javadoc now says close() returns once the sweep thread\nhas ended, except after a timed-out or interrupted join (WARN, sweep may\nstill run) or when it runs on the sweep thread itself (no WARN).\n\nJavadoc only: no durable write path changes.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* test(e2e): probe the reopened guard, saga checkpoint and audit row on SQLite\n\nSqliteEndToEndIT now\n- probes the instance guard on the reopened bundle as well as the first\n  one, with a forked JVM, so a release that left the in-JVM registry\n  holding no OS lock would fail;\n- waits for the welcome-saga subscription to reach the head before close\n  and reads its checkpoint row from the file before the second run starts\n  a subscription, so a lost saga checkpoint (absorbed downstream by the\n  completed saga and the command inbox) fails the test;\n- pins the erasure audit to exactly one GDPR_FORGET SUCCESS shred row for\n  the hash of subject c-ada, catching a missing or double-recorded forget.\n\nTest only: no durable write path changes.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* test(integration): an unknown backend fails the start without a DataSource\n\nThe configuration guide says any streamrune.backend value other than\npostgres or sqlite fails the start. Micronaut pinned that for a context\nwithout a DataSource; Spring and Quarkus pinned it only with one. Spring\nnow runs the auto-configuration with no DataSource and asserts the start\nfails with the selection message; Quarkus asserts its startup validator\nrefuses the value with no DataSource and no forget service.\n\nTest only: no durable write path changes.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* docs(sqlite): fork reads on a pool of one; Micronaut bundle opening on SQLite\n\nSqliteWriteTransaction said a thread forked inside a batch's updater reads\non a connection of its own and \"a read proceeds\". On a pool of one the\nbatch holds the only connection, so the fork's read waits for the pool's\nconnection timeout; the Javadoc now says so.\n\nThe Micronaut BackendStores bean Javadoc said opening the bundle touches no\ndatabase. That holds on Postgres; on SQLite opening verifies the\nDataSource, checks the connection setup and takes the instance guard.\n\nJavadoc only: no durable write path changes.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* docs: SQLite backend guide, configuration and changelog\n\nNew docs/guide/sqlite.md: when to choose SQLite; the required connection\nsettings with a HikariCP setup for Spring Boot, Quarkus, Micronaut and\nplain Java; the single-instance rule, the <db>.lock instance guard and\nwhat defeats it (deleting or replacing the lock file, renaming or moving\nthe database file, hard links, single-file bind mounts, attached\ndatabases, NFS/SMB); why application transactions are never joined;\nevery difference from PostgreSQL (one write lock per file and the\nbusy_timeout sizing it needs, replay waiting behind open batches, no\nleadership, polling only, no statement timeout, no in-memory URLs, UTF-8\nfiles, PostgreSQL's jsonb and numeric limits, the 1000-level JSON depth,\nthe reserved sqlite_ prefix, timestamps, schema series); crypto and\nerasure placement; startup verification and shutdown order (bundle last,\nsweeper close() wait, Quarkus @Singleton order); the plain-Java wiring\nthe end-to-end test runs; backup with VACUUM INTO or the online backup\nAPI; --enable-native-access and native image (registered, not yet\nverified end-to-end); operations.\n\nAlso: configuration.md (backend, leadership default, statement-timeout\nWARN, SQLite key-store switch, backend-neutral rows), read-model-stores.md\n(default store sqlite, the default alias, the replay wait), the GDPR\nguide (five engines, every engine's forget signal and Vault/KMS\ntombstones from the selected backend, the bounded stripe wait, erasure\nplacement on SQLite), production.md (SQLite setup, backup, scope notes),\nREADME and CHANGELOG module rows and requirements, release-1.0.0.md,\nQUICKSTART, getting-started, AGENTS.md and the crypto overview.\n\nDocs only: no durable write path changes.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* docs: SQLite wording fixes\n\n- CHANGELOG Known limitations: the \"No embedded database mode\" bullet\n  says PostgreSQL needs a running server, the SQLite backend runs\n  in-process for one instance, and InMemoryEventStore is for tests.\n- The instance guard is held from opening the stores until they are\n  closed (CHANGELOG, production.md, release-1.0.0.md), as sqlite.md says.\n- QUICKSTART: six crypto engines; SQLite keeps one AES-256-GCM key per\n  subject.\n- CHANGELOG: the manual-commit refusal is SQLite's and moves into the\n  SQLite startup-checks bullet; the native-image bullet says native-image\n  needs --enable-native-access=ALL-UNNAMED.\n- sqlite.md: the framework's Quarkus tests produce a plain DataSource\n  bean, not the HikariCP producer shown; SQLITE_FULL may roll back on its\n  own; postgres on a SQLite DataSource fails its version check when its\n  stores first reach the database.\n- read-model-stores.md: the default store is replaced by a store with\n  the backend's name.\n\nDocs only: no durable write path changes.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(sqlite): find an existing projection table without the write lock\n\nThe first read or write of each projection's table per process ran\nCREATE TABLE IF NOT EXISTS under BEGIN IMMEDIATE, so after every restart\nthe first read of a read model waited for SQLite's write lock. A batch\nwhose updater looked another projection's read model up through the\nrepository waited for the lock the batch itself held and failed after\nbusy_timeout, on every retry, until an unrelated reader touched the\ntable.\n\nensureTableExists now probes sqlite_schema with a plain autocommit read\n(a table or a view of the name, any letter case: exactly what makes\nCREATE TABLE IF NOT EXISTS a no-op) and takes the write lock only when\nthe table is missing. A read of a missing table still creates it.\n\nTests: SqliteProjectionRepositoryFirstReadTest (every read kind of an\nexisting table answers while another connection holds the write lock; a\nlookup from a thread of the updater reads while the batch holds the\nlock; a missing table is still created and its creation still waits),\nand the TCK scenario afterARestartABatchLooksAnotherProjectionsReadModelUp\non the reference application and the three integrations.\n\nDocs: the \"reads never wait\" sentences of the class Javadoc, sqlite.md\nand read-model-stores.md now name the one read that waits.\n\nCrash points: unchanged. The probe is a read. The creation is the same\none-statement transaction as before: killed before its COMMIT there is\nno table and the next call creates it; killed after it the table exists\nand the next probe finds it.\n\nCo-Authored-By: Claude <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(sqlite): the repository's own calls join the batch their thread holds\n\nAn AT_LEAST_ONCE_IDEMPOTENT projection over a SQLite store's repository\nis routed to that store, and the runner hands it no repository. Its\nhelpers then wrote through the captured repository on a second\nconnection while the store's batch held BEGIN IMMEDIATE on the same\nthread: the write waited for the lock its own thread held and every\nbatch failed after busy_timeout.\n\nA call on a SqliteProjectionRepository made by the thread that holds a\npublished batch or replay on the repository's file, while the updater\nruns, now runs on the batch's connection through the existing\nSqliteWriteTransaction publication:\n\n- every read and write, prepareReadModel and afterCommit join;\n  declareIndex is refused as on the handed repository;\n- the join is by file and thread: another repository of the same file\n  joins with its own mapper; another file, a thread the updater\n  started, and a call after the updater returned do not;\n- the transaction's state (connection, updated_at, after-commit\n  actions, created tables, the aborted state) moved from the handed\n  repository into BatchTransaction, shared by every view, so the first\n  failed statement of any view aborts the batch for all of them.\n\nThe at-least-once projection on SQLite is therefore applied in one\ntransaction with its checkpoint. An erasure still never joins: the\ncrypto statements are unchanged.\n\nTests: SqliteProjectionRepositoryJoinTest (13 cases), the SQLITE_FULL\ncases of SqliteProjectionRepositoryAbortTest (a joined write now runs no\nstatement; a write on a connection of its own still commits at once),\nand the TCK scenario anAtLeastOnceProjectionOnTheDefaultStoreApplies-\nWithItsCheckpoint on the reference application and the three\nintegrations.\n\nCrash points: a joined write is part of the batch's one transaction.\nKilled before the COMMIT, neither the joined rows nor the checkpoint\nremain and the rerun applies the batch once; killed after it, both are\ndurable and the rerun of the range is refused by the overlap guard. An\nafter-commit action queued through a joined call is lost with the\nprocess, as the batch's own are.\n\nCo-Authored-By: Claude <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(sqlite): queue the stores' writers on an in-process write mutex\n\nA writer waiting for SQLite's write lock waits inside the driver's\nnative call, where a virtual thread never unmounts: it keeps its carrier\nfor up to busy_timeout. With as many waiting writers as carriers (one or\ntwo on the small machines this backend is for), a lock holder that\nparked inside its transaction, a projection batch whose updater makes a\nblocking call, could not be resumed: every waiter failed after\nbusy_timeout and only then did the batch commit.\n\nSqliteTransactions now has one fair ReentrantLock per database file,\ntaken before every BEGIN IMMEDIATE of a store and released after its\nCOMMIT or ROLLBACK:\n\n- open(conn, name) = awaitWriteLock + BEGIN IMMEDIATE, returned as an\n  AutoCloseable OpenTransaction; inTransaction and write run on it, and\n  the event store's two appends use it in place of their own\n  begin/commit/rollback;\n- the two writes that are one statement in autocommit (snapshot save,\n  snapshot purge) take the mutex through awaitWriteLock;\n- the wait is bounded by the waiting connection's own busy_timeout\n  (PRAGMA busy_timeout, read only when the mutex is contended), is not\n  interruptible (the interrupt status is kept), and ends in a\n  SQLiteException with SQLITE_BUSY, so every store maps it to the same\n  lock-failure exception and message as before;\n- re-entrant: the holder's thread passes it and SQLite decides; a write\n  joined to a published batch runs on the batch's connection and takes\n  nothing;\n- keyed by the canonical database file (as SqliteDatabase.file()), so\n  every pool and URL spelling of a file shares it; a connection whose\n  file cannot be told takes none.\n\nWrite paths, checked by grep: every write of streamrune-sqlite and\nstreamrune-sqlite-crypto runs through write, inTransaction, open or\nawaitWriteLock. Outside the mutex by design: the schema migration\n(Flyway) and an application's own transaction, for which busy_timeout\nstays the bound.\n\nLock order (documented in SqliteTransactions): pool connection, then the\nmutex, then SQLite's write lock, then the statements. The mutex is taken\nimmediately before SQLite's lock and released immediately after it, so\nit adds no order: every wait cycle through it existed through SQLite's\nlock with the same bound (the pool's timeout, the crypto cache stripe's\n250 ms, busy_timeout). The instance-guard registry lock and the\nmigration lock never run a store statement while held.\n\nTests: SqliteWriteMutexTest (15 cases: waiters park in awaitWriteLock\nwith no driver frame, FIFO order, shared across URL spellings and a\nsymbolic link, the timeout's exception and message, re-entrancy, release\non every exit, interrupts, no file no mutex, the one-statement writes)\nand SqliteWriteMutexStarvationTest, which runs WriteStarvationChild in a\nJVM started with -Djdk.virtualThreadScheduler.parallelism=1 and =2:\nbefore, every writer FAILED after about 5100 ms and the batch committed\nafter them; now all commit right after the batch.\n\nCrash points: unchanged. The mutex is memory only; no statement, no\ntransaction boundary and no commit order changed. A process that dies\nholding it holds nothing afterwards.\n\nCo-Authored-By: Claude <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(spring): the health check reads the event store's head through the EventStore bean\n\nStreamRuneHealthIndicator probed event_stream itself and read\ncreated_at as OffsetDateTime. On SQLite the column is INTEGER epoch\nmicroseconds and the driver refuses that getter, so with\nstreamrune.backend=sqlite and at least one event every health answer\ncarried eventStore.error and never the head.\n\nThe indicator now reports eventStore.lastGlobalOffset from\nEventStore.lastGlobalOffset(), as the Quarkus and Micronaut checks do: a\nstore without a global head reports 0, a failure is the detail\neventStore.error and leaves the status alone, and without an EventStore\nno eventStore.* detail is reported. It runs no SQL of its own. The\ndetail eventStore.lastEventTimestamp is gone on PostgreSQL too\n(CHANGELOG, Changed); the four-argument constructor takes the EventStore\nthird.\n\nTCK: IntegrationWiringContract.healthReportsTheHeadOfTheEventStore-\nWithoutAnError stores an event and asserts that the check reports the\nstore's head and no eventStore.error, on PostgreSQL and on SQLite, for\nthe three integrations. The reference application gained the rule\nHEALTH_READS_THE_HEAD, so the contract's own test proves the case fails\non an application that reports the error.\n\nCo-Authored-By: Claude <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(sqlite): a write that waited for its own thread's batch says so\n\nA write made from inside a projection batch's updater that cannot join\nthe batch (an append, a checkpoint or saga write, a nested batch, on a\nconnection of its own) waits busy_timeout for the write lock its own\nthread holds. Its failure blamed \"an application transaction on the same\ndatabase file\".\n\nSqliteTransactions.open and the new writeStatement (the one-statement\nwrites: snapshot save and purge) now turn SQLITE_BUSY into\nWriteLockHeldByOwnBatch, still SQLITE_BUSY, when\nSqliteWriteTransaction.heldOn(file) shows that this thread's own batch\nholds the lock of that file, and SqliteEventStore.lockFailure words the\nEventStoreException accordingly: who holds the lock, and where such a\nwrite belongs. Every other lock failure keeps its message. The write\nstill waits busy_timeout: after SQLite has rolled the batch back on its\nown the lock is free and the write goes through, as documented.\n\nTest: SqliteProjectionRepositoryJoinTest.aWriteThatCannotJoinSaysThat-\nItsOwnBatchHoldsTheLock (checkpoint reset, nested batch, one-statement\nwrite); a thread the updater started keeps the general message.\n\nCo-Authored-By: Claude <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* build(sqlite): describe the whole module; run the SQLite tests in quickCheck\n\nThe published description of streamrune-sqlite named the event store\nonly; the module holds every store and the read-model store.\n\nquickCheck, the documented inner loop, ran none of the SQLite tests:\nneither SQLite module was in dockerFreeModules, although neither starts\na container. Both are listed, and AGENTS.md counts nine Docker-free\nmodules.\n\nCo-Authored-By: Claude <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* docs: SQLite module READMEs, the backend SPI in the API reference, batch lock timeouts\n\n- streamrune-sqlite and streamrune-sqlite-crypto get a README each, in\n  the shape of the other modules': what the module holds, how to add it,\n  what to know before choosing it; the SQLite guide stays the reference.\n  The root README's module table links to them.\n- The API reference says that persistence comes from one of two\n  backends and documents the backend SPI of streamrune-core\n  (StreamRuneBackend, BackendContext, BackendStores, the two option\n  records) in a section of its own.\n- The SQLite guide says what a write-lock timeout inside a projection\n  batch does under each error strategy: HALT retries and then stops,\n  DLQ retries as transient and then dead-letters, SKIP moves past the\n  batch at once and leaves its events out of the read model.\n\nCo-Authored-By: Claude <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* docs(javadoc): three sentences that said the wrong thing\n\n- ProjectionRepositoryQueryContract.mixedTypesSortAsText: the order the\n  case asserts is the number 10, the string 5, the number 9, the string\n  a, not \"10, then 9, then a\".\n- EventStoreFactory names the two backends that exist, PostgreSQL and\n  SQLite, not MongoDB.\n- SqliteEventStore.append: the @throws of the empty-events refusal ends\n  its sentence (\"... and events is empty\").\n- The TCK's LookedUp record documents its components.\n\nCo-Authored-By: Claude <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* docs(agents): a store's logic changes in both backends in one pull request\n\nPart of the stores' logic exists once per backend: the event read path,\nthe crypto engine's wire format and retries, the checkpoint fence. Until\nit is shared, a fix that lands in one copy only is the drift the\ncontract suites cannot always see. AGENTS.md states the rule: mirror the\nchange in the twin backend in the same pull request, or say why the twin\nneeds none, and put shared behaviour into the store's contract suite.\n\nCo-Authored-By: Claude <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* docs(sqlite): the write mutex's timeout message is its own text\n\nThe comment on the timeout's message said it repeats SQLite's refusal.\nIt carries SQLite's result code, SQLITE_BUSY, with a text of its own.\n\nCo-Authored-By: Claude <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* docs(sqlite): audit pages and saga parallelism on SQLite\n\n- CHANGELOG and the 1.0.0 release notes name SQLite beside PostgreSQL for\n  the paged audit reads: one statement per page, the row id as tiebreak.\n- The SQLite guide says how the saga parallelism counts against the pool:\n  a step holds one connection per store call and never a second one, the\n  integrations' startup check applies unchanged (one connection per step\n  in flight, the WARN above half the pool), and the refusal for aggregate\n  locks does not arise with the in-process locker.\n- The module README lists SqliteConnectionFailures.\n\nCo-Authored-By: Claude <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n---------\n\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\nCo-authored-by: Claude <noreply@anthropic.com>",
          "timestamp": "2026-11-26T08:51:28Z",
          "url": "https://github.com/StreamRune/streamrune/commit/881207631ef604f3cb520e74d297219e405a916b"
        },
        "date": 1795687343096,
        "tool": "jmh",
        "benches": [
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"0\"} )",
            "value": 112.59873871724285,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 164.7216348939731,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 170.1561617268903,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapPublishedEvent",
            "value": 0.2136005305295055,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"10\"} )",
            "value": 19.38475554542622,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"100\"} )",
            "value": 176.68213966266438,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.commandBusThroughput",
            "value": 16.258885055383026,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"1\"} )",
            "value": 15.199844754073641,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"10\"} )",
            "value": 54.201441346220996,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"100\"} )",
            "value": 467.8600841354693,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"1\"} )",
            "value": 1.0216687610070334,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"10\"} )",
            "value": 9.161069112179145,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"100\"} )",
            "value": 94.08296122157266,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"1\"} )",
            "value": 5.093621879760405,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"10\"} )",
            "value": 5.2306730961584575,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"100\"} )",
            "value": 5.24132008377151,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"NOOP\"} )",
            "value": 16.259959371828984,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_OFF\"} )",
            "value": 18.136721782880365,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_ON\"} )",
            "value": 18.79114832016424,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"1\"} )",
            "value": 608.537261930265,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"10\"} )",
            "value": 795.412840070532,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"1\"} )",
            "value": 594.9449766424475,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"10\"} )",
            "value": 793.0972117786198,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"10\"} )",
            "value": 249.18310084447836,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"100\"} )",
            "value": 550.4452934488916,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 593.6673630421053,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 609.2254374227824,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 6.026700561655218,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 26.858825189996015,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 10.085735508279868,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 48.78956131865122,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Martin Bednář",
            "username": "xxBedy",
            "email": "martin.bednar@streamrune.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "c0a2eb7aab4622f639237cd1b1924e8fc7dd2809",
          "message": "feat(saga): parallel deadline claims on the runner's slots; drain the polled runners (#148)\n\n## Problem\n\n- The saga timeout runner handled every saga past its deadline one after another on its single poll thread: claim, compensation commands, terminal write. One slow compensation, or a claim waiting its bound for a step in flight, delayed every other due saga of the poll.\n- The timeout runner, the compensation-retry sweeper and the command dead-letter retry runner handled one batch per poll interval, so a backlog drained at `batchSize / pollInterval` however deep it was.\n\n## Change\n\n**Deadline claims run in parallel on the runner's slots**\n- A timeout runner built from a `SagaRunner` claims the sagas of a batch in parallel, keyed by saga.\n- The claims share one set of slots with the runner's steps (`SagaSlots`: fair, reentrant per thread, limit read at each acquire).\n- The limit is the runner's budgeted steps: its parallelism per bound subscription. Steps and deadline claims of a saga type together stay within the connection budget the integrations already compute, so the budget, its warning, its refusal and the startup line keep their numbers.\n- Lock order: a slot is always taken before the saga's step lock.\n- A claim waits for a slot at most its claim wait. A claim that gets no slot goes to the next poll without reading or writing.\n- Once one claim of a batch is postponed, the rest of the batch try once and are postponed at once.\n- A page delivered on a thread that already holds a slot (the test kit's in-memory subscription) runs on that thread, one item at a time.\n\n**Hung steps**\n- The claim of a saga whose own step is in flight shares one claim-wait deadline between the slot wait and the step-lock wait.\n- With the forward fence on, it is made underneath the step without a slot when none frees in time. This is the only case that exceeds the budget: by one step's connections per such saga.\n- With the fence off, the claim is not made and the saga counts in `claimsDeferredPastTheWait`, as before.\n- A hung step delays its saga's deadline by three passing polls plus one claim wait, and by up to the drain budget per poll while other claims act. The guide states this bound.\n\n**Drain**\n- The timeout runner, the compensation-retry sweeper and the dead-letter retry runner query their next batch at once while batches come back full and make progress.\n- A drain ends on:\n  - a partial or empty batch;\n  - a batch that made no progress (so a poison entry is never walked back to back);\n  - a stop, or loss of the lease;\n  - its budget of 10 poll intervals plus the batch in progress, measured on the monotonic clock.\n- Gauges are sampled once per cycle.\n- The dead-letter runner's package-private cycle seam is `pollCycle()`.\n\n**Lifecycle:** `close()` interrupts and joins claim workers in flight, so the join bound and the restart guard hold.\n\n**Docs:** saga guide, production guide (pool sizing, gauge age, the hung-step bound), CHANGELOG, release notes.\n\n## Crash points\n\nParallelism changes only how many distinct sagas are handled at once, never the sequence within one saga:\n- Each saga's claim compare-and-set, its compensation keys and its terminal write are unchanged.\n- No saga is acted on twice within a cycle (distinct keys plus a per-cycle seen set).\n- A claim racing a step of its saga is still ordered by the step lock and the fence.\n\nA crash before the claim, after it, between compensation commands or before the terminal write converges on rerun exactly as before.\n\n## Tests\n\n- `SagaSlotsTest`: limit, dynamic limit change, fairness, reentrancy, timed acquire, failure without a leaked ticket.\n- `SagaTimeoutRunnerParallelClaimTest`: a slow compensation delays no other claim; the slot-plus-claim maximum is never exceeded; the hung-step paths with the fence on and off; postponement at parallelism 1 with many due sagas; close with workers in flight; a postponed claim reads nothing.\n- Drain tests for each runner: full, partial, no progress, budget, stop, lease lost.\n- `SagaParallelExecutionIT` (PostgreSQL) extended: a slow compensation does not hold back the other deadline claims. `SagaLeadershipOverlapIT` passes at parallelism 1 and 8.\n- Full `./gradlew build` green locally.\n\n\nSteps and deadline claims stay within the budgeted steps, except the claim of a saga whose own step is in flight, made without a slot when none frees within its claim wait.\n\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-27T09:34:05Z",
          "url": "https://github.com/StreamRune/streamrune/commit/c0a2eb7aab4622f639237cd1b1924e8fc7dd2809"
        },
        "date": 1795774080307,
        "tool": "jmh",
        "benches": [
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"0\"} )",
            "value": 162.76613903214906,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 234.3982037040374,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 237.8326749697675,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapPublishedEvent",
            "value": 0.2653297929127238,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"10\"} )",
            "value": 27.83043252216399,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"100\"} )",
            "value": 248.0542083784279,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.commandBusThroughput",
            "value": 17.816779185393486,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"1\"} )",
            "value": 16.224351148108298,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"10\"} )",
            "value": 57.681088367593986,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"100\"} )",
            "value": 393.6660949285698,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"1\"} )",
            "value": 1.4586052197713135,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"10\"} )",
            "value": 13.308063464460528,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"100\"} )",
            "value": 131.8294973749314,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"1\"} )",
            "value": 7.322624013548103,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"10\"} )",
            "value": 7.237247678321755,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"100\"} )",
            "value": 7.789823884350035,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"NOOP\"} )",
            "value": 17.89760599091978,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_OFF\"} )",
            "value": 21.03315792257626,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_ON\"} )",
            "value": 21.898752097219838,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"1\"} )",
            "value": 1081.13482502673,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"10\"} )",
            "value": 1359.2242636063938,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"1\"} )",
            "value": 1079.1196150983292,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"10\"} )",
            "value": 1316.9749315749114,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"10\"} )",
            "value": 408.81010018387076,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"100\"} )",
            "value": 868.368305896109,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 946.6701084399732,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 980.3706336806939,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 8.474154676629103,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 38.1309148551277,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 13.794124045650657,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 66.99334135657736,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Martin Bednář",
            "username": "xxBedy",
            "email": "martin.bednar@streamrune.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "491d2d6441f2fce71b539e333db77ae6f8cdf43e",
          "message": "fix: Sonar wave 1 — real bugs fixed, false positives triaged (#167)\n\n* fix(test-kit): await the contract suites' worker pools when a test ends\n\nThe concurrent cases of EventStoreContract and OffsetStoreContract\nstopped their worker pools with shutdownNow alone, which interrupts the\nworkers but does not wait for them: after a failed or timed-out case a\nworker could still be inside a store call while the next case, or the\nstore's teardown, ran. WorkerPools.stop interrupts the workers and waits\nup to ten seconds for them to end; it never throws, so it does not\nreplace the failure of the case it ends, and it leaves behind a worker\nwhose store call hangs rather than hanging the suite.\n\nSagaStoreContract compares the row facts as an Optional, so an absent\nrow fails the assertion instead of throwing NoSuchElementException, and\ntwo offsets computed from int counters are computed in long arithmetic.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(integration-tck): read long names and string literals without a stack overflow\n\nThe configuration doc-lint patterns repeated groups greedily, and Java\nmatches such a repetition with a stack frame per repetition: a markdown\nname of many segments or hyphens, or a long string literal in a Java\nsource line, ended the doc-lint test in a StackOverflowError. The\nrepetitions are possessive now. Nothing after them could match what they\ngave back, so they match exactly what they matched before.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* refactor(crypto): test the absent JDBC URL on its own in the application-name lookup\n\nurlApplicationName folded a null URL into the \"no query string\" answer\nthrough a sentinel index; it now returns for a null URL first, so the\nnull check and the dereference it guards read in order. Same answers.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* test(runtime,crypto): assertions that cannot pass vacuously; escape the bidi character\n\nThe span-context and reserved-correlation-id checks assert every element\nof a list, which an empty list passes: they assert the list is not empty\nfirst. The v1 format test drops a not-null assertion on a primitive\nconstant, which boxing always passes. The sanitization test writes its\nright-to-left override as a Unicode escape instead of the invisible\ncharacter itself.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(sqlite): build the write-mutex hold and the open transaction before the grant and the begin\n\nawaitWriteLock built the WriteLock after the file's write mutex was\ngranted, and open built the OpenTransaction after BEGIN IMMEDIATE,\noutside its try. An allocation failure in either step left the mutex\nheld with no hold to release it, so every later write of the process to\nthat database file failed with SQLITE_BUSY, and in open it also left the\nwrite transaction open on the pooled connection. Both objects are built\nfirst now, as SagaStepLock builds its hold: nothing is allocated between\nthe grant or the begin and the return, and a failure building the open\ntransaction releases the mutex like a failed begin.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* test(runtime): an Error of the metrics backend after a committed command is the outcome\n\nThe bus never swallows an Error: one thrown while the command duration\nis recorded after a successful, committed command reaches the caller in\nplace of the result, carries nothing suppressed, and the events stay\ncommitted.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* test(test-kit): the interrupt-ignoring workers of WorkerPoolsTest park instead of spinning\n\nLockSupport.parkNanos returns at once while the interrupt status is\nset, so the workers that ignore the interrupt clear it before each park.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(sqlite): roll back a begin the driver fails after it took effect\n\nWhen sqlite-jdbc threw after a store's BEGIN IMMEDIATE took effect (an\nError in its own code after the native step, or a failed statement\nclose), open released the file's write mutex and left the connection as\nit was. A pool returns an autocommit connection untouched, so the\nconnection went back with the write transaction open: it held SQLite's\nwrite lock, so every other writer failed with SQLITE_BUSY; its next\nbegin was refused; and a one-statement write on it ran inside the open\ntransaction and never committed, until the pool retired it.\n\nopen now rolls the transaction back before it releases the mutex, as\nclosing an open transaction does: a rollback that finds nothing open\ncounts as done, and a failed one closes the physical connection. An\nError of the rollback rides on the begin's failure as suppressed, and the\nfailure is rethrown unchanged. A refusal that proves the open\ntransaction is not the store's (a connection in manual-commit mode,\nSQLite's refusal of a begin inside a transaction) is not followed by a\nrollback.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* test(runtime): the metrics Error after a commit leaves the dead-letter queue empty\n\nThe case that pins an Error of the metrics backend after a committed\ncommand as the outcome runs with a dead-letter queue and asserts that it\nstays empty.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(sqlite): no rollback after a begin refused the write lock\n\nSQLite starts no transaction when BEGIN IMMEDIATE returns SQLITE_BUSY,\nso that refusal, like the manual-commit refusal and the refusal of a\nbegin inside a transaction, proves the begin opened nothing: a write\nthat waited out busy_timeout issues no ROLLBACK after its failed begin,\nand the store characterization tests that pin the statements of a lock\nfailure hold unchanged.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n---------\n\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-28T06:00:53Z",
          "url": "https://github.com/StreamRune/streamrune/commit/491d2d6441f2fce71b539e333db77ae6f8cdf43e"
        },
        "date": 1795857814370,
        "tool": "jmh",
        "benches": [
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"0\"} )",
            "value": 184.53996803841795,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 273.4460834720551,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 277.6036735816287,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapPublishedEvent",
            "value": 0.3134352019086407,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"10\"} )",
            "value": 31.18109518011439,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"100\"} )",
            "value": 289.25326981492304,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.commandBusThroughput",
            "value": 15.993414841611337,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"1\"} )",
            "value": 14.17617372508197,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"10\"} )",
            "value": 54.68065000958457,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"100\"} )",
            "value": 378.59901571320376,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"1\"} )",
            "value": 1.6799274250826293,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"10\"} )",
            "value": 15.22522972831484,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"100\"} )",
            "value": 154.188909609144,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"1\"} )",
            "value": 8.663905835845316,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"10\"} )",
            "value": 8.565202906884164,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"100\"} )",
            "value": 8.767507434721429,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"NOOP\"} )",
            "value": 16.107373884022266,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_OFF\"} )",
            "value": 19.39551978898091,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_ON\"} )",
            "value": 20.332020052946262,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"1\"} )",
            "value": 1226.3791676419135,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"10\"} )",
            "value": 1517.8073109903212,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"1\"} )",
            "value": 1216.4968462392872,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"10\"} )",
            "value": 1512.0780788081127,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"10\"} )",
            "value": 593.5027456562055,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"100\"} )",
            "value": 1160.58167398685,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 1251.7835723963549,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 1252.6575293030387,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 14.597192105972155,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 67.53848419643403,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 22.641489245539844,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 111.2657614447462,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Martin Bednář",
            "username": "xxBedy",
            "email": "martin.bednar@streamrune.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "ddee689ab7b7ade1a10267ec0dddcd59b5c70568",
          "message": "fix(retention): stop a retention delete between batches when its sweeper closes (#180)\n\n## Summary\n\nA retention sweeper stops its sweep loop when `close()` releases its thread, even when the store cleared the interrupt flag (Agroal on a virtual thread catches the interrupt while it waits for a connection, retries, and clears the flag). A batched delete that is already running inside the store has no way to see that stop, so it runs to the end. `close()` then waits up to 30 s for a long purge, or gives up and leaves it running.\n\nThis PR adds a stop signal to the store SPI. Every batched retention delete consults it between batches:\n\n- **`org.streamrune.core.StopSignal`** is a polled functional interface with a `NEVER` constant. The store consults it before every batch, the first one included. Once it answers `true`, no further batch starts, and the call returns the rows that committed batches deleted.\n- **SPI (pre-1.0, no shims):** these methods take `(Instant cutoff, StopSignal stop)`:\n  - `CommandInbox.deleteProcessedBefore`\n  - `DeadLetterQueue.deleteOlderThan`\n  - `OutboxStore.deleteDelivered` and `OutboxStore.deleteSkipped`\n  - `SagaDeadLetterStore.deleteOlderThan`\n\n  The ports document the null rules: a null `stop` is an `IllegalArgumentException`, refused before any I/O.\n- **Backends:**\n  - PostgreSQL and SQLite run their batches through one shared loop, `org.streamrune.runtime.jdbc.RetentionBatches` (`@Internal`). The loop keeps the existing termination: it ends on an empty batch, not on a short one. Each backend keeps only its own statement and transaction per batch.\n  - The test kit's in-memory stores delete in batches of 1000 through the same loop. Their CHM-backed stores remove an entry only while it is still the value they judged, like the database's re-check.\n  - The forwarding and fault-injection doubles forward the signal.\n- **Sweepers:**\n  - `RetentionSweepLoop` hands each sweep a signal bound to its sweep thread: `!isRunningOn(self)`, where `isRunningOn(t)` is `thread == t && !t.isInterrupted()`. It turns `true` once `close()` clears the thread field, once a restart replaces it, or once the thread is interrupted, whoever reads it.\n  - All four sweepers (inbox, command DLQ, outbox, saga DLQ) pass the signal to the store.\n  - A stop during the outbox's DELIVERED sweep skips its SKIPPED sweep.\n  - A stopped purge still records its committed rows in the metrics and logs `… before the sweeper stopped`.\n\n## Crash points and convergence\n\nThe deletes are driven by a predicate (cutoff plus the shield or status filters), with no stored cursor. Each batch is one statement in its own transaction.\n\n| Point | State left | Next run |\n|---|---|---|\n| Stop before the first batch | nothing deleted | deletes everything eligible |\n| Crash or stop inside a batch, before its commit | that batch rolled back; earlier batches committed | re-selects the remaining eligible rows |\n| Stop between two batches | only whole committed batches deleted | continues with the rest |\n| A later batch fails | earlier batches committed, failure propagates (wrapped `EventStoreException`) | the sweeper retries with backoff and converges |\n| Return before the metric is recorded | rows deleted, metric missed | rows gone, nothing to redo |\n| Stop between the outbox's DELIVERED and SKIPPED sweeps | DELIVERED batches committed, SKIPPED untouched | runs both |\n| `close()` join times out | the sweep may still finish its batch | the leftover sweep reads the signal as stopped, even after a restart, and starts no other batch |\n\n## Tests\n\n- **Contract suites** (`CommandInboxContract`, `DeadLetterQueueContract`, `OutboxStoreContract`, `SagaDeadLetterStoreContract`) run on PostgreSQL, SQLite (file and pool) and in-memory. Per store, they check:\n  - a stop already requested starts no batch;\n  - a stop that arrives during a batch deletes exactly one whole batch, and the next call deletes the rest;\n  - a null stop and a null cutoff are refused.\n\n  A new hook, `retentionDeleteBatchSize()` (default 1000), sets how many rows those cases seed. The PostgreSQL and SQLite suites lower it to 3 through a package-private test knob on each store, so the stop cases stay cheap.\n- `RetentionBatchesTest` covers the loop: drain, a short batch does not end it, stop before and between batches, null stop, failure propagation.\n- `RetentionSweepLoopTest` covers the signal:\n  - it stays `false` while the sweeper runs;\n  - it turns `true` on close, even when the sweep clears its interrupt;\n  - it reads `true` on a kept interrupt;\n  - it is bound to its sweep thread, whoever reads it;\n  - a sweep left behind by a timed-out close stops after a restart.\n- `RetentionSweeperCloseTest` closes each sweeper (outbox DELIVERED and SKIPPED-only included) while an endless purge, which swallows interrupts, is in its second batch. It checks that `close()` returns once that batch ends and that no third batch starts. The test is gated on latches and has no wall-clock bound.\n- Further tests:\n  - PostgreSQL batch-failure wrapping;\n  - eager null-cutoff checks;\n  - the in-memory re-check;\n  - the outbox sweeper skipping SKIPPED after a stop;\n  - `StopSignal.NEVER`.\n\n## Docs\n\n- Javadoc on the ports, `StopSignal`, the stores and the sweepers.\n- `CHANGELOG.md`.\n- Guides: idempotency, outbox, production, sqlite, testing.\n- `AGENTS.md` (twin-backend list).\n- API dumps for core, postgres, sqlite and test.\n\n## Verification\n\n- `./gradlew build`: green, every test suite and the coverage gates.\n- A code review found nothing Critical. Every finding, including the minor ones, is fixed in this branch.\n\n\n\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-29T09:05:03Z",
          "url": "https://github.com/StreamRune/streamrune/commit/ddee689ab7b7ade1a10267ec0dddcd59b5c70568"
        },
        "date": 1795943846985,
        "tool": "jmh",
        "benches": [
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"0\"} )",
            "value": 141.55119722293173,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 214.02016681519348,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 219.26072096034778,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapPublishedEvent",
            "value": 0.23969542833106444,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"10\"} )",
            "value": 23.27959271677991,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"100\"} )",
            "value": 217.29758284741402,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.commandBusThroughput",
            "value": 13.318416773066721,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"1\"} )",
            "value": 11.724254842555874,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"10\"} )",
            "value": 43.5306633282837,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"100\"} )",
            "value": 368.5501083215546,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"1\"} )",
            "value": 1.348083903546849,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"10\"} )",
            "value": 12.079608724937284,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"100\"} )",
            "value": 116.5181169686985,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"1\"} )",
            "value": 6.484158734455425,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"10\"} )",
            "value": 6.634706182933948,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"100\"} )",
            "value": 6.815824815178781,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"NOOP\"} )",
            "value": 13.35884581732372,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_OFF\"} )",
            "value": 15.747122254435666,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_ON\"} )",
            "value": 16.588583121321044,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"1\"} )",
            "value": 1303.1914040729719,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"10\"} )",
            "value": 1897.5234496959777,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"1\"} )",
            "value": 1189.2745838698895,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"10\"} )",
            "value": 1699.0465090621133,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"10\"} )",
            "value": 382.0897126585457,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"100\"} )",
            "value": 787.8404874336396,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 855.5807884582844,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 874.5152380305256,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 12.14771533557976,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 57.43982790540459,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 17.64577866068738,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 86.31204201033724,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Martin Bednář",
            "username": "xxBedy",
            "email": "martin.bednar@streamrune.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "2d564333aa456dc18e401aca794350d7d3ff24cd",
          "message": "fix(crypto): a metrics failure never changes a crypto outcome (#193)\n\nThe crypto engines and CryptoShreddingModule recorded their samples\nstraight into the StreamRuneMetrics they were handed. A metrics\nimplementation or registry that throws turned a decryption that\nrecovered on its retry into a failure, replaced the transient failure\nof an encryption self-check with the metrics exception, and stopped the\nredaction of a forgotten subject's field and the systemic key-store\nalarm.\n\nThey record through CryptoMetricsGuard, the crypto module's copy of\nthe runtime's metrics rule (crypto-api depends on the core alone):\nanything a sample throws is caught and logged at WARN, the first at once\nand then at most once per five minutes, except a VirtualMachineError,\nwhich propagates carrying the failure the operation is already throwing.\nAn InterruptedException the metrics let out restores the interrupt.\n\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-11-30T05:26:42Z",
          "url": "https://github.com/StreamRune/streamrune/commit/2d564333aa456dc18e401aca794350d7d3ff24cd"
        },
        "date": 1796034641110,
        "tool": "jmh",
        "benches": [
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"0\"} )",
            "value": 167.35718502162666,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 242.6913144751677,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 244.79932891380577,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapPublishedEvent",
            "value": 0.26868646162936505,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"10\"} )",
            "value": 28.2705285918096,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"100\"} )",
            "value": 249.4890229486959,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.commandBusThroughput",
            "value": 18.23288757126795,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"1\"} )",
            "value": 16.383605938824406,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"10\"} )",
            "value": 58.46767670547759,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"100\"} )",
            "value": 407.62205987045803,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"1\"} )",
            "value": 1.4720764436794274,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"10\"} )",
            "value": 13.695897395665167,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"100\"} )",
            "value": 136.23124031594085,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"1\"} )",
            "value": 7.475410229986744,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"10\"} )",
            "value": 7.6437716786475365,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"100\"} )",
            "value": 7.848705811633517,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"NOOP\"} )",
            "value": 18.14566498473027,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_OFF\"} )",
            "value": 21.321069984731754,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_ON\"} )",
            "value": 22.38720788124713,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"synchronousCommit\":\"on\"} )",
            "value": 1073.8710988677299,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"synchronousCommit\":\"on\"} )",
            "value": 1364.969553432477,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendWrites\":\"all\",\"batchSize\":\"1\",\"synchronousCommit\":\"on\"} )",
            "value": 1870.0323185094833,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendWrites\":\"all\",\"batchSize\":\"10\",\"synchronousCommit\":\"on\"} )",
            "value": 3229.3062312261877,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"synchronousCommit\":\"on\"} )",
            "value": 3076.15195495672,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"synchronousCommit\":\"on\"} )",
            "value": 4386.365474510027,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendWrites\":\"all\",\"batchSize\":\"1\",\"synchronousCommit\":\"on\"} )",
            "value": 5635.014163617918,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendWrites\":\"all\",\"batchSize\":\"10\",\"synchronousCommit\":\"on\"} )",
            "value": 12137.233842017386,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"1\"} )",
            "value": 1075.0649638355073,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"10\"} )",
            "value": 1356.8989135152287,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"1\"} )",
            "value": 1049.202499006388,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"10\"} )",
            "value": 1284.6196995889804,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"10\"} )",
            "value": 396.86838987882294,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"100\"} )",
            "value": 893.4930462165563,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 962.2210705433497,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 976.9176080114032,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 8.635793148597191,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 38.67944783781771,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 13.896047181901455,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 68.4222038398133,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Martin Bednář",
            "username": "xxBedy",
            "email": "martin.bednar@streamrune.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "a9004a6d1d6fdf4cf1aafaa755f2127cf09048d9",
          "message": "fix: one limit rule and one failure type across the saga and compliance stores; tighter contracts (#203)\n\n* test: tighten the dead-letter, forgotten-subject, projection and audit contracts\n\nA rejected cross-key republish leaves the stored entry and its key unchanged; the projection dead-letter lists are immutable; the concurrent-erasure case is named for what it asserts; the non-ASCII projection case uses values that differ from the ids; a duplicate eventId batch leaves an earlier batch intact.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix: refuse a non-positive saga query limit on every store, and pin the saga concurrency promises\n\nfindTimedOut, findByStatus, findCompensating and the saga dead-letter findAll refuse a limit that is not positive with IllegalArgumentException before any I/O, on the in-memory, PostgreSQL and SQLite stores. PostgreSQL answered zero with an empty list and a negative limit with a storage failure; SQLite answered zero with an empty list. SagaStoreContract pins the limit rule and the one-winner outcome of concurrent claims and creates of one saga; SagaDeadLetterStoreContract pins that concurrent holds of one event write it once. The SQLite-only copies of two concurrency cases are dropped.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix: report a compliance report failure as an EventStoreException on PostgreSQL\n\nPostgresComplianceReportQuery threw a bare RuntimeException where the SQLite query throws EventStoreException. ComplianceReportQuery documents the failure type, and the PostgreSQL test pins it. SqliteEventAuditStore wraps a RuntimeException of the in-transaction save as its PostgreSQL twin does.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix: refuse a non-positive limit in the default findCompensating too\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n---------\n\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-01T05:10:42Z",
          "url": "https://github.com/StreamRune/streamrune/commit/a9004a6d1d6fdf4cf1aafaa755f2127cf09048d9"
        },
        "date": 1796148308387,
        "tool": "jmh",
        "benches": [
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"0\"} )",
            "value": 142.29316247962578,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 212.53629418584728,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 215.80631635350514,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapPublishedEvent",
            "value": 0.23870087065372453,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"10\"} )",
            "value": 23.62677414608343,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"100\"} )",
            "value": 212.36542867900047,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.commandBusThroughput",
            "value": 13.397781824895395,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"1\"} )",
            "value": 11.863381005464733,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"10\"} )",
            "value": 42.95445269952493,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"100\"} )",
            "value": 373.12356748813204,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"1\"} )",
            "value": 1.3438591390637902,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"10\"} )",
            "value": 12.086028505029267,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"100\"} )",
            "value": 115.73592307282497,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"1\"} )",
            "value": 6.57361189086744,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"10\"} )",
            "value": 6.574603629463056,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"100\"} )",
            "value": 6.724380060345905,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"NOOP\"} )",
            "value": 13.370850041820697,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_OFF\"} )",
            "value": 16.01258702454969,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_ON\"} )",
            "value": 16.34315554809951,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"synchronousCommit\":\"on\"} )",
            "value": 1645.946619394989,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"synchronousCommit\":\"on\"} )",
            "value": 2925.595726662154,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendWrites\":\"all\",\"batchSize\":\"1\",\"synchronousCommit\":\"on\"} )",
            "value": 4580.982614217051,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendWrites\":\"all\",\"batchSize\":\"10\",\"synchronousCommit\":\"on\"} )",
            "value": 4653.170791102254,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"synchronousCommit\":\"on\"} )",
            "value": 3565.315684099922,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"synchronousCommit\":\"on\"} )",
            "value": 5954.770249731988,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendWrites\":\"all\",\"batchSize\":\"1\",\"synchronousCommit\":\"on\"} )",
            "value": 6595.068473245015,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendWrites\":\"all\",\"batchSize\":\"10\",\"synchronousCommit\":\"on\"} )",
            "value": 17010.00359137104,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"1\"} )",
            "value": 1460.1646353141953,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"10\"} )",
            "value": 2947.0674954647943,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"1\"} )",
            "value": 1495.6733040538293,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"10\"} )",
            "value": 2037.909238209421,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"10\"} )",
            "value": 394.2409117633616,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"100\"} )",
            "value": 785.2184170780882,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 865.2748024455198,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 868.8098230055612,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 12.147759870016172,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 56.70786558670426,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 17.714732617263923,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 86.95756016607916,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Martin Bednář",
            "username": "xxBedy",
            "email": "martin.bednar@streamrune.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "0b18c5af46ee888dae56b9e2c46820ca2ed141cb",
          "message": "feat(postgres)!: derive replayed offsets from the stream instead of storing them in the inbox (#206)\n\nA keyed append on PostgreSQL writes its inbox row once. The row keeps the\nnumber of events the command appended (event_count, in place of\nglobal_offsets), and PostgresCommandInbox.find reads their offsets from\nevent_stream in one statement. It refuses a row whose events the stream\ndoes not hold.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>",
          "timestamp": "2026-12-02T22:55:44Z",
          "url": "https://github.com/StreamRune/streamrune/commit/0b18c5af46ee888dae56b9e2c46820ca2ed141cb"
        },
        "date": 1796253638222,
        "tool": "jmh",
        "benches": [
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"0\"} )",
            "value": 189.21119629536759,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 271.4470013064117,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 274.86291276773164,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapPublishedEvent",
            "value": 0.3223856379334266,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"10\"} )",
            "value": 31.659086946860594,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"100\"} )",
            "value": 295.52972150977,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.commandBusThroughput",
            "value": 16.75096247002549,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"1\"} )",
            "value": 14.70702767517927,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"10\"} )",
            "value": 55.70084248426853,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"100\"} )",
            "value": 375.0256110936946,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"1\"} )",
            "value": 1.7454217394278746,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"10\"} )",
            "value": 15.401212412971976,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"100\"} )",
            "value": 149.77053850846195,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"1\"} )",
            "value": 8.378184192307618,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"10\"} )",
            "value": 8.767199998438008,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"100\"} )",
            "value": 8.739244779763732,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"NOOP\"} )",
            "value": 16.619111414770565,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_OFF\"} )",
            "value": 20.902001031325426,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_ON\"} )",
            "value": 21.46282488225496,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"synchronousCommit\":\"on\"} )",
            "value": 1239.0597801739973,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"synchronousCommit\":\"on\"} )",
            "value": 1572.6407819471744,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendWrites\":\"all\",\"batchSize\":\"1\",\"synchronousCommit\":\"on\"} )",
            "value": 1974.7835107566825,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendWrites\":\"all\",\"batchSize\":\"10\",\"synchronousCommit\":\"on\"} )",
            "value": 3662.0524875022224,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"synchronousCommit\":\"on\"} )",
            "value": 3573.6135444921615,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"synchronousCommit\":\"on\"} )",
            "value": 5034.415750522774,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendWrites\":\"all\",\"batchSize\":\"1\",\"synchronousCommit\":\"on\"} )",
            "value": 5895.879468656151,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendWrites\":\"all\",\"batchSize\":\"10\",\"synchronousCommit\":\"on\"} )",
            "value": 14564.026428791098,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"1\"} )",
            "value": 1273.4260126508823,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"10\"} )",
            "value": 1595.422699088287,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"1\"} )",
            "value": 1275.1906892230954,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"10\"} )",
            "value": 1545.988671830173,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"10\"} )",
            "value": 616.0075253448268,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"100\"} )",
            "value": 1174.7433405476836,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 1268.1184477986621,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 1322.569843757658,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 14.483667785869292,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 67.32906044919244,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 22.714134054075927,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 111.90193608221603,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Martin Bednář",
            "username": "xxBedy",
            "email": "martin.bednar@streamrune.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "6b5f1e98a09de9388e738078aeac3a27042f3a03",
          "message": "fix(micronaut): keep personal data out of the log when an object cannot be written (#214)\n\n* fix(gdpr): let a controller return a ForgetResult\n\nMicronaut Serde has the introspections of ForgetResult and PurgeOutcome, so\na controller answers with the result instead of 500 after the erasure. The\ntoString() of a result shows the hash of the subject id, and the toString()\nof an outcome leaves out the failure's message: both end up in logs, which\nno erasure reaches. A shared sample checks the JSON over HTTP on Spring\nBoot, Quarkus and Micronaut.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(micronaut): keep an SSE event the mapper cannot write out of the log\n\nThe SSE controller writes the decrypted event with the application's\nJsonMapper itself. Micronaut logs an object it cannot write with its\ntoString(), and a log is beyond crypto-shredding. A failure ends the stream\nthrough the publisher's eviction; the log names the event type and the\nexception class, never a message or a cause, which can quote the event. The\nbytes of every other event are the same.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(core): keep payloads out of the toString() of stored records\n\nOutboxEntry and the dead-letter records identify the message and leave out\nthe payload, the error text, the user, the idempotency key and the skip\ntext. The rows of events, snapshots and sagas leave out their JSON.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* docs: state what an unserializable object leaves in the log\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(gdpr): import ForgetResult into Micronaut Serde\n\nGdprResultSerde imports ForgetResult and PurgeOutcome beside SubjectExport,\nso a controller answers with the result instead of 500 after the erasure. A\nshared sample checks the JSON over HTTP on Spring Boot, Quarkus and\nMicronaut.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(micronaut): write an SSE event in the context of its request\n\nA Serializer that reads the current request finds the request that opened\nthe stream, so the bytes are the ones Micronaut writes. An AssertionError of\nan accessor or a serializer ends the stream like an exception, with its\nmessage in no log. A failed stream has one WARN of the framework: the\ncontroller ends the stream itself, its exception has no stack trace, and the\nadvice about @Serdeable is given only for a type Serde does not know. A\nmissing JsonMapper is refused.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(native): register ForgetResult for reflection\n\nA controller may return it, and a native image can write it only when it and\nPurgeOutcome are registered. The shared parity test demands every public\nrecord of the GDPR package from Spring, Quarkus and Micronaut.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(core): keep error texts out of the toString() of stored records\n\nSagaDeadLetterEntry, ProjectionDeadLetterEntry and AuditEntry leave out the\nmessage of the failure, which can quote personal data, as DeadLetterEntry\ndoes. The stored saga row is sanitized like the rows beside it.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(crypto): keep the Vault token out of the rendered configuration\n\nThe toString() of the Vault properties of Spring and Micronaut shows whether\na token is set, never the token. A test holds Quarkus to the same.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n* fix(micronaut): name the stream and event of a failed SSE encode\n\nThe WARN names the stream and the global offset beside the type and the\nfailure. A client that leaves while its event is encoded is no failure of\nthe event and is not logged. The request's context is propagated by a call,\nwhich Micronaut's scoped-value mode supports. The Javadoc says what stays\nwith a client that reads nothing. The scan of the GDPR result types is\nprivate.\n\nCo-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\n\n---------\n\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-04T00:26:56Z",
          "url": "https://github.com/StreamRune/streamrune/commit/6b5f1e98a09de9388e738078aeac3a27042f3a03"
        },
        "date": 1796351712212,
        "tool": "jmh",
        "benches": [
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"0\"} )",
            "value": 140.9543209063039,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 215.04912980394352,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 219.29889102416328,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapPublishedEvent",
            "value": 0.24134454746929643,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"10\"} )",
            "value": 23.194513597649404,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"100\"} )",
            "value": 217.6046277929916,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.commandBusThroughput",
            "value": 13.345067655997786,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"1\"} )",
            "value": 11.870064540095864,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"10\"} )",
            "value": 43.19758019616609,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"100\"} )",
            "value": 362.8755754945099,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"1\"} )",
            "value": 1.3459854196185037,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"10\"} )",
            "value": 12.090893704121532,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"100\"} )",
            "value": 120.72462174625655,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"1\"} )",
            "value": 6.558442002079789,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"10\"} )",
            "value": 6.589692414813063,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"100\"} )",
            "value": 6.768909091778326,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"NOOP\"} )",
            "value": 13.37779052315702,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_OFF\"} )",
            "value": 15.942451914042184,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_ON\"} )",
            "value": 16.461610435302074,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"synchronousCommit\":\"on\"} )",
            "value": 974.2488705437429,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"synchronousCommit\":\"on\"} )",
            "value": 1334.4123994120534,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendWrites\":\"all\",\"batchSize\":\"1\",\"synchronousCommit\":\"on\"} )",
            "value": 1530.599517930254,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendWrites\":\"all\",\"batchSize\":\"10\",\"synchronousCommit\":\"on\"} )",
            "value": 3070.474261926439,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"synchronousCommit\":\"on\"} )",
            "value": 3079.655980219708,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"synchronousCommit\":\"on\"} )",
            "value": 4562.3419748351025,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendWrites\":\"all\",\"batchSize\":\"1\",\"synchronousCommit\":\"on\"} )",
            "value": 4673.381488042321,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendWrites\":\"all\",\"batchSize\":\"10\",\"synchronousCommit\":\"on\"} )",
            "value": 17768.384263492884,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"1\"} )",
            "value": 908.3692919514622,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"10\"} )",
            "value": 1240.8996619118707,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"1\"} )",
            "value": 898.8394415777799,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"10\"} )",
            "value": 1160.661162560177,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"10\"} )",
            "value": 406.57158485158243,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"100\"} )",
            "value": 819.7098061853114,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 858.834504877904,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 878.8727219369812,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 12.102120268347637,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 56.82327122842082,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 17.582462269044107,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 86.4954453231588,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Martin Bednář",
            "username": "xxBedy",
            "email": "martin.bednar@streamrune.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "26be0acc228d46d27ab311b147e83e7a7f89ed6c",
          "message": "bench(postgres): measure the single-flight append (#217)\n\nThe contention benchmark sets the store's limit of appends in flight (`maxConcurrentAppends`, pinned to the store's default) and sizes its pool for that limit plus one, so the coalesced notification never waits for a connection. The smoke test pins the parameter, the pool size for limits 1, 2, 4 and 8, and that the store receives the limit. The README, the benchmark's javadoc and the guide say when the counter row sets the append rate and when the limit does, and how the probes tell the two apart.\n\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-05T02:47:39Z",
          "url": "https://github.com/StreamRune/streamrune/commit/26be0acc228d46d27ab311b147e83e7a7f89ed6c"
        },
        "date": 1796464059564,
        "tool": "jmh",
        "benches": [
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"0\"} )",
            "value": 112.5701974317426,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 177.96527475557176,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 177.9845988198397,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapPublishedEvent",
            "value": 0.1948429855459391,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"10\"} )",
            "value": 19.117185845502007,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"100\"} )",
            "value": 174.2716065409545,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.commandBusThroughput",
            "value": 12.470569091568986,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"1\"} )",
            "value": 10.643678292994746,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"10\"} )",
            "value": 40.20088965827567,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"100\"} )",
            "value": 350.12540050860787,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"1\"} )",
            "value": 1.0819846809659557,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"10\"} )",
            "value": 9.273950125482433,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"100\"} )",
            "value": 83.67092889192449,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"1\"} )",
            "value": 4.939005371122442,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"10\"} )",
            "value": 5.269140737805227,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"100\"} )",
            "value": 5.143592986117691,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"NOOP\"} )",
            "value": 12.147523583837545,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_OFF\"} )",
            "value": 15.10440241203705,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_ON\"} )",
            "value": 15.693594887762501,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1569.968875158458,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1769.655754078861,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendWrites\":\"all\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 2080.406717078552,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendWrites\":\"all\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 2758.1100399119487,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 3129.1386672821673,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 4497.30844397125,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendWrites\":\"all\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 5251.775394208585,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendWrites\":\"all\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 8841.801997377097,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"1\"} )",
            "value": 1646.0915330240136,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"10\"} )",
            "value": 2042.830211962387,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"1\"} )",
            "value": 1551.2723482279196,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"10\"} )",
            "value": 1710.102427477721,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"10\"} )",
            "value": 1732.516570786532,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"100\"} )",
            "value": 2036.8694950548932,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 2462.55995289524,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 2507.4564658308022,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 11.047049726716015,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 51.1789350686042,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 15.614037778825779,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 78.7115888664051,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Martin Bednář",
            "username": "xxBedy",
            "email": "martin.bednar@streamrune.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "eaa951c4c2495623a3c6fc3483cebc11b00f3346",
          "message": "refactor(postgres): the append path behind an interface (#221)\n\nThe PostgreSQL event store's append now goes through a package-private\nAppendPath. The single-flight append, with its permits, its flight cache\nand its transaction rules, moves unchanged into SingleFlightPath, so a\nsecond append path can be added beside it. Behaviour, messages and the\npublic API are unchanged.\n\nAppendPath.fly documents the contract every path keeps. The failure\nmapping of an append moves to PostgresAppendFailures.ofAppend, and the\nversion-conflict exception gets its own factory, versionConflict.\n\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-05T23:37:28Z",
          "url": "https://github.com/StreamRune/streamrune/commit/eaa951c4c2495623a3c6fc3483cebc11b00f3346"
        },
        "date": 1796549193467,
        "tool": "jmh",
        "benches": [
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"0\"} )",
            "value": 97.69551749103053,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 162.55545700791532,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 158.72075543097154,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapPublishedEvent",
            "value": 0.17182219978820754,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"10\"} )",
            "value": 19.144612202351837,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"100\"} )",
            "value": 156.30520562606395,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.commandBusThroughput",
            "value": 11.3286124602412,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"1\"} )",
            "value": 9.869493775847307,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"10\"} )",
            "value": 57.867951100235,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"100\"} )",
            "value": 326.8517777092777,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"1\"} )",
            "value": 0.9344464051457507,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"10\"} )",
            "value": 8.086656410152052,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"100\"} )",
            "value": 78.95655781123553,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"1\"} )",
            "value": 4.3609172856663765,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"10\"} )",
            "value": 4.858922583635413,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"100\"} )",
            "value": 4.529731279487421,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"NOOP\"} )",
            "value": 11.080605910044223,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_OFF\"} )",
            "value": 12.931926305467215,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_ON\"} )",
            "value": 13.510400950357555,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 420.05733765005397,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 553.9166416233301,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendWrites\":\"all\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 736.8381800930464,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendWrites\":\"all\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1247.3040196713362,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1465.8350194107036,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1945.6417508618902,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendWrites\":\"all\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 2575.320148497259,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendWrites\":\"all\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 4036.0264397700093,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"1\"} )",
            "value": 438.91329082606825,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"10\"} )",
            "value": 529.3771864677431,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"1\"} )",
            "value": 429.83139307764685,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"10\"} )",
            "value": 508.45784607276147,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"10\"} )",
            "value": 262.8889546216539,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"100\"} )",
            "value": 534.4776171960322,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 584.933509448249,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 588.2697351247243,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 9.881409172566956,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 46.88937804271018,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 14.32418202013998,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 70.01437881237186,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Martin Bednář",
            "username": "xxBedy",
            "email": "martin.bednar@streamrune.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "88f941f445ca5095d572c262e04847c0a309ea96",
          "message": "ci(dependabot): Agroal follows the version Quarkus ships (#227)\n\nDependabot ignores io.agroal:*. streamrune-quarkus compiles against\nAgroal's API only and runs on the Agroal the application's Quarkus ships\n(3.2.1 in Quarkus 3.40 and 4.0), so the catalog version follows Quarkus\nand is raised by hand with it.\n\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-07T09:51:48Z",
          "url": "https://github.com/StreamRune/streamrune/commit/88f941f445ca5095d572c262e04847c0a309ea96"
        },
        "date": 1796639422359,
        "tool": "jmh",
        "benches": [
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"0\"} )",
            "value": 114.314017886231,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 162.88574678181453,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 168.42842361831148,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapPublishedEvent",
            "value": 0.2078125852196783,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"10\"} )",
            "value": 19.704543057974913,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"100\"} )",
            "value": 173.43147434879336,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.commandBusThroughput",
            "value": 16.122116944539773,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"1\"} )",
            "value": 15.001471321253039,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"10\"} )",
            "value": 53.529462854750705,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"100\"} )",
            "value": 368.7683566541858,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"1\"} )",
            "value": 1.020893151088584,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"10\"} )",
            "value": 9.288231184448513,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"100\"} )",
            "value": 91.58485743575253,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"1\"} )",
            "value": 5.012395087119551,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"10\"} )",
            "value": 5.1810097704556854,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"100\"} )",
            "value": 5.397004089715608,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"NOOP\"} )",
            "value": 16.156206097660704,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_OFF\"} )",
            "value": 18.236154215937653,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_ON\"} )",
            "value": 18.734399801280087,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 322.88241921837954,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 449.99319690338524,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 643.8370743632101,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1079.7236762538662,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1159.9776459007148,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1689.378440690798,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 2189.335687323686,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 3776.3542001916517,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"1\"} )",
            "value": 324.34303455025184,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"10\"} )",
            "value": 449.0100416292239,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"1\"} )",
            "value": 314.10224063332373,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"10\"} )",
            "value": 443.5820759391486,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"10\"} )",
            "value": 262.69967418011845,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"100\"} )",
            "value": 568.4892160647804,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 611.6922306847194,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 622.3987686269619,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 6.112688755567399,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 27.379662215182513,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 10.05765549834241,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 48.92304647512931,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Martin Bednář",
            "username": "xxBedy",
            "email": "martin.bednar@streamrune.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "042712bb6951e19b934b2127a93b4bff18e1124e",
          "message": "ci(release): sign in the release environment with a signing subkey (#232)\n\nThe jobs that hold the signing key (verify, rehearse-signing, publish) run\nin the environment `release`, which keeps SIGNING_KEY and SIGNING_PASSWORD,\nadmits a job only from main and waits for a required reviewer. The\nMAVEN_CENTRAL_* secrets stay repository secrets, as Publish Snapshot reads\nthem too.\n\nThe build takes SIGNING_KEY_ID, the last eight hex digits of the signing\nsubkey's fingerprint. An export of a subkey alone carries the primary key\nas a stub without its secret; without the id the signing plugin picks the\nstub and signing fails. verify names missing signing secrets as secrets of\nthe environment and refuses an id that is not eight hex digits. The header\nsays what a dry run cannot show (whether the Portal accepts a subkey's\nsignatures) and how to recover.\n\nWorkflowSupplyChainTest refuses a job that holds the signing key outside\nthe environment `release`, and a signing secret spelled another way or on\na line outside the jobs its parser finds.\n\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-07T17:35:35Z",
          "url": "https://github.com/StreamRune/streamrune/commit/042712bb6951e19b934b2127a93b4bff18e1124e"
        },
        "date": 1796732484406,
        "tool": "jmh",
        "benches": [
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"0\"} )",
            "value": 146.11961719845354,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 209.55710152794353,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 216.98868737730467,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapPublishedEvent",
            "value": 0.23742427124445142,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"10\"} )",
            "value": 23.768937676540485,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"100\"} )",
            "value": 212.14503737702285,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.commandBusThroughput",
            "value": 13.312121793585098,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"1\"} )",
            "value": 11.725794684558165,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"10\"} )",
            "value": 42.81486995675772,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"100\"} )",
            "value": 356.71274169327336,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"1\"} )",
            "value": 1.3496674105634567,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"10\"} )",
            "value": 11.847712669275058,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"100\"} )",
            "value": 117.27262337523264,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"1\"} )",
            "value": 6.472739706943001,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"10\"} )",
            "value": 6.584022760349077,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"100\"} )",
            "value": 6.722620991081283,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"NOOP\"} )",
            "value": 13.374672719549531,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_OFF\"} )",
            "value": 15.97216880140293,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_ON\"} )",
            "value": 16.340707448010324,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 776.9519814909356,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1301.4134581203004,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1200.908772884571,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 2715.192223472953,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 3274.3564828001086,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 3765.060457727738,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 4554.01587712054,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 8159.990455557598,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"1\"} )",
            "value": 789.2696063532865,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"10\"} )",
            "value": 793.0840263628871,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"1\"} )",
            "value": 701.6835320927255,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"10\"} )",
            "value": 841.225699740153,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"10\"} )",
            "value": 393.9725114154176,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"100\"} )",
            "value": 792.2335792495297,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 844.1560162894002,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 859.1391917458619,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 12.083966881027887,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 57.28216180572306,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 17.4360826603154,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 86.68706873485841,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Martin Bednář",
            "username": "xxBedy",
            "email": "martin.bednar@streamrune.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "d0ac68ff745c757d8b3e9bd83e6aafaf79dda1e5",
          "message": "fix(store): refuse values no backend can store as invalid input (#239)\n\nA U+0000, a number PostgreSQL numeric/jsonb cannot hold, or a number the\nstore would not read back as written is refused as invalid input\n(UnstorableValueException, an IllegalArgumentException) before anything is\nwritten, with one rule set for PostgreSQL, SQLite, the in-memory store,\noutbox entries, snapshots, the dead-letter path and the SQLite read model.\n@Encrypted plaintext is checked before encryption, so a refused append\ncreates no subject key. Refusal messages carry no client data.\n\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-09T12:48:52Z",
          "url": "https://github.com/StreamRune/streamrune/commit/d0ac68ff745c757d8b3e9bd83e6aafaf79dda1e5"
        },
        "date": 1796823153278,
        "tool": "jmh",
        "benches": [
          {
            "name": "org.streamrune.runtime.AppendValueRulesBenchmark.serializeChecked",
            "value": 2.608176440303556,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.AppendValueRulesBenchmark.serializeOnly",
            "value": 1.982958996488542,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"0\"} )",
            "value": 181.265406473844,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 269.5093534246796,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 273.5361892550999,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapPublishedEvent",
            "value": 0.3122439190113565,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"10\"} )",
            "value": 29.034867267226964,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"100\"} )",
            "value": 279.3870909258821,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.commandBusThroughput",
            "value": 15.007590164739966,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"1\"} )",
            "value": 12.986071687816485,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"10\"} )",
            "value": 50.2370030817546,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"100\"} )",
            "value": 387.6670566197298,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"1\"} )",
            "value": 1.6586193623124914,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"10\"} )",
            "value": 14.930393720051637,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"100\"} )",
            "value": 153.6204143147841,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"1\"} )",
            "value": 8.302015902267588,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"10\"} )",
            "value": 8.226771152370976,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"100\"} )",
            "value": 8.375058309067413,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"NOOP\"} )",
            "value": 15.184801475047482,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_OFF\"} )",
            "value": 19.72608513780419,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_ON\"} )",
            "value": 21.17749877010573,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 705.4030106754384,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 855.3930151273355,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1203.1157620330382,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1925.781089448887,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 2235.501646979857,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 2889.484057349868,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 4113.871713359684,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 6684.98429338462,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"1\"} )",
            "value": 702.2920158760996,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"10\"} )",
            "value": 856.7501705377684,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"1\"} )",
            "value": 712.9568471514725,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"10\"} )",
            "value": 815.2138187438669,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"10\"} )",
            "value": 508.9255634703518,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"100\"} )",
            "value": 1030.3514188617512,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 1115.1958114725599,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 1131.8947237368825,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 15.726202847278255,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 75.03392071471403,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 23.112799882955088,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 112.92461213356253,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Martin Bednář",
            "username": "xxBedy",
            "email": "martin.bednar@streamrune.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "6524a7e9312dd438899bac3c130aa421c914e84f",
          "message": "docs: public text states what is; the ratchet catches change narration (#244)\n\nGuides, READMEs, the CHANGELOG and javadoc state how the code behaves:\nStoreBusyException names the PostgreSQL append's waits, the outbox guide\ngives the current drain rule, the SQLite text matches the backend, and the\nrequirements say which library versions a Spring Boot BOM decides and how\nto pin the framework's. The public-text ratchet fails the build on change\nnarration (\"is now\", \"no longer\", \"previously\", \"used to\", ...) and on\n\"Defect N\" labels.\n\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\nCo-authored-by: Claude Sonnet 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-09T18:45:46Z",
          "url": "https://github.com/StreamRune/streamrune/commit/6524a7e9312dd438899bac3c130aa421c914e84f"
        },
        "date": 1796918333084,
        "tool": "jmh",
        "benches": [
          {
            "name": "org.streamrune.runtime.AppendValueRulesBenchmark.serializeChecked",
            "value": 2.0032247839618362,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.AppendValueRulesBenchmark.serializeOnly",
            "value": 1.5067055549775077,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"0\"} )",
            "value": 142.81937966157625,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 205.582847539672,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 212.62454651795937,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapPublishedEvent",
            "value": 0.24003471058069178,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"10\"} )",
            "value": 23.090697985429326,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"100\"} )",
            "value": 209.6833702853492,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.commandBusThroughput",
            "value": 13.701200082251813,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"1\"} )",
            "value": 12.142073691598736,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"10\"} )",
            "value": 44.88288596315094,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"100\"} )",
            "value": 369.28881682623614,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"1\"} )",
            "value": 1.3078405809125546,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"10\"} )",
            "value": 11.390660741324925,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"100\"} )",
            "value": 118.18540771615986,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"1\"} )",
            "value": 6.526185978786609,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"10\"} )",
            "value": 6.444852435918807,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"100\"} )",
            "value": 6.467891301457629,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"NOOP\"} )",
            "value": 13.662464983514218,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_OFF\"} )",
            "value": 16.18339964027691,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_ON\"} )",
            "value": 17.00017236668976,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 700.9707270707905,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 877.974797122925,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1351.7699380809627,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 2167.8923095637024,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 2297.4441558525627,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 5650.069032568927,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 5965.329092809583,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 7530.780046997761,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"1\"} )",
            "value": 784.7126458192475,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"10\"} )",
            "value": 984.4127032653048,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"1\"} )",
            "value": 678.0959321850249,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"10\"} )",
            "value": 872.5754031947965,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"10\"} )",
            "value": 390.1046615782848,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"100\"} )",
            "value": 785.5764991574881,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 847.3443376089499,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 863.1639403410294,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 12.12568196783997,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 57.23294275527279,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 17.55560308622337,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 86.58959219018958,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "dependabot[bot]",
            "username": "dependabot[bot]",
            "email": "49699333+dependabot[bot]@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "e91dd9182a47aaf9b061dd002921f933457f3160",
          "message": "build: bump micronaut from 5.2.21 to 5.2.27 (#231)\n\nMicronaut 5.2.27. It ends a comment frame with one blank line instead of\ntwo; the SSE test leaves the keepalive comment's framing to Micronaut and\nstill checks that the event frames match Micronaut's byte for byte.\n\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-14T13:59:19Z",
          "url": "https://github.com/StreamRune/streamrune/commit/e91dd9182a47aaf9b061dd002921f933457f3160"
        },
        "date": 1797265205238,
        "tool": "jmh",
        "benches": [
          {
            "name": "org.streamrune.runtime.AppendValueRulesBenchmark.serializeChecked",
            "value": 2.5740276444187833,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.AppendValueRulesBenchmark.serializeOnly",
            "value": 1.943152823471166,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"0\"} )",
            "value": 187.9483327214278,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 259.4780354274311,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 271.9261816714491,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapPublishedEvent",
            "value": 0.3333742386860398,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"10\"} )",
            "value": 30.690868377138816,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"100\"} )",
            "value": 275.3066722943349,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.commandBusThroughput",
            "value": 17.008174290149697,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"1\"} )",
            "value": 14.717397956219378,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"10\"} )",
            "value": 57.0877722198995,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"100\"} )",
            "value": 384.51535985838007,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"1\"} )",
            "value": 1.6857786882952468,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"10\"} )",
            "value": 15.532304562833517,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"100\"} )",
            "value": 149.91621891782734,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"1\"} )",
            "value": 8.494312672829494,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"10\"} )",
            "value": 8.33139756034409,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"100\"} )",
            "value": 8.542887943215302,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"NOOP\"} )",
            "value": 17.058632542671816,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_OFF\"} )",
            "value": 21.603380435257954,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_ON\"} )",
            "value": 23.459456206424225,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 742.3777520918543,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 947.782615834008,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1395.1348970406993,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 2450.353709546102,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1979.519191841701,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 2887.1582515148157,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 3954.737686819408,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 6916.943115019417,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"1\"} )",
            "value": 760.559018500864,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"10\"} )",
            "value": 939.6656656695519,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"1\"} )",
            "value": 742.3185698840954,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"10\"} )",
            "value": 947.8974258800793,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"10\"} )",
            "value": 597.7356857559074,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"100\"} )",
            "value": 1160.718933418471,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 1246.54071335055,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 1251.845664326759,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 14.695835454242403,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 68.15611896203471,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 22.476186621814655,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 112.03147311429109,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Martin Bednář",
            "username": "xxBedy",
            "email": "martin.bednar@streamrune.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "fd7ce5066a7acc6b9d874391cb0f6d8d0ee64240",
          "message": "build(javadoc): drop bundled web fonts from javadoc jars (#272)\n\nPass --no-fonts to every Javadoc task. The JDK javadoc tool copies its\nDejaVu web fonts into each module's output, about 4 MB per javadoc jar.\nThe 18 published javadoc jars together go from 74.57 MB to 5.80 MB;\npages fall back to system fonts, search index and doclint unchanged.\n\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\nCo-authored-by: Claude Opus 5.5 <noreply@anthropic.com>",
          "timestamp": "2026-12-15T20:22:57Z",
          "url": "https://github.com/StreamRune/streamrune/commit/fd7ce5066a7acc6b9d874391cb0f6d8d0ee64240"
        },
        "date": 1797368259477,
        "tool": "jmh",
        "benches": [
          {
            "name": "org.streamrune.runtime.AppendValueRulesBenchmark.serializeChecked",
            "value": 1.3751936741020256,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.AppendValueRulesBenchmark.serializeOnly",
            "value": 0.9844538995843639,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"0\"} )",
            "value": 101.02393833280448,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 160.46470201413038,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 160.28269608947858,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapPublishedEvent",
            "value": 0.17666369196026305,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"10\"} )",
            "value": 17.846072902178683,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"100\"} )",
            "value": 172.09731682437533,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.commandBusThroughput",
            "value": 11.872116330440042,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"1\"} )",
            "value": 10.24639716266962,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"10\"} )",
            "value": 38.90842231944826,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"100\"} )",
            "value": 352.42362646906173,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"1\"} )",
            "value": 1.0286593019949972,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"10\"} )",
            "value": 8.508668860480755,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"100\"} )",
            "value": 84.40903991298417,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"1\"} )",
            "value": 4.700475060773994,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"10\"} )",
            "value": 4.706996313497509,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"100\"} )",
            "value": 4.80470710306052,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"NOOP\"} )",
            "value": 11.791092656819426,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_OFF\"} )",
            "value": 14.087512755128838,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_ON\"} )",
            "value": 14.5617561187459,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 463.85402317417993,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 603.4260311003903,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 930.6184181304086,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1638.5672618626218,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1345.6132941339843,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1938.815376109181,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 2705.825740137002,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 4741.891690882551,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"1\"} )",
            "value": 429.7740795580671,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"10\"} )",
            "value": 544.5625116185392,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"1\"} )",
            "value": 423.7976951010607,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"10\"} )",
            "value": 525.8825018914189,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"10\"} )",
            "value": 268.0399005353937,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"100\"} )",
            "value": 535.1462929744331,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 583.9818000011695,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 603.4271664331588,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 10.270148502022385,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 47.46825455588082,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 14.264652423353372,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 70.88320407373297,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Martin Bednář",
            "username": "xxBedy",
            "email": "martin.bednar@streamrune.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "50d4ef6d929e5f3fc0a60c8122295086aceacb39",
          "message": "feat(integration): answer 403 for a denied command or query (#284)\n\nThe Spring MVC, Quarkus REST and Micronaut integrations answer an `AuthorizationException` that no exception handler of the application matches with `403`, `text/plain;charset=UTF-8` and the body `Forbidden`. The message is logged at DEBUG and is not in the response.\n\nThe answer is the last resort: a handler for the exact type, for a supertype such as `DomainException`, or a catch-all wins. `streamrune.web.authorization-exception-mapping.enabled=false` leaves the denial to the web framework.\n\nRESTEasy Classic and Spring WebFlux applications run without the mapping.\n\nCloses #274.\n\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\nCo-authored-by: Claude Code <noreply@anthropic.com>",
          "timestamp": "2026-12-24T07:28:14Z",
          "url": "https://github.com/StreamRune/streamrune/commit/50d4ef6d929e5f3fc0a60c8122295086aceacb39"
        },
        "date": 1798099078717,
        "tool": "jmh",
        "benches": [
          {
            "name": "org.streamrune.runtime.AppendValueRulesBenchmark.serializeChecked",
            "value": 2.531497491090076,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.AppendValueRulesBenchmark.serializeOnly",
            "value": 1.9438995477876275,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"0\"} )",
            "value": 186.51518344517288,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 264.88286612792706,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 272.9923386234903,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapPublishedEvent",
            "value": 0.32431163601692725,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"10\"} )",
            "value": 30.147092325598088,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"100\"} )",
            "value": 279.1124845609541,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.commandBusThroughput",
            "value": 17.130955556913296,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"1\"} )",
            "value": 14.731964817796603,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"10\"} )",
            "value": 57.44147010468934,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"100\"} )",
            "value": 411.3842967544768,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"1\"} )",
            "value": 1.6730450330063178,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"10\"} )",
            "value": 15.328787159676134,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"100\"} )",
            "value": 147.6254816213638,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"1\"} )",
            "value": 8.38584244932871,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"10\"} )",
            "value": 8.461250772731375,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"100\"} )",
            "value": 8.70999496521367,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"NOOP\"} )",
            "value": 17.009641468686205,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_OFF\"} )",
            "value": 23.034170144661072,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_ON\"} )",
            "value": 23.820008164389687,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 724.4090410214131,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 921.7893181403448,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1393.2246467292755,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 2416.083373607551,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1987.4504063103318,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 2800.939602812832,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 3888.4419157188545,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 6808.705914581381,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"1\"} )",
            "value": 747.7460063529858,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"10\"} )",
            "value": 914.1282935179008,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"1\"} )",
            "value": 722.9850324831963,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"10\"} )",
            "value": 925.2906876973373,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"10\"} )",
            "value": 611.6467627586255,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"100\"} )",
            "value": 1166.4144731949314,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 1280.6195548768706,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 1271.8208364795926,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 14.772932173658711,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 66.44836241677754,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 22.702270287623804,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 111.96704754719853,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Martin Bednář",
            "username": "xxBedy",
            "email": "martin.bednar@streamrune.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "e3c66403f7872a9462b212dc4988498d9db35898",
          "message": "feat(postgres): bulk read-model methods in one statement per chunk (#300)\n\nJdbcProjectionRepository inherited findAllById, saveAll and deleteAllById,\nwhich send one statement per row.\n\nIt sends one statement per 1,000 rows, or per 8 MB of ids and JSON in a\nsaveAll. A write is one transaction that locks its rows in ascending id\norder, so two calls on the same rows wait for each other and do not\ndeadlock. A bulk write fails with the exceptions of the single one, and an\nempty call on a failed batch transaction is refused with the first failure\nbeneath it.\n\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\nCo-Authored-By: Claude Opus 5.6 <noreply@anthropic.com>",
          "timestamp": "2026-12-25T07:46:32Z",
          "url": "https://github.com/StreamRune/streamrune/commit/e3c66403f7872a9462b212dc4988498d9db35898"
        },
        "date": 1798186245641,
        "tool": "jmh",
        "benches": [
          {
            "name": "org.streamrune.runtime.AppendValueRulesBenchmark.serializeChecked",
            "value": 2.0301024240802823,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.AppendValueRulesBenchmark.serializeOnly",
            "value": 1.499320466842931,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"0\"} )",
            "value": 154.6458113512292,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 224.084093385202,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 228.97292780282277,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapPublishedEvent",
            "value": 0.23866556032012004,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"10\"} )",
            "value": 24.417824204187546,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"100\"} )",
            "value": 218.74667548562388,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.commandBusThroughput",
            "value": 14.202383497175472,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"1\"} )",
            "value": 12.116283808629968,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"10\"} )",
            "value": 45.538873730888426,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"100\"} )",
            "value": 376.0631808441573,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"1\"} )",
            "value": 1.405112587373026,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"10\"} )",
            "value": 12.339591246623515,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"100\"} )",
            "value": 119.0009239926846,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"1\"} )",
            "value": 6.771533645314004,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"10\"} )",
            "value": 6.864978322143879,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"100\"} )",
            "value": 7.15340469218353,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"NOOP\"} )",
            "value": 14.145261403149599,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_OFF\"} )",
            "value": 17.14903478082645,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_ON\"} )",
            "value": 17.99391156476943,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 861.3654116149839,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1206.031908906005,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1543.2275423862247,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 2659.789306780843,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 3490.574107842095,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 6403.65957372381,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 5111.213698125824,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 6392.055532855323,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"1\"} )",
            "value": 1993.8368345546842,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"10\"} )",
            "value": 2654.9735581996624,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"1\"} )",
            "value": 860.9583033000914,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"10\"} )",
            "value": 3395.18710034755,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"10\"} )",
            "value": 399.8628094082458,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"100\"} )",
            "value": 813.1739956127977,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 876.1200536110331,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 882.2921026263191,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 12.077791655200052,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 57.09951290721516,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 17.716780061109525,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 86.33892234325846,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Martin Bednář",
            "username": "xxBedy",
            "email": "martin.bednar@streamrune.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "460fb72b3c64e51d4c2492c7382365acfb20779e",
          "message": "fix(saga): drains beside live delivery, partly rejected compensations, unreadable rows (#317)\n\nFixes in the saga engine.\n\n- A replay of dead letters drains the events that are held while it runs.\n- An event no router can name a saga for cuts its page: the steps before it, its record,\n  then the steps behind it. It is recorded once, and it is not lost when the routing\n  answers on a redelivery.\n- A compensation with one command rejected for good and another that fails transiently\n  stays COMPENSATING and is retried. It ends FAILED when only rejections are left.\n- The timeout runner and the compensation-retry sweeper leave a saga whose stored state\n  cannot be read as it is and go on with the others, up to 1,000 such sagas each. A WARN\n  and the health component name their number.\n\nBreaking: SagaDeadLetterReplayer refuses a saga store whose storageIdentity() differs\nfrom the one of the runner's store.\n\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\nCo-Authored-By: Claude Opus 5.6 <noreply@anthropic.com>",
          "timestamp": "2026-12-26T06:56:11Z",
          "url": "https://github.com/StreamRune/streamrune/commit/460fb72b3c64e51d4c2492c7382365acfb20779e"
        },
        "date": 1798271552301,
        "tool": "jmh",
        "benches": [
          {
            "name": "org.streamrune.runtime.AppendValueRulesBenchmark.serializeChecked",
            "value": 2.192786734351518,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.AppendValueRulesBenchmark.serializeOnly",
            "value": 1.670596694697456,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"0\"} )",
            "value": 171.60703236531663,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 265.12523929232464,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 281.92959994531884,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapPublishedEvent",
            "value": 0.25698964789891215,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"10\"} )",
            "value": 30.1848418745737,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"100\"} )",
            "value": 262.0147548468416,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.commandBusThroughput",
            "value": 18.34371709089939,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"1\"} )",
            "value": 16.25099062895134,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"10\"} )",
            "value": 59.817638561929456,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"100\"} )",
            "value": 403.7914517223845,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"1\"} )",
            "value": 1.484996198219791,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"10\"} )",
            "value": 13.993872250679136,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"100\"} )",
            "value": 135.77263259629433,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"1\"} )",
            "value": 7.550375989160773,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"10\"} )",
            "value": 7.677172174841987,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"100\"} )",
            "value": 7.975034021630774,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"NOOP\"} )",
            "value": 18.34818614510258,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_OFF\"} )",
            "value": 21.835430439578097,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_ON\"} )",
            "value": 23.081673564767435,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 744.7542882732859,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1085.589063387598,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1192.0604923928622,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1824.047913592291,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 2106.587754276804,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 2892.658540752779,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 3617.7981415143413,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 6164.346596570278,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"1\"} )",
            "value": 753.5266260018498,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"10\"} )",
            "value": 1071.8173023058507,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"1\"} )",
            "value": 731.9303401312644,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"10\"} )",
            "value": 1050.6862679673663,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"10\"} )",
            "value": 417.396049710126,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"100\"} )",
            "value": 913.6640167809367,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 1001.6036241182285,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 1040.1274646325696,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 8.306032828212569,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 37.515758333536375,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 13.685782688550285,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 66.27465164296716,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Martin Bednář",
            "username": "xxBedy",
            "email": "martin.bednar@streamrune.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "40a5498c28f22b8d1d2b418d14d75c6e124932f2",
          "message": "docs: bring the changelog, guides and READMEs in line with 1.1.0 (#330)\n\nBrings the changelog, the guides, the READMEs and the javadoc in line with the code of 1.1.0.\nIt changes documents, javadoc and code comments only.\n\nThe upgrade list is ordered by when a reader needs an item. It names the alerts of 1.0.0 that\ndo not report a lost key store and the timeout a readiness probe needs. A new section lists\nthe known limitations.\n\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\nCo-Authored-By: Claude Opus 5.6 <noreply@anthropic.com>",
          "timestamp": "2026-12-26T22:04:27Z",
          "url": "https://github.com/StreamRune/streamrune/commit/40a5498c28f22b8d1d2b418d14d75c6e124932f2"
        },
        "date": 1798357864681,
        "tool": "jmh",
        "benches": [
          {
            "name": "org.streamrune.runtime.AppendValueRulesBenchmark.serializeChecked",
            "value": 2.0457007327123558,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.AppendValueRulesBenchmark.serializeOnly",
            "value": 1.5045269915677095,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"0\"} )",
            "value": 153.35466984099722,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 238.58510733285624,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 251.30538758403458,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapPublishedEvent",
            "value": 0.23817553474477773,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"10\"} )",
            "value": 25.964980722708578,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"100\"} )",
            "value": 233.47091376557432,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.commandBusThroughput",
            "value": 13.967210443355611,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"1\"} )",
            "value": 12.042764683236289,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"10\"} )",
            "value": 45.16802476625038,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"100\"} )",
            "value": 357.9054501790123,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"1\"} )",
            "value": 1.415296092160796,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"10\"} )",
            "value": 12.544444281325507,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"100\"} )",
            "value": 121.70162139755197,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"1\"} )",
            "value": 6.6336144615243935,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"10\"} )",
            "value": 6.613492115889338,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"100\"} )",
            "value": 6.811838527488429,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"NOOP\"} )",
            "value": 14.06120913957636,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_OFF\"} )",
            "value": 16.81029749854116,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_ON\"} )",
            "value": 17.912688804899805,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 570.848199960267,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1050.2517472031989,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1044.7534591550743,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1710.2738593031731,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1631.0365025646197,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 2703.490745038595,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 3144.723392280024,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 6204.3094704310715,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"1\"} )",
            "value": 650.1637410964415,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"10\"} )",
            "value": 847.6280785224814,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"1\"} )",
            "value": 1560.1437917599808,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"10\"} )",
            "value": 783.5626368178823,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"10\"} )",
            "value": 404.18394869267314,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"100\"} )",
            "value": 818.311306658605,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 896.7178054765579,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 930.6813739020776,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 15.527873373694465,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 73.61636461016455,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 17.255382326435967,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 85.04879582375688,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Martin Bednář",
            "username": "xxBedy",
            "email": "martin.bednar@streamrune.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "0b7536b24f748a0087751a2e27c2d0d17fa53be7",
          "message": "fix(postgres): a late grant or resign decides nothing about a newer lease (#333)\n\nThe time of a lease counts from the request, not from its answer. A grant or a renew that is answered after that time, in place of a newer epoch or after a resign of the name is not taken, and is ended in the database by its own epoch.\n\nA subscription that replaces another one in the same process takes their lease once the other has given it back. A resign names no holder within the process, so it could end the lease of the new one.\n\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\nCo-Authored-By: Claude Opus 5.6 <noreply@anthropic.com>",
          "timestamp": "2027-01-01T06:25:34Z",
          "url": "https://github.com/StreamRune/streamrune/commit/0b7536b24f748a0087751a2e27c2d0d17fa53be7"
        },
        "date": 1798793904167,
        "tool": "jmh",
        "benches": [
          {
            "name": "org.streamrune.runtime.AppendValueRulesBenchmark.serializeChecked",
            "value": 1.3778131968388079,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.AppendValueRulesBenchmark.serializeOnly",
            "value": 0.9585938937382,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"0\"} )",
            "value": 107.34545424587813,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 173.63944882595865,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 183.68926601826206,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapPublishedEvent",
            "value": 0.16607450049858116,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"10\"} )",
            "value": 19.804884573181795,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"100\"} )",
            "value": 167.9200898710501,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.commandBusThroughput",
            "value": 11.544286856395193,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"1\"} )",
            "value": 10.064535939549412,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"10\"} )",
            "value": 40.73095774839982,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"100\"} )",
            "value": 360.8329966052844,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"1\"} )",
            "value": 0.9944158473939538,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"10\"} )",
            "value": 8.773534724903154,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"100\"} )",
            "value": 81.45772509548883,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"1\"} )",
            "value": 4.773761626123841,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"10\"} )",
            "value": 4.706719808448212,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"100\"} )",
            "value": 5.049296697460204,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"NOOP\"} )",
            "value": 11.569622210174114,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_OFF\"} )",
            "value": 13.58926060312719,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_ON\"} )",
            "value": 14.548668600290569,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 470.6015460833135,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 688.0443441636836,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 799.1004650849343,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1229.8869533760105,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1241.1474654890856,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1744.9742293025192,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 2421.0231807233745,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 4032.012379525695,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"1\"} )",
            "value": 440.3334193141918,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"10\"} )",
            "value": 551.8706341983282,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"1\"} )",
            "value": 432.8173106109363,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"10\"} )",
            "value": 539.5416166006163,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"10\"} )",
            "value": 274.47232983096416,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"100\"} )",
            "value": 563.3701195700207,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 617.451043191627,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 633.4270789160021,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 13.43481441782192,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 63.47390530063706,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 14.450611497587454,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 71.02502542624299,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "name": "Martin Bednář",
            "username": "xxBedy",
            "email": "864920+xxBedy@users.noreply.github.com"
          },
          "committer": {
            "name": "GitHub",
            "username": "web-flow",
            "email": "noreply@github.com"
          },
          "id": "a5a427fcf3e991cbd4d37764d8a9d79c6c1091ea",
          "message": "docs(readme): say what StreamRune is in the first paragraph (#350)\n\nThe opening line named event sourcing only. It now names CQRS, the\ndatabases, the application frameworks and the main features, and links to the\nwebsite.\n\nSigned-off-by: Martin Bednář <martin.bednar@streamrune.com>\nCo-authored-by: Claude Opus 5.6 <noreply@anthropic.com>",
          "timestamp": "2027-01-02T06:50:50Z",
          "url": "https://github.com/StreamRune/streamrune/commit/a5a427fcf3e991cbd4d37764d8a9d79c6c1091ea"
        },
        "date": 1798878175675,
        "tool": "jmh",
        "benches": [
          {
            "name": "org.streamrune.runtime.AppendValueRulesBenchmark.serializeChecked",
            "value": 2.6338105447096796,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.AppendValueRulesBenchmark.serializeOnly",
            "value": 1.960724399033797,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"0\"} )",
            "value": 197.21740647413833,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 312.6383136974687,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.EventSerializationBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 309.4635370686866,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.OutboxEventMapperBenchmark.mapPublishedEvent",
            "value": 0.316257346325445,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"10\"} )",
            "value": 34.69498555107947,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.ProjectionRunnerBenchmark.processBatch ( {\"batchSize\":\"100\"} )",
            "value": 301.0053261944442,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.commandBusThroughput",
            "value": 17.359307123576635,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"1\"} )",
            "value": 14.702264650256847,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"10\"} )",
            "value": 57.15567103255603,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreAppend ( {\"batchSize\":\"100\"} )",
            "value": 449.32476058801205,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"1\"} )",
            "value": 1.7757029377538263,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"10\"} )",
            "value": 16.157879413943533,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoad ( {\"batchSize\":\"100\"} )",
            "value": 160.010602708199,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"1\"} )",
            "value": 8.560297229047078,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"10\"} )",
            "value": 8.417681564353334,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.StreamRuneBenchmark.eventStoreLoadWithSnapshot ( {\"batchSize\":\"100\"} )",
            "value": 8.951809126130476,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"NOOP\"} )",
            "value": 17.36114105211459,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_OFF\"} )",
            "value": 23.782477266208055,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.runtime.TracingBenchmark.commandBusThroughput ( {\"tracing\":\"SAMPLER_ON\"} )",
            "value": 24.784701190947096,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 726.8392520073317,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 937.7684750308774,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1286.7299679232465,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads01 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1974.4185978089604,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 1969.5214029019382,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"plain\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 2776.849818445175,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"1\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 3789.8435700644127,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresAppendContentionBenchmark.appendThreads04 ( {\"appendMode\":\"single-flight\",\"appendWrites\":\"all\",\"batchSize\":\"10\",\"maxConcurrentAppends\":\"4\",\"synchronousCommit\":\"on\"} )",
            "value": 6634.579283648508,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 4"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"1\"} )",
            "value": 743.2802087896616,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToExistingStream ( {\"batchSize\":\"10\"} )",
            "value": 936.2819887578131,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"1\"} )",
            "value": 723.5593523534627,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.appendToNewStream ( {\"batchSize\":\"10\"} )",
            "value": 920.6415817145198,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"10\"} )",
            "value": 610.2180508290169,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.load ( {\"streamLength\":\"100\"} )",
            "value": 1185.1651416065656,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"1\"} )",
            "value": 1281.5493330588274,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.PostgresEventStoreBenchmark.loadWithUpcasting ( {\"upcastSteps\":\"2\"} )",
            "value": 1339.9865092685582,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 20.308303213222363,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.deserializeDecrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 94.69182839560304,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"1\"} )",
            "value": 22.78058367947106,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          },
          {
            "name": "org.streamrune.postgres.CryptoShreddingBenchmark.serializeEncrypting ( {\"encryptedFields\":\"5\"} )",
            "value": 111.31117339848095,
            "unit": "us/op",
            "extra": "iterations: 5\nforks: 2\nthreads: 1"
          }
        ]
      }
    ]
  }
}