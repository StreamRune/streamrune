// Explicit imports — inside the script body `java.lang.module.*` collides with both
// the `java` extension and Gradle's deprecated `Dependencies.module(...)` helper.
import java.lang.module.FindException
import java.lang.module.ModuleFinder
import java.nio.file.FileSystems
import java.nio.file.Files
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter
import java.util.Locale
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import java.util.jar.Manifest
import java.util.zip.ZipFile

plugins {
    java
    id("jacoco-report-aggregation")
    alias(libs.plugins.spotless) apply false
    alias(libs.plugins.jmh) apply false
    alias(libs.plugins.pitest) apply false
    alias(libs.plugins.graalvm) apply false
    alias(libs.plugins.quarkus) apply false
    alias(libs.plugins.versions)
    alias(libs.plugins.version.catalog.update)
    // Declared directly (not via the version catalog) because this plugin is part of the
    // publishing configuration owned by this block; see the publishing section below.
    id("com.vanniktech.maven.publish") version "0.37.0" apply false
}

// ── Helpers for verifyModularApiScopes (registered per-subproject below) ──────
//
// Detects a PUBLIC type whose supertype (extends/implements) is declared by a project dependency
// this module brought in via `implementation` or `compileOnly` rather than `api`. Gradle
// maps `implementation` to Maven `runtime` scope (published, but absent from a consumer's compile
// classpath) and `compileOnly` to no scope at all (absent from the published POM entirely — for example
// streamrune-postgres's compileOnly(project(":streamrune-runtime")) leaked this way, uncaught,
// until the check below was extended to see compileOnly project deps too). Either way, a consumer
// who then references the type directly — constructs it, declares a field/variable of its type,
// extends it, exactly the documented usage of e.g. JdbcForgottenSubjectStore — fails to COMPILE:
// javac must resolve the type's FULL supertype chain to load the class at all, not merely the
// members a particular caller happens to use.
//
// Source-level, not bytecode: mirrors this file's existing module-info.java handling below (same
// comment-stripping technique), and needs no other project's compileJava to have run first. Only
// TOP-LEVEL `public` types are in scope (unindented — this repo's spotless/google-java-format
// convention), since those are what an external Maven consumer can reference directly.
// A plain Kotlin `object`, not top-level script `val`/`fun` declarations: this file is a Kotlin
// SCRIPT (.gradle.kts), where top-level declarations become members of the implicit script class,
// so calling them from a `doLast { }` lambda captures a reference to the script instance itself —
// which the configuration cache refuses to serialize ("cannot serialize Gradle script object
// references"). A nested `object` is an ordinary standalone class with no such reference.
private object PublicSupertypeScopeCheck {
    private val TOP_LEVEL_PUBLIC_TYPE =
        Regex(
            """(?m)^public(?:\s+(?:final|abstract|sealed|non-sealed|strictfp))*\s+""" +
                """(?:class|interface|enum|record)\s+(\w+)[^{]*\{""")

    data class SupertypeReference(val file: File, val typeName: String, val supertypes: Set<String>)

    private fun stripJavaComments(source: String): String =
        source
            .replace(Regex("""/\*.*?\*/""", RegexOption.DOT_MATCHES_ALL), " ")
            .replace(Regex("""//[^\n]*"""), " ")

    /** Simple names of every top-level `public` type declared under a `src/main/java` tree. */
    fun publicTopLevelTypeNames(mainJavaDir: File): Set<String> =
        mainJavaDir.walkTopDown()
            .filter { it.isFile && it.extension == "java" }
            .flatMap { f ->
                TOP_LEVEL_PUBLIC_TYPE.findAll(stripJavaComments(f.readText())).map { it.groupValues[1] }
            }
            .toSet()

    /** Every top-level `public` type under a `src/main/java` tree, with its declared supertypes. */
    fun publicSupertypeReferences(mainJavaDir: File): List<SupertypeReference> =
        mainJavaDir.walkTopDown()
            .filter { it.isFile && it.extension == "java" }
            .flatMap { f ->
                val text = stripJavaComments(f.readText())
                TOP_LEVEL_PUBLIC_TYPE.findAll(text).mapNotNull { m ->
                    val header = m.value // "public ... TypeName ... {" — the whole matched header
                    val extendsPart =
                        Regex("""\bextends\b(.*?)(?:\bimplements\b|\{)""", RegexOption.DOT_MATCHES_ALL)
                            .find(header)?.groupValues?.get(1).orEmpty()
                    val implementsPart =
                        Regex("""\bimplements\b(.*)\{""", RegexOption.DOT_MATCHES_ALL)
                            .find(header)?.groupValues?.get(1).orEmpty()
                    val supertypes =
                        (extendsPart + "," + implementsPart)
                            .split(",")
                            .map { it.trim() }
                            .filter { it.isNotEmpty() }
                            // drop generic type arguments: `Comparable<Foo>` -> `Comparable`
                            .map { it.substringBefore("<").trim() }
                            // a qualified reference (rare; imports are the norm here): simple name only
                            .map { it.substringAfterLast(".") }
                            .filter { it.isNotEmpty() }
                            .toSet()
                    if (supertypes.isEmpty()) null else SupertypeReference(f, m.groupValues[1], supertypes)
                }
            }
            .toList()
}

// ── Test summary — one file per test task, one line per build ────────────────────────────────
//
// Every Test task writes a plain-text summary into its module's build directory:
// build/test-summary.txt for the `test` task, build/test-summary-<task>.txt for any other test task.
// It holds the totals, one line per failure (`Class#method — the first line of the exception, joined
// with the lines after it when it ends in a colon — the first stack frame in org.streamrune`) and the
// ten slowest tests, and its header names the build that wrote it. The root task `testSummary`
// collects the summaries of the test tasks in the current task graph into
// build/reports/test-summary.txt and prints one line. Every test task, `check`, `build` and
// `quickCheck` are finalized by it, so that line closes every test run, a failing one included.
//
// The line counts the test tasks that run in this build only: run, or up to date, or taken from
// the build cache, whose summary is the one that run wrote. A test task of the graph that does not
// run — its test sources do not compile, or the build stopped before it — still has the summary of
// an earlier build on disk; it is named in the file and not counted, and the line says how many
// did not run. Which tasks run is recorded by an onlyIf predicate of every test task into the
// TestSummary.Runs build service, of which each build has its own instance.
//
// A nested object for the reason PublicSupertypeScopeCheck gives: the listener is stored in the
// configuration cache, so it must not reference the script instance.
private object TestSummary {
    const val AGGREGATE = "reports/test-summary.txt"
    private const val SLOWEST = 10
    // A joined message keeps every line, each cut to LINE_LIMIT, and a message longer than
    // MESSAGE_LIMIT keeps its beginning and its end: AssertJ and JUnit put the verdict ("but some
    // elements were not found: [51]", "but was: <5>") after the values they print, so cutting the
    // end off would keep the values and drop the verdict.
    private const val LINE_LIMIT = 120
    private const val MESSAGE_LIMIT = 600
    private val TOTALS =
        Regex(
            """^\S+ — (\d+) tests, \d+ passed, (\d+) failed, \d+ skipped""" +
                """(?:, (\d+) failures? outside a test)?""")

    /** The summary file of a test task, relative to its project's build directory. */
    fun fileName(testTaskName: String): String =
        if (testTaskName == "test") "test-summary.txt" else "test-summary-$testTaskName.txt"

    /**
     * The test tasks that run in the current build. Gradle creates one instance per build, so its
     * [id] names the build and its [ran] set holds this build's tasks only.
     */
    abstract class Runs : BuildService<BuildServiceParameters.None> {
        /** The build's id, written into the header of every summary the build writes. */
        val id: String = UUID.randomUUID().toString().substring(0, 8)
        private val ran: MutableSet<String> = ConcurrentHashMap.newKeySet()

        /** Records that the test task [taskPath] runs in this build. */
        fun ran(taskPath: String) {
            ran.add(taskPath)
        }

        /** The test tasks that ran in this build. */
        fun ran(): Set<String> = ran.toSet()
    }

    /** Collects one test task's results and writes its summary when the run ends. */
    class Listener(
        private val taskPath: String,
        private val output: File,
        private val runs: Provider<Runs>,
    ) : TestListener {
        private var durations = ArrayList<Pair<String, Long>>()
        private var failures = ArrayList<String>()
        private var outsideFailures = 0

        override fun beforeSuite(suite: TestDescriptor) {
            if (suite.parent == null) {
                synchronized(this) {
                    durations = ArrayList()
                    failures = ArrayList()
                    outsideFailures = 0
                }
            }
        }

        override fun beforeTest(testDescriptor: TestDescriptor) {}

        override fun afterTest(testDescriptor: TestDescriptor, result: TestResult) {
            val name = "${testDescriptor.className}#${testDescriptor.name}"
            synchronized(this) {
                if (result.resultType != TestResult.ResultType.SKIPPED) {
                    durations.add(name to (result.endTime - result.startTime))
                }
                if (result.resultType == TestResult.ResultType.FAILURE) {
                    failures.add(failureLine(name, result))
                }
            }
        }

        override fun afterSuite(suite: TestDescriptor, result: TestResult) {
            // A failure the suite carries itself belongs to no single test, and Gradle's test
            // counts leave it out: a test JVM that stops fails the whole run while its unfinished
            // test counts as skipped. It is listed under the suite's name and counted on its own.
            // (A test class whose setup throws reaches afterTest as a failed `initializationError`.)
            if (result.exceptions.isNotEmpty()) {
                synchronized(this) {
                    failures.add(failureLine(suite.className ?: suite.name, result))
                    outsideFailures++
                }
            }
            if (suite.parent == null) {
                write(result)
            }
        }

        private fun write(result: TestResult) {
            val (failed, slowest, outside) =
                synchronized(this) {
                    Triple(
                        failures.toList(),
                        durations.sortedByDescending { it.second }.take(SLOWEST),
                        outsideFailures)
                }
            val outsideCount =
                when (outside) {
                    0 -> ""
                    1 -> ", 1 failure outside a test"
                    else -> ", $outside failures outside a test"
                }
            val text =
                buildString {
                    appendLine(
                        "$taskPath — ${result.testCount} tests, ${result.successfulTestCount} " +
                            "passed, ${result.failedTestCount} failed, ${result.skippedTestCount} " +
                            "skipped$outsideCount " +
                            "(${duration(result.endTime - result.startTime)}, ${now()}, " +
                            "build ${runs.get().id})")
                    failed.forEach { appendLine("  FAILED $it") }
                    if (slowest.isNotEmpty()) {
                        appendLine("  slowest:")
                        slowest.forEach { (test, millis) -> appendLine("    ${duration(millis)}  $test") }
                    }
                }
            output.parentFile.mkdirs()
            output.writeText(text)
        }
    }

    private fun failureLine(name: String, result: TestResult): String {
        val failure = result.exception ?: return name
        val lines = failure.toString().lines().map { it.trim() }.filter { it.isNotEmpty() }
        val head = lines.firstOrNull() ?: return name
        // A first line that ends in a colon continues on the next ones: AssertJ starts its message
        // on the line after the exception's class ("java.lang.AssertionError:", then "expected: 6"
        // and "but was: 5"), so the lines are joined into one.
        val first =
            if (head.endsWith(":")) lines.joinToString(" ") { cut(it, LINE_LIMIT) } else head
        val message =
            if (first.length > MESSAGE_LIMIT) {
                first.take(MESSAGE_LIMIT / 2) + " … " + first.takeLast(MESSAGE_LIMIT / 2)
            } else {
                first
            }
        val frame =
            generateSequence(failure) { it.cause }
                .take(10)
                .flatMap { it.stackTrace.asSequence() }
                .firstOrNull { it.className.startsWith("org.streamrune.") }
        return buildString {
            append(name).append(" — ").append(message)
            if (frame != null) {
                append(" — ${frame.className}.${frame.methodName}(${frame.fileName}:${frame.lineNumber})")
            }
        }
    }

    private fun cut(text: String, limit: Int): String =
        if (text.length > limit) text.take(limit) + "…" else text

    private fun duration(millis: Long): String =
        if (millis < 1000) "${millis}ms" else String.format(Locale.ROOT, "%.1fs", millis / 1000.0)

    // The local time a summary is written; an entry of a test task that is up to date shows the
    // time of the run that wrote it.
    private fun now(): String =
        LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"))

    /** The counts of a build's summary: tests, failures, and the test tasks that did not run. */
    data class Totals(val tests: Int, val failed: Int, val notRun: Int)

    /**
     * Writes the summaries of the test tasks of [summaries] (task path to summary file) that ran in
     * the build [buildId] ([ran]: run, up to date or from the cache) to [output], after the test
     * tasks that did not run, and returns the counts: the tests of the tasks that ran, their failed
     * tests plus failures outside a test, and the number of tasks that did not run, whose summaries,
     * written by an earlier build, are not counted. A test task that ran and has no summary has no
     * tests (Gradle skipped it as NO-SOURCE) and is left out.
     */
    fun aggregate(summaries: Map<String, File>, ran: Set<String>, buildId: String, output: File): Totals {
        var tests = 0
        var failed = 0
        var reused = 0
        val entries = ArrayList<String>()
        val notRun = ArrayList<String>()
        summaries.toSortedMap().forEach { (task, file) ->
            val text = if (file.isFile) file.readText().trimEnd() else null
            val header = text?.lineSequence()?.first()
            if (task !in ran) {
                notRun.add(if (header == null) task else "$header — not counted")
            } else if (text != null) {
                TOTALS.find(header!!)?.let {
                    tests += it.groupValues[1].toInt()
                    failed += it.groupValues[2].toInt() + (it.groupValues[3].toIntOrNull() ?: 0)
                }
                if (!header.endsWith("build $buildId)")) {
                    reused++
                }
                entries.add(text)
            }
        }
        output.parentFile.mkdirs()
        output.writeText(
            buildString {
                appendLine(
                    "$tests tests, $failed failed — the summaries of ${entries.size} test " +
                        "task(s) of this build ($reused of them up to date or from the cache), " +
                        "${notRun.size} did not run; build $buildId, ${now()}")
                if (notRun.isNotEmpty()) {
                    appendLine()
                    appendLine(
                        "Did not run in this build (a dependency failed or the build stopped " +
                            "before them); their last summaries are from an earlier build:")
                    notRun.forEach { appendLine("  $it") }
                }
                entries.forEach { appendLine().appendLine(it) }
            })
        return Totals(tests, failed, notRun.size)
    }

    /** The line `testSummary` prints. */
    fun line(totals: Totals): String {
        val notRun =
            when (totals.notRun) {
                0 -> ""
                1 -> ", 1 test task did not run"
                else -> ", ${totals.notRun} test tasks did not run"
            }
        return "${totals.tests} tests, ${totals.failed} failed$notRun — see build/$AGGREGATE"
    }
}

// ── The rule of verifyReleaseChecks ────────────────────────────────────────────────────────────
//
// verifyReleaseChecks (in the publishing section below) asks the GitHub Actions API for the workflow
// runs of the commit being released and lets the upload through only when, for each workflow that
// holds a required check, the NEWEST run of that workflow on the commit has finished and its job of
// that name concluded success. A check is known by the workflow file that defines it and the job's
// name inside that run, never by a check-run name alone: another workflow, or GitHub's own Pages
// build, can report a check called `build` too. Only the runs this repository started for a push, a
// schedule or a manual dispatch count; a pull request's run tests a merge with another branch, not
// the commit as it is. Newest means created last: a red nightly after a green one refuses the
// release, and so does a run still in progress, until it is re-run green or a newer run is.
//
// A nested object for the reason PublicSupertypeScopeCheck gives: verifyReleaseChecks calls it from
// its doLast.
private object ReleaseChecks {
    /** The required checks: the jobs, by the workflow file whose runs carry them. */
    val REQUIRED: Map<String, List<String>> =
        mapOf(
            ".github/workflows/build.yml" to listOf("build", "postgres-17"),
            ".github/workflows/broker-e2e-test.yml" to listOf("broker-e2e"))

    /** The events whose runs count. */
    val EVENTS = setOf("push", "schedule", "workflow_dispatch")

    /** The `--jq` projection of `repos/<slug>/actions/runs?head_sha=<sha>`, one run per line. */
    const val RUNS_JQ =
        ".workflow_runs[] | [.id, .path, .event, (.head_repository.full_name // \"\"), .status, " +
            "(.conclusion // \"\"), .created_at] | @tsv"

    /** The `--jq` projection of `repos/<slug>/actions/runs/<id>/jobs`, one job per line. */
    const val JOBS_JQ = ".jobs[] | [.name, .status, (.conclusion // \"\")] | @tsv"

    data class Run(
        val id: Long,
        val path: String,
        val event: String,
        val repository: String,
        val status: String,
        val conclusion: String,
        val createdAt: String,
    )

    data class Job(val name: String, val status: String, val conclusion: String)

    fun parseRuns(tsv: String): List<Run> =
        tsv.lines().filter { it.isNotBlank() }.map { line ->
            val c = line.split("\t")
            require(c.size >= 7 && c[0].toLongOrNull() != null) { "unexpected workflow run line: $line" }
            Run(c[0].toLong(), c[1], c[2], c[3], c[4], c[5], c[6])
        }

    fun parseJobs(tsv: String): List<Job> =
        tsv.lines().filter { it.isNotBlank() }.map { line ->
            val c = line.split("\t")
            require(c.size >= 3) { "unexpected job line: $line" }
            Job(c[0], c[1], c[2])
        }

    /** The newest run of [path] that counts, or null: created last, the larger id on a tie. */
    fun newest(runs: List<Run>, path: String, repository: String): Run? =
        runs.filter { it.path == path && it.event in EVENTS && it.repository == repository }
            .maxWithOrNull(compareBy<Run>({ it.createdAt }, { it.id }))

    /**
     * Why the commit whose workflow runs are [runs] may not be released, one line per reason; empty
     * when every required check concluded success in the newest run of its workflow. [jobsOf] lists
     * the jobs of the latest attempt of a run.
     */
    fun problems(runs: List<Run>, repository: String, jobsOf: (Long) -> List<Job>): List<String> {
        val problems = ArrayList<String>()
        REQUIRED.forEach { (path, names) ->
            val run = newest(runs, path, repository)
            if (run == null) {
                problems.add(
                    "$path has no run on this commit (push, schedule or workflow_dispatch in " +
                        "$repository), so ${names.joinToString()} never ran on it")
                return@forEach
            }
            val described = "the newest run of $path on this commit (run ${run.id}, ${run.event}, ${run.createdAt})"
            if (run.status != "completed") {
                problems.add("$described is ${run.status}; wait until it finishes")
                return@forEach
            }
            val jobs = jobsOf(run.id)
            names.forEach { name ->
                val matching = jobs.filter { it.name == name }
                when {
                    matching.isEmpty() -> problems.add("$described has no job $name")
                    matching.any { it.status != "completed" || it.conclusion != "success" } ->
                        problems.add(
                            "$name in $described concluded " +
                                matching.joinToString { it.conclusion.ifEmpty { it.status } })
                }
            }
        }
        return problems
    }

    /**
     * The cases the rule must decide as written above, run by the root task
     * verifyReleaseChecksRule on every `check`; returns the cases it decides otherwise.
     */
    fun selfCheck(): List<String> {
        val repo = "StreamRune/streamrune"
        val build = ".github/workflows/build.yml"
        val broker = ".github/workflows/broker-e2e-test.yml"
        fun run(id: Long, path: String, event: String, created: String, status: String = "completed", repository: String = repo) =
            Run(id, path, event, repository, status, "", created)
        val green = listOf(Job("build", "completed", "success"), Job("postgres-17", "completed", "success"))
        val brokerGreen = listOf(Job("broker-e2e", "completed", "success"))
        val brokerRed = listOf(Job("broker-e2e", "completed", "failure"))
        data class Case(val name: String, val runs: List<Run>, val jobs: Map<Long, List<Job>>, val pass: Boolean)
        val baseRuns = listOf(run(1, build, "push", "2026-01-01T10:00:00Z"), run(2, broker, "schedule", "2026-01-02T03:00:00Z"))
        val baseJobs = mapOf(1L to green, 2L to brokerGreen)
        val cases =
            listOf(
                Case("every newest run green", baseRuns, baseJobs, true),
                Case(
                    "a red nightly after a green one",
                    baseRuns + run(3, broker, "schedule", "2026-01-03T03:00:00Z"),
                    baseJobs + (3L to brokerRed),
                    false),
                Case(
                    "a green run after a red one",
                    baseRuns + run(3, broker, "workflow_dispatch", "2026-01-01T09:00:00Z"),
                    baseJobs + (3L to brokerRed),
                    true),
                Case(
                    "the newest run still in progress",
                    baseRuns + run(3, broker, "workflow_dispatch", "2026-01-03T03:00:00Z", status = "in_progress"),
                    baseJobs,
                    false),
                Case("no run of a required workflow", baseRuns.take(1), baseJobs, false),
                Case(
                    "a required job failed in the newest run",
                    baseRuns,
                    baseJobs + (1L to listOf(Job("build", "completed", "success"), Job("postgres-17", "completed", "failure"))),
                    false),
                Case(
                    "a required job missing from the newest run",
                    baseRuns,
                    baseJobs + (1L to listOf(Job("build", "completed", "success"))),
                    false),
                Case(
                    "a green job of the same name in another workflow",
                    baseRuns + run(3, ".github/workflows/other.yml", "push", "2026-01-04T00:00:00Z"),
                    baseJobs + (1L to listOf(Job("build", "completed", "failure"), Job("postgres-17", "completed", "success"))) + (3L to green),
                    false),
                Case(
                    "a newer pull-request run does not count",
                    baseRuns + run(3, build, "pull_request", "2026-01-04T00:00:00Z"),
                    baseJobs + (3L to listOf(Job("build", "completed", "failure"), Job("postgres-17", "completed", "failure"))),
                    true),
                Case(
                    "a run of another repository does not count",
                    listOf(run(1, build, "push", "2026-01-01T10:00:00Z", repository = "someone/fork"), baseRuns[1]),
                    baseJobs,
                    false),
            )
        return cases.mapNotNull { case ->
            val problems = problems(case.runs, repo) { case.jobs[it].orEmpty() }
            if (problems.isEmpty() == case.pass) null else "${case.name}: decided ${if (case.pass) "refuse" else "pass"} ($problems)"
        }
    }
}

// The build's TestSummary.Runs: every test task records itself in it, testSummary reads it.
private val testRuns = gradle.sharedServices.registerIfAbsent("testRuns", TestSummary.Runs::class.java) {}

// ── quickCheck — the fast lane ───────────────────────────────────────────────────────────────
//
// The modules whose tests need no Docker: `quickCheck` (registered at the end of this file) runs
// exactly their test tasks. A module joins the list only when none of its tests starts a container.
val dockerFreeModules =
    setOf(
        ":streamrune-core",
        ":streamrune-runtime",
        ":streamrune-test",
        ":streamrune-sqlite",
        ":streamrune-crypto:streamrune-crypto-api",
        ":streamrune-crypto:streamrune-filesystem-crypto",
        ":streamrune-crypto:streamrune-sqlite-crypto",
        ":streamrune-integration:streamrune-integration-api",
        ":streamrune-integration:streamrune-integration-tck")

// ── JMH benchmarks ───────────────────────────────────────────────────────────────────────────
//
// The modules with JMH benchmarks in src/jmh, in the order their `jmh` tasks run when one build
// runs more than one: a benchmark never shares the machine with another. The nightly benchmark
// workflow (.github/workflows/benchmark.yml) runs exactly these; their shared setup is in
// `subprojects` below, and a module that applies the JMH plugin without being listed here fails the
// configuration.
val jmhModules =
    listOf(
        ":streamrune-runtime",
        ":streamrune-postgres",
        ":streamrune-crypto:streamrune-filesystem-crypto")

// ── Doc-lint tests ───────────────────────────────────────────────────────────────────────────
//
// A doc-lint test (a test class named `*DocLintTest`) holds a guide, a README or a metadata file
// against the code that is its oracle: the metrics table against MetricNames and the meters the
// Micrometer metrics register, the configuration docs against the properties types. It runs in its module's `docLintTest` task instead of `test`,
// and each module declares the documents it reads as that task's inputs, so an edit to a guide
// re-runs these few tests and not the module's whole suite. None needs Docker: `check` runs them
// and so does quickCheck.
val docLintModules =
    setOf(
        ":streamrune-core",
        ":streamrune-runtime",
        ":streamrune-test",
        ":streamrune-integration:streamrune-integration-api",
        ":streamrune-integration:streamrune-spring",
        ":streamrune-integration:streamrune-quarkus",
        ":streamrune-integration:streamrune-micronaut")

// The pages besides the guides that the doc-lint tests of streamrune-core and of the integrations
// read (the repository's README, the quickstart, the API reference) are listed once, in
// gradle/doc-lint-pages.txt, which those tests read too. The list and its pages are inputs of every
// docLintTest task (registered at the end of this file): a doc-lint test that does not read them
// runs again for nothing when one changes, which takes seconds, and none can keep a stale result.
val docLintPageList = layout.projectDirectory.file("gradle/doc-lint-pages.txt")
val docLintPages =
    providers.fileContents(docLintPageList).asText.get()
        .lines()
        .map { it.trim() }
        .filter { it.isNotEmpty() && !it.startsWith("#") }
        .map { file(it) }

// The JaCoCo report finalizes every Test task (subprojects below). A build that requests quickCheck
// and nothing else leaves the report out of its task graph, so the fast lane never waits for a
// coverage report it does not read; `quickCheck build` writes the reports as usual, and so does an
// abbreviated name (`qC`), which this check does not recognise. The requested task names are part of
// the configuration cache key. Only the report leaves: the JaCoCo agent stays in the test JVMs, so a
// test task quickCheck runs has the inputs the same task has in `build`, and a `build` after a green
// quickCheck reuses those results.
val quickCheckOnly =
    gradle.startParameter.taskNames.filterNot { it.startsWith("-") }.let { requested ->
        requested.isNotEmpty() && requested.all { it.substringAfterLast(':') == "quickCheck" }
    }

// ── The JVM flags of the test JVMs of a GraalVM build ───────────────────────────────────────
//
// On JDK 25 the Graal JIT is not reliable with StreamRune, and the framework refuses to start on a
// JVM that runs it unless the JVMCI compiler is off (GraalJitGuard, production.md "Supported
// JVMs"). A test JVM that is a JVMCI build (GraalVM: its java.vm.version names jvmci) runs with
// -XX:+UnlockExperimentalVMOptions -XX:-UseJVMCICompiler, the pair every JDK 25 HotSpot build we
// ran accepts, so the suites run on GraalVM with C2 as on any other JDK 25; any other JDK 25 runs
// them as its users run it, with no flag. streamrune-runtime's graalJitGuardTest runs
// GraalJitGuardLiveTest alone with the flags -PgraalJitGuardTestFlags names (none by default), so
// that the guard meets the JVM as an application meets it; -PexpectGraalJitGuard=refused|accepted
// tells that test what the guard answers there (default `accepted`), and the GraalVM workflow
// (graalvm-jit.yml) runs it with each. -PvirtualThreadReadSeconds=N runs
// StreamRuneContextVirtualThreadReadTest for N seconds instead of its default 4.
val jvmciCompilerOffJvmArgs = listOf("-XX:+UnlockExperimentalVMOptions", "-XX:-UseJVMCICompiler")
val expectedGraalJitGuard =
    ((findProperty("expectGraalJitGuard") as String?) ?: "accepted").also {
        if (it != "accepted" && it != "refused") {
            throw GradleException("-PexpectGraalJitGuard must be accepted or refused, not '$it'")
        }
    }
val virtualThreadReadSeconds = findProperty("virtualThreadReadSeconds") as String?

// ── PostgreSQL 17+ — one test-image switch, one CI leg per end of the supported range ───────
//
// StreamRune declares PostgreSQL 17 or newer. A declaration nobody tests is a guess, so every
// Testcontainers PostgreSQL container in the repository takes its image from ONE class,
// gradle/test-support/org/streamrune/testsupport/PostgresTestImage.java (default
// postgres:18-alpine, the newest supported server), and the project property `-PpostgresImage`
// moves the whole suite to another server version:
//
//     ./gradlew postgresTest -PpostgresImage=postgres:17-alpine
//
// build.yml runs the default build on 18 and a second job, `postgres-17`, that runs exactly the
// `postgresTest` aggregate below on 17. These are the modules whose tests start a PostgreSQL
// container. The list is the single source of truth for the shared test source, the property
// plumbing, the aggregate and the CI job; `verifyPostgresTestImage` fails the build when a module
// outside it starts a PostgreSQL container, or when any test names an image of its own.
val postgresBackedModules =
    listOf(
        ":streamrune-postgres",
        ":streamrune-crypto:streamrune-postgres-crypto",
        ":streamrune-integration:streamrune-spring",
        ":streamrune-integration:streamrune-quarkus",
        ":streamrune-integration:streamrune-quarkus-it",
        ":streamrune-integration:streamrune-micronaut",
        ":streamrune-integration:streamrune-e2e")

// ── The stores on the library versions of the frameworks ────────────────────────────────────
//
// The core, the runtime and the stores are compiled and tested on the catalog's Jackson and Flyway,
// the versions their POMs ask for. An application that imports the BOM of Spring Boot, Quarkus or
// Micronaut runs them on the versions that BOM manages, older or newer. The project property
// `-PlibrariesOf` reads these versions from one of the BOMs, at the BOM's version in the catalog, and
// pins them on the test runtime classpath of the modules below: Jackson and Flyway, which every BOM
// manages, and the connection pool, the JDBC drivers and Caffeine where it does. Compilation, the
// POMs and the test libraries do not change.
//
//     ./gradlew frameworkLibrariesTest -PlibrariesOf=quarkus
//
// The `framework-libraries` job (.github/workflows/framework-libraries.yml) runs it once per BOM.
val frameworkBoms =
    mapOf(
        "spring-boot" to
            "org.springframework.boot:spring-boot-dependencies:${libs.versions.spring.boot.get()}",
        "quarkus" to "io.quarkus:quarkus-bom:${libs.versions.quarkus.asProvider().get()}",
        "micronaut" to
            "io.micronaut.platform:micronaut-platform:${libs.versions.micronaut.platform.get()}")
val librariesOf =
    providers.gradleProperty("librariesOf").orNull?.also {
        if (it !in frameworkBoms) {
            throw GradleException("-PlibrariesOf must be one of ${frameworkBoms.keys}, not '$it'")
        }
    }
// The libraries read from the BOM; the first group fails the build when the BOM does not manage it.
val requiredFrameworkLibraries =
    listOf(
        "com.fasterxml.jackson.core:jackson-annotations",
        "com.fasterxml.jackson.core:jackson-core",
        "com.fasterxml.jackson.core:jackson-databind",
        "com.fasterxml.jackson.datatype:jackson-datatype-jsr310",
        "org.flywaydb:flyway-core",
        "org.flywaydb:flyway-database-postgresql")
val optionalFrameworkLibraries =
    listOf(
        "com.github.ben-manes.caffeine:caffeine",
        "com.zaxxer:HikariCP",
        "org.postgresql:postgresql",
        "org.xerial:sqlite-jdbc")
val frameworkLibrariesModules =
    listOf(
        ":streamrune-core",
        ":streamrune-runtime",
        ":streamrune-test",
        ":streamrune-postgres",
        ":streamrune-sqlite",
        ":streamrune-crypto:streamrune-crypto-api",
        ":streamrune-crypto:streamrune-postgres-crypto",
        ":streamrune-crypto:streamrune-sqlite-crypto")

subprojects {
    apply(plugin = "java-library")
    apply(plugin = "jacoco")
    apply(plugin = "com.diffplug.spotless")

    group = "org.streamrune"
    // The development default is the preview version that CI publishes to the Central Portal
    // snapshot repository on every push to main (.github/workflows/publish-snapshot.yml). A release
    // passes -PreleaseVersion=<version>, which always wins. The pull request that prepares a release
    // moves this default to a -SNAPSHOT that sorts above it, together with the version the README's
    // "Preview builds" names (ReleaseStatusTest holds the two equal and the default above a dated
    // release; Publish Snapshot refuses a version below a tagged release); the header of
    // .github/workflows/release.yml lists the steps.
    version = (project.findProperty("releaseVersion") as String?) ?: "1.2.0-SNAPSHOT"

    java {
        toolchain {
            languageVersion.set(JavaLanguageVersion.of(25))
        }
    }

    // Retain method parameter names in the bytecode (javac -parameters). Spring Boot enables this
    // by default; the framework was not, so the shipped Spring MVC controllers' `@PathVariable
    // String streamId` could not bind by name in a consumer app (Spring MVC reads the parameter
    // name reflectively) and every request 400'd. -parameters makes name-based binding work for any
    // consumer without forcing explicit `@PathVariable("name")` on every annotation.
    tasks.withType<JavaCompile>().configureEach {
        options.compilerArgs.add("-parameters")
    }

    // A module with a module-info.java requires transitively every module its exported signatures
    // name, so that an application module that requires it alone compiles against those
    // signatures. javac's `exports` lint reports an exported signature whose type the requiring
    // module would not read; -Werror makes the report fail the compilation of the module's main
    // sources. The lint `requires-transitive-automatic` is off: a module of this build or a
    // library without a module-info.java (streamrune-runtime, the AWS SDK) is an automatic module,
    // and requiring it transitively is the intended reading, not a mistake.
    if (file("src/main/java/module-info.java").exists()) {
        tasks.named<JavaCompile>("compileJava") {
            options.compilerArgs.addAll(
                listOf("-Xlint:exports", "-Xlint:-requires-transitive-automatic", "-Werror"))
        }
    }

    // NOTE: no --enable-preview. The codebase uses only finalized Java 25 features
    // (ScopedValue, virtual threads). Compiling a published library with preview
    // enabled would flag every class file as preview, making the artifacts loadable
    // ONLY on exactly JDK 25 and only with --enable-preview — unacceptable for
    // consumers. If a preview API is ever needed, scope the flag to that module's
    // test compilation, never to published main sources.

    tasks.withType<Test> {
        useJUnitPlatform()
        // The JVM the task runs its tests on: its toolchain's, or Gradle's own when it has none.
        // streamrune-runtime's graalJitGuardTest runs with the flags of its own choosing and
        // without the coverage report, whose task would run the module's whole test task after it.
        val testJvmVersion =
            javaLauncher.orNull?.metadata?.jvmVersion ?: System.getProperty("java.vm.version")
        val guardOnly = name == "graalJitGuardTest"
        if (!guardOnly && testJvmVersion.contains("jvmci", ignoreCase = true)) {
            jvmArgs(jvmciCompilerOffJvmArgs)
        }
        systemProperty("streamrune.test.expectGraalJitGuard", expectedGraalJitGuard)
        if (virtualThreadReadSeconds != null) {
            systemProperty("streamrune.test.virtualThreadReadSeconds", virtualThreadReadSeconds)
        }
        if (!quickCheckOnly && !guardOnly) {
            finalizedBy(tasks.named("jacocoTestReport"))
        }
        // A declared output, so a result served UP-TO-DATE or from the build cache keeps the
        // summary of the run that produced it.
        val summary = layout.buildDirectory.file(TestSummary.fileName(name))
        outputs.file(summary).withPropertyName("testSummary")
        // Local vals: the listener and the onlyIf spec are stored in the configuration cache and
        // capture plain values and the service provider, never the script or the project.
        val runs = testRuns
        val taskPath = path
        addTestListener(TestSummary.Listener(taskPath, summary.get().asFile, runs))
        usesService(runs)
        // Gradle evaluates the spec once the task's dependencies have succeeded, before it decides
        // whether to run the tests or reuse their result: the task runs in this build. A test task
        // whose test sources do not compile, or that the build stopped before, never gets here.
        // This spec stays the task's last: Gradle checks a task's specs in the order they were
        // added, whether the task is enabled first, and stops at the first that is false, so a spec
        // a module's build file added after this one could skip a task already recorded as run, and
        // the summary would count the task's last result. A test task that a condition skips sets
        // `enabled` instead; replacing the specs (`setOnlyIf`) would drop this one.
        onlyIf("it records that it runs in this build") {
            runs.get().ran(taskPath)
            true
        }
        // Every test run ends with the one-line summary of the root project's `testSummary`.
        finalizedBy(":testSummary")
    }

    listOf("check", "build").forEach { tasks.named(it) { finalizedBy(":testSummary") } }

    if (librariesOf != null && project.path in frameworkLibrariesModules) {
        // Resolved apart from the module's own dependencies: beside them, Gradle raises a version
        // the BOM manages through another BOM to the one the module asks for.
        val librariesOfBom =
            configurations.create("librariesOfBom") {
                isCanBeConsumed = false
                attributes { attribute(Usage.USAGE_ATTRIBUTE, objects.named(Usage.JAVA_RUNTIME)) }
            }
        dependencies {
            librariesOfBom(enforcedPlatform(frameworkBoms.getValue(librariesOf)))
            (requiredFrameworkLibraries + optionalFrameworkLibraries).forEach { librariesOfBom(it) }
        }
        val bomVersions =
            librariesOfBom.incoming.resolutionResult.rootComponent.map { root ->
                root.dependencies
                    .filterIsInstance<org.gradle.api.artifacts.result.ResolvedDependencyResult>()
                    .mapNotNull { it.selected.moduleVersion }
                    .associate { "${it.group}:${it.name}" to it.version }
                    .filterKeys { it in requiredFrameworkLibraries + optionalFrameworkLibraries }
                    .also { managed ->
                        val missing = requiredFrameworkLibraries - managed.keys
                        if (missing.isNotEmpty()) {
                            throw GradleException("The BOM of $librariesOf does not manage $missing")
                        }
                    }
            }
        configurations.named("testRuntimeClasspath") {
            resolutionStrategy.eachDependency {
                bomVersions.get()["${requested.group}:${requested.name}"]?.let {
                    useVersion(it)
                    because("the version the BOM of $librariesOf manages")
                }
            }
        }
    }

    // The PostgreSQL-backed modules compile the shared PostgresTestImage into their tests and
    // forward -PpostgresImage to every test JVM they start (the broker-tagged e2e task included).
    if (project.path in postgresBackedModules) {
        the<SourceSetContainer>()["test"].java.srcDir(rootProject.file("gradle/test-support"))
        // Spotless refuses a target outside the project directory, and the shared directory is
        // outside every module's: pin the format target to the module's own sources here, and
        // format the shared directory from the root project (the `spotless` block at the bottom).
        configure<com.diffplug.gradle.spotless.SpotlessExtension> {
            java { target("src/**/*.java") }
        }
        tasks.withType<Test>().configureEach {
            val postgresImage = providers.gradleProperty("postgresImage").orElse("")
            // A task input, not just a system property: with the build cache on, a run against
            // postgres:17-alpine must never be satisfied by an UP-TO-DATE or FROM-CACHE result
            // produced against 18 (that would "prove" the supported range without a single
            // 17 container having started), and vice versa.
            inputs.property("postgresImage", postgresImage)
            val image = postgresImage.get()
            if (image.isNotBlank()) {
                systemProperty("streamrune.test.postgres.image", image)
            }
        }
    }

    tasks.withType<JacocoReport> {
        dependsOn(tasks.named("test"))
        reports {
            xml.required.set(true)
            html.required.set(true)
        }
    }

    // 80% per-module instruction AND branch coverage. The spring-boot-starter
    // module is exempt since it is thin scaffolding with no logic to test.
    val exemptedPaths = setOf(
        ":streamrune-integration:streamrune-spring-boot-starter")
    if (project.path !in exemptedPaths) {
        tasks.withType<JacocoCoverageVerification> {
            dependsOn(tasks.named("test"))
            violationRules {
                rule {
                    limit {
                        counter = "INSTRUCTION"
                        value = "COVEREDRATIO"
                        minimum = "0.80".toBigDecimal()
                    }
                }
                rule {
                    limit {
                        counter = "BRANCH"
                        value = "COVEREDRATIO"
                        minimum = "0.80".toBigDecimal()
                    }
                }
            }
        }

        tasks.named("check") {
            dependsOn(tasks.named("jacocoTestCoverageVerification"))
        }
    }

    // ── `check` compiles EVERY source set, not just main + test ──────────
    //
    // `build` = `assemble` + `check`. `assemble` reaches only what the published artifacts need
    // and `check` only what `test` needs, so an AUXILIARY source set — one that no other task
    // consumes — is compiled by nothing in the default graph. Measured, not assumed: a dry run
    // of `build spotlessCheck` scheduled 436 tasks and exactly zero of them were a jmh task; the
    // only compile tasks in the entire graph were `compileJava` and `compileTestJava`, one pair
    // per module.
    //
    // That is how :streamrune-runtime's `src/jmh` sat broken for months — five javac errors,
    // stale against the strict-typed Command/AggregateId API — underneath a build that was
    // green end to end. No CI run would ever have reported it, because `compileJmhJava` was
    // never in the graph to fail.
    //
    // Depending on the LIVE `withType<JavaCompile>()` collection rather than a hand-listed set
    // of task names is the whole point: a source set added later is gated automatically, with
    // no second edit here to forget. This gates COMPILATION only — running the benchmarks
    // (`jmh`) stays on demand, since they assert nothing and are slow. It also deliberately does
    // not pull in `jmhJar`, the one JMH task that is incompatible with the configuration cache
    // (see streamrune-runtime/build.gradle.kts): `compileJmhJava` and the JMH bytecode generator
    // both store the configuration cache cleanly, so `check` keeps its cache.
    tasks.named("check") {
        dependsOn(tasks.withType<JavaCompile>())
    }

    // ── JMH benchmarks ────────────────────────────────────────────────────────────────────────
    //
    // The modules of jmhModules apply the JMH plugin in their build files and share this setup:
    //
    //   - `jmh` writes its results as JSON to build/results/jmh/results.json, the file the nightly
    //     benchmark workflow (.github/workflows/benchmark.yml) collects, and fails on a benchmark
    //     that throws instead of leaving it out of the results.
    //   - `-PbenchCi` forces one mode and unit on every benchmark, average time in microseconds, so
    //     that every result the workflow records is a time per operation where smaller is better,
    //     and the short settings below (two forks, three warmup and five measurement iterations of
    //     one second). It also leaves out the A/B evidence of PerfCandidatesBenchmark, which is no
    //     regression baseline, and narrows streamrune-postgres's PostgresAppendContentionBenchmark
    //     to a nightly-sized subset: its one- and four-thread append methods, with the parameters
    //     synchronousCommit=on and appendWrites plain and all (no other benchmark declares those
    //     two parameters), and not its probes, which run no framework code and would judge the
    //     runner. Without the property every benchmark runs with its own annotations.
    //   - `-PjmhIncludes=<regex>` runs only the benchmarks whose name matches, for example
    //     `./gradlew :streamrune-runtime:jmh -PjmhIncludes=ProjectionRunnerBenchmark`.
    //   - `jmhSmokeTest`, part of `check`, runs the JUnit smoke tests in src/jmh: each invokes the
    //     benchmark methods twice against a real @Setup state, outside the harness, to catch a
    //     benchmark that compiles but throws or measures a degenerate state. Its JaCoCo agent data
    //     is in no report (the coverage gate reads `test` only), so only the summary finalizes it,
    //     as for docLintTest.
    //   - The `jmh` tasks of the modules run one after another, in the order of jmhModules.
    //   - `jmhJar` holds a Project reference in a task action and cannot be stored in the
    //     configuration cache. Declared incompatible, a `jmh` invocation runs without the
    //     configuration cache instead of failing; `check` compiles src/jmh through
    //     `compileJmhJava` (above), which stores cleanly, so `check` keeps its cache.
    pluginManager.withPlugin("me.champeau.jmh") {
        if (project.path !in jmhModules) {
            throw GradleException("${project.path} applies the JMH plugin but is not in jmhModules")
        }
        val benchCi = providers.gradleProperty("benchCi").isPresent
        val jmhIncludes = providers.gradleProperty("jmhIncludes").orNull
        extensions.configure<me.champeau.jmh.JmhParameters>("jmh") {
            resultFormat.set("JSON")
            resultsFile.set(layout.buildDirectory.file("results/jmh/results.json"))
            failOnError.set(true)
            if (jmhIncludes != null) {
                includes.set(listOf(jmhIncludes))
            }
            if (benchCi) {
                benchmarkMode.set(listOf("avgt"))
                timeUnit.set("us")
                fork.set(2)
                warmupIterations.set(3)
                warmup.set("1s")
                iterations.set(5)
                timeOnIteration.set("1s")
                excludes.set(
                    listOf(
                        "PerfCandidatesBenchmark",
                        "ProjectionRunnerBenchmark\\.processBatchWithRows$",
                        "PostgresAppendContentionBenchmark\\.(appendThreads(16|32)|probe\\w+)$"))
                benchmarkParameters.put(
                    "synchronousCommit", objects.listProperty<String>().value(listOf("on")))
                benchmarkParameters.put(
                    "appendWrites", objects.listProperty<String>().value(listOf("plain", "all")))
            }
        }

        val catalog = rootProject.the<VersionCatalogsExtension>().named("libs")
        dependencies {
            "jmhImplementation"(catalog.findLibrary("jmh-core").get())
            "jmhAnnotationProcessor"(catalog.findLibrary("jmh-generator-annprocess").get())
            "jmhImplementation"(platform(catalog.findLibrary("junit-bom").get()))
            "jmhImplementation"("org.junit.jupiter:junit-jupiter")
            "jmhImplementation"(catalog.findLibrary("assertj-core").get())
            "jmhRuntimeOnly"("org.junit.platform:junit-platform-launcher")
        }

        // The fat jar copies every input's files, and of a path that several inputs carry, a reader
        // of the jar sees one copy: the META-INF/services files of the libraries shadow one another,
        // and run with `java -jar` a benchmark finds no JDBC driver and Flyway no database support.
        // After the copy, each services file in the jar holds the union of that file's provider
        // lines across every input the jar was built from. Rewriting the jar keeps one entry per
        // path, the copy a reader saw before; the check after it fails the task if an entry is lost.
        tasks.named<Jar>("jmhJar") {
            notCompatibleWithConfigurationCache(
                "me.champeau.jmh's jmhJar holds a Project reference; benchmarks are an on-demand task")
            doLast {
                val providersByService = sortedMapOf<String, LinkedHashSet<String>>()
                (source as FileTree).matching { include("META-INF/services/*") }.visit {
                    if (!isDirectory) {
                        val text = open().bufferedReader().use { it.readText() }
                        val lines = providersByService.getOrPut(name) { linkedSetOf() }
                        text.lineSequence()
                            .map { it.substringBefore('#').trim() }
                            .filter { it.isNotEmpty() }
                            .forEach { lines.add(it) }
                    }
                }
                val archive = archiveFile.get().asFile
                fun entryNames() = ZipFile(archive).use { zip -> zip.entries().asSequence().map { it.name }.toSet() }
                val namesBefore = entryNames()
                FileSystems.newFileSystem(archive.toPath()).use { jar ->
                    providersByService.forEach { (service, providers) ->
                        val entry = jar.getPath("META-INF/services", service)
                        Files.writeString(entry, providers.joinToString("\n", postfix = "\n"))
                    }
                }
                val lost = namesBefore - entryNames()
                if (lost.isNotEmpty()) {
                    throw GradleException("Merging the service files lost ${lost.size} entries of $archive: ${lost.take(5)}")
                }
            }
        }

        // The JMH source set compiles against the test classes (the plugin's includeTests), and the
        // `jmh` task runs with them, but its runtime classpath does not carry them: the smoke tests
        // add them, so a benchmark can use what the module's tests share, such as PostgresTestImage.
        val sourceSets = the<SourceSetContainer>()
        val jmhSourceSet = sourceSets["jmh"]
        val testOutput = sourceSets["test"].output
        val jmhSmokeTest =
            tasks.register<Test>("jmhSmokeTest") {
                description =
                    "Runs each JMH benchmark method twice outside the JMH harness (the smoke tests " +
                        "in src/jmh) to catch a benchmark that compiles but breaks on a real invocation."
                group = "verification"
                testClassesDirs = jmhSourceSet.output.classesDirs
                classpath = jmhSourceSet.runtimeClasspath + testOutput
                useJUnitPlatform()
                setFinalizedBy(listOf(":testSummary"))
            }
        tasks.named("check") { dependsOn(jmhSmokeTest) }

        val earlierJmhModules = jmhModules.takeWhile { it != project.path }
        tasks.named("jmh") { mustRunAfter(earlierJmhModules.map { "$it:jmh" }) }
    }

    repositories {
        mavenCentral()
    }

    dependencies {
        val libs = rootProject.the<VersionCatalogsExtension>().named("libs")
        testImplementation(platform(libs.findLibrary("junit-bom").get()))
        testImplementation("org.junit.jupiter:junit-jupiter")
        testRuntimeOnly("org.junit.platform:junit-platform-launcher")
        testImplementation(libs.findLibrary("archunit").get())
        testImplementation(libs.findLibrary("archunit-junit5").get())
    }

    // `check` runs spotlessCheck (Spotless's default), so `build` fails on a formatting violation;
    // the pre-commit hook runs the same check before every commit.
    configure<com.diffplug.gradle.spotless.SpotlessExtension> {
        java {
            googleJavaFormat("1.34.1")
            removeUnusedImports()
        }
    }

    // Every non-`java.*` module named in a module-info.java `requires` clause must be
    // reachable from this module's `api` configuration — i.e. published at POM `compile` scope.
    //
    // Why `api` and not merely "on the compile classpath": a consumer's `requires <this module>`
    // makes javac resolve this module's ENTIRE `requires` graph on the COMPILE module path, and a
    // plain (non-transitive) `requires` is just as compile-visible to the resolver as a transitive
    // one. Gradle maps `implementation` to POM `runtime` scope, so a dependency declared that way
    // is absent from a consumer's compile module path and javac aborts with "module not found" —
    // a failure the library's own build can never see, because its own module-info compiles fine
    // against its own `implementation` classpath. That asymmetry is exactly why this needs a gate
    // rather than a convention: the defect is invisible on this side of the publish boundary.
    //
    // Precise by construction: rather than mapping coordinates to module names by hand (a table
    // that would rot the moment a dependency is renamed), it resolves the real `api` graph and
    // asks java.lang.module.ModuleFinder for each artifact's actual module name — explicit
    // (module-info.class) or automatic (Automatic-Module-Name, else the filename). So it catches
    // all three shapes of the defect at once: declared `implementation`, declared `runtimeOnly`,
    // and not declared at all (arriving transitively).
    //
    // `requires static` is deliberately exempt: an optional compile-only dependency is absent from
    // the consumer's module path BY DESIGN and javac tolerates it.
    // Deferred to afterEvaluate: this module's own build.gradle.kts (a SEPARATE script,
    // evaluated AFTER this subprojects{} block runs) is what actually calls
    // implementation(project(...)) / api(project(...)); reading
    // configurations.getByName("implementation").dependencies any earlier always sees an
    // empty set (the check's own first version silently no-opped on every module until this
    // was caught by re-running it against the still-unfixed postgres-crypto module).
    project.afterEvaluate {
        val moduleDescriptor = file("src/main/java/module-info.java")
        val hasModuleDescriptor = moduleDescriptor.exists()
        val modularApiPath: FileCollection? =
            if (hasModuleDescriptor) {
                configurations.create("modularApiPath") {
                    isCanBeResolved = true
                    isCanBeConsumed = false
                    description = "Resolves exactly what `api` publishes, for verifyModularApiScopes."
                    extendsFrom(configurations.getByName("api"))
                    attributes {
                        attribute(Usage.USAGE_ATTRIBUTE, objects.named(Usage::class.java, Usage.JAVA_API))
                        attribute(
                            Category.CATEGORY_ATTRIBUTE,
                            objects.named(Category::class.java, Category.LIBRARY))
                        attribute(
                            LibraryElements.LIBRARY_ELEMENTS_ATTRIBUTE,
                            objects.named(LibraryElements::class.java, LibraryElements.JAR))
                        attribute(
                            Bundling.BUNDLING_ATTRIBUTE,
                            objects.named(Bundling::class.java, Bundling.EXTERNAL))
                    }
                }
            } else {
                null
            }

        // This module's own NON-`api` project dependencies, computed at
        // configuration time from the DECLARED dependency sets (nothing resolved) so the check works
        // whether or not this module ships a module-info.java. See the doLast below.
        //
        // `compileOnly` project deps are unioned in alongside `implementation` ones — a
        // `compileOnly` project dependency is invisible in the published POM ENTIRELY (not even at
        // `runtime` scope, which `implementation` at least gets), so a public supertype leaking from
        // one is strictly worse than the `implementation` case, and a check of `implementation`
        // alone would not see it (a compileOnly(project(":streamrune-runtime")) in
        // streamrune-postgres, for example, would leak through PostgresNotificationSubscription /
        // HybridEventSubscription).
        val nonApiProjectDepPaths: Set<String> =
            (configurations.getByName("implementation").dependencies
                .withType(ProjectDependency::class.java).map { it.path }.toSet() +
                configurations.getByName("compileOnly").dependencies
                    .withType(ProjectDependency::class.java).map { it.path }.toSet()) -
                configurations.getByName("api").dependencies
                    .withType(ProjectDependency::class.java).map { it.path }.toSet()
        val ownMainJavaDir = file("src/main/java")
        val depMainJavaDirsByPath: Map<String, File> =
            nonApiProjectDepPaths.associateWith { path ->
                project(path).projectDir.resolve("src/main/java")
            }

        val verifyModularApiScopes = tasks.register("verifyModularApiScopes") {
            description = "Fails when a module-info `requires`, or a public type's supertype, is " +
                "not reachable from this module's `api` path."
            group = "verification"
            val descriptor = moduleDescriptor
            val apiPath: FileCollection? = modularApiPath
            val label = project.path
            // Hoisted out of doLast: `Task.project` cannot be invoked at execution time under the
            // configuration cache, so anything derived from it must be captured here instead.
            val projectName = project.name
            val projectDirAtConfigTime = project.projectDir
            val report = layout.buildDirectory.file("reports/modular-api-scopes.txt")
            if (hasModuleDescriptor) {
                inputs.file(descriptor).withPropertyName("moduleDescriptor")
                inputs.files(apiPath!!).withPropertyName("modularApiPath")
            }
            if (ownMainJavaDir.exists()) {
                inputs.dir(ownMainJavaDir).withPropertyName("ownMainJavaDir")
            }
            inputs.property(
                "nonApiProjectDepPaths", nonApiProjectDepPaths.sorted())
            depMainJavaDirsByPath.forEach { (path, dir) ->
                if (dir.exists()) {
                    inputs.dir(dir).withPropertyName("depMainJavaDir-" + path.replace(":", "_"))
                }
            }
            outputs.file(report).withPropertyName("report")
            doLast {
                val problems = mutableListOf<String>()
                var moduleInfoReport = ""

                if (hasModuleDescriptor) {
                    // Strip block and line comments first: a prose comment mentioning "requires" must
                    // not be parsed as a clause (the aws-kms descriptor has one).
                    val source = descriptor.readText()
                        .replace(Regex("""/\*.*?\*/""", RegexOption.DOT_MATCHES_ALL), " ")
                        .replace(Regex("""//[^\n]*"""), " ")
                    val required = Regex("""\brequires\b([^;{}]*);""").findAll(source)
                        .map { it.groupValues[1].trim().split(Regex("""\s+""")) }
                        .filterNot { it.contains("static") }
                        .map { it.last() }
                        .filterNot { it == "java.base" || it.startsWith("java.") || it.startsWith("jdk.") }
                        .toSet()

                    val jars = apiPath!!.files.filter { it.exists() }.map { it.toPath() }
                    val available: Set<String> = try {
                        ModuleFinder.of(*jars.toTypedArray())
                            .findAll().map { ref -> ref.descriptor().name() }.toSet()
                    } catch (e: FindException) {
                        throw GradleException(
                            "$label: could not read the module names on the `api` path " +
                                "($jars): ${e.message}", e)
                    }

                    val missing: List<String> = required.filterNot { available.contains(it) }.sorted()
                    moduleInfoReport =
                        "module: $label\nrequires: ${required.sorted()}\n" +
                            "api-path modules: ${available.sorted()}\nmissing: $missing\n"
                    if (missing.isNotEmpty()) {
                        problems.add(
                            "$label declares `requires` for $missing in module-info.java, but " +
                                "none of them is reachable from its `api` configuration — so the " +
                                "published POM lists them at `runtime` scope (or not at all) and a " +
                                "consumer that `requires` this module will fail to COMPILE with " +
                                "\"module not found\". Declare each as `api(...)` in " +
                                "${projectName}/build.gradle.kts, or drop the `requires` (or make " +
                                "it `requires static` if it is genuinely optional). Modules on the " +
                                "api path: ${available.sorted()}")
                    }
                }

                // A PUBLIC type in this module whose supertype
                // (extends/implements) is declared by a non-`api` (`implementation` or
                // `compileOnly`) project dependency — see the helpers above for why that breaks a
                // consumer's compile (or, for `compileOnly`, omits the dependency from the published
                // POM entirely). No module-info required.
                if (nonApiProjectDepPaths.isNotEmpty() && ownMainJavaDir.exists()) {
                    val exportedNamesByDep: Map<String, Set<String>> =
                        depMainJavaDirsByPath.mapValues { (_, dir) ->
                            if (dir.exists()) PublicSupertypeScopeCheck.publicTopLevelTypeNames(dir) else emptySet()
                        }
                    val offenders = mutableListOf<String>()
                    PublicSupertypeScopeCheck.publicSupertypeReferences(ownMainJavaDir).forEach { ref ->
                        exportedNamesByDep.forEach { (depPath, exportedNames) ->
                            val leaked = ref.supertypes.intersect(exportedNames)
                            if (leaked.isNotEmpty()) {
                                offenders.add(
                                    "  ${ref.file.relativeTo(projectDirAtConfigTime)}: public type " +
                                        "`${ref.typeName}` extends/implements ${leaked.sorted()} " +
                                        "from `$depPath`")
                            }
                        }
                    }
                    if (offenders.isNotEmpty()) {
                        problems.add(
                            "$label: public type(s) expose a supertype from a project dependency " +
                                "that is not `api`-scoped (declared `implementation`, publishing at " +
                                "Maven `runtime` scope, or `compileOnly`, absent from the published " +
                                "POM entirely), so a consumer referencing the type directly fails to " +
                                "COMPILE. Declare the dependency `api(...)` " +
                                "in ${projectName}/build.gradle.kts instead:\n" +
                                offenders.sorted().joinToString("\n"))
                    }
                }

                report.get().asFile.parentFile.mkdirs()
                report.get().asFile.writeText(
                    moduleInfoReport +
                        "non-api project deps (implementation + compileOnly): ${nonApiProjectDepPaths.sorted()}\n" +
                        "problems: ${problems.size}\n")
                if (problems.isNotEmpty()) {
                    throw GradleException(problems.joinToString("\n\n"))
                }
            }
        }
        tasks.named("check") { dependsOn(verifyModularApiScopes) }
    }
    // Maven publishing — all modules except umbrella parents and test-only modules.
    // :streamrune-integration, :streamrune-crypto and :streamrune-outbox are umbrella
    // subprojects that group their children. None declares Java sources of its
    // own, so excluding them keeps the publish set at exactly the leaf artifacts.
    //
    // :streamrune-integration:streamrune-e2e is a test-only module with NO main
    // sources (end-to-end crash-recovery tests). Publishing it would upload an
    // empty org.streamrune:streamrune-e2e jar to Maven Central — immutable
    // pollution — so it is excluded here alongside the umbrella parents.
    // :streamrune-integration:streamrune-quarkus-it is test-only too: a Quarkus application the
    // Quarkus Gradle plugin builds and starts on streamrune-quarkus; so is
    // :streamrune-integration:streamrune-quarkus-headless-it, the same without the optional
    // extensions, and :streamrune-integration:streamrune-quarkus-classic-it, the same with RESTEasy
    // Classic in the place of Quarkus REST.
    // :streamrune-integration:streamrune-integration-tck holds what the three integrations' TESTS
    // share (the configuration oracle); it is test infrastructure, not an API, and is excluded too.
    // (The Spring Boot starter, also sources-free, IS published on purpose: a
    // starter is a dependency-aggregator POM, the standard Spring Boot pattern.)
    val umbrellaPaths =
        setOf(
            ":streamrune-integration",
            ":streamrune-crypto",
            ":streamrune-outbox",
            ":streamrune-integration:streamrune-e2e",
            ":streamrune-integration:streamrune-quarkus-it",
            ":streamrune-integration:streamrune-quarkus-headless-it",
            ":streamrune-integration:streamrune-quarkus-classic-it",
            ":streamrune-integration:streamrune-integration-tck")
    if (project.path !in umbrellaPaths) {
        // ── Every published jar carries a stable JPMS module name ────────────────
        //
        // Four modules ship a real module-info.java; the other fourteen carry the
        // `Automatic-Module-Name` of the map below. Without it, a jar's module name is derived
        // from its file name (streamrune.runtime, streamrune.postgres, …): it changes whenever an
        // artifactId is renamed or a build repackages the jar, and every consumer's `requires`
        // breaks with it. The modules carrying the entry-point API an application needs
        // (StreamRune, PostgresEventStoreFactory, the three integrations) are among the fourteen.
        //
        // A mechanical `project.name` transform ("streamrune-" prefix stripped, '-' -> '.') is
        // deliberately not used. It disagrees with both the explicit module names and the real
        // package roots — streamrune-crypto-api would become org.streamrune.crypto.api (its
        // module-info says org.streamrune.crypto), streamrune-postgres-crypto would become
        // org.streamrune.postgres.crypto (its package is org.streamrune.crypto.postgres, and the
        // derived name reads as a sub-namespace of the unrelated streamrune-postgres module),
        // streamrune-integration-api would gain a trailing segment its package does not have, and
        // the *-outbox / *-crypto backends would get their segments in reverse order
        // (org.streamrune.kafka.outbox for the package org.streamrune.outbox.kafka). Worse, a derived name is exactly what wrong-outcome (b) is about:
        // it changes when the artifactId changes. This map is the module name as a deliberate,
        // reviewable API decision, in one place, decoupled from the artifact id. Each entry is the
        // module's real root package.
        //
        // The `require` below is the gate for a NEW published module: it cannot ship without
        // either a module-info.java or an entry here, and never both (two sources of truth for one
        // name). verifyStableModuleName re-checks the assembled jar, so an override of the `jar`
        // task cannot quietly drop the attribute.
        val automaticModuleNames = mapOf(
            ":streamrune-runtime" to "org.streamrune.runtime",
            ":streamrune-postgres" to "org.streamrune.postgres",
            ":streamrune-sqlite" to "org.streamrune.sqlite",
            ":streamrune-integration:streamrune-integration-api" to "org.streamrune.integration",
            ":streamrune-integration:streamrune-spring" to "org.streamrune.spring",
            ":streamrune-integration:streamrune-quarkus" to "org.streamrune.quarkus",
            ":streamrune-integration:streamrune-micronaut" to "org.streamrune.micronaut",
            ":streamrune-integration:streamrune-spring-boot-starter"
                to "org.streamrune.spring.boot.starter",
            ":streamrune-crypto:streamrune-filesystem-crypto" to "org.streamrune.crypto.filesystem",
            ":streamrune-crypto:streamrune-postgres-crypto" to "org.streamrune.crypto.postgres",
            ":streamrune-crypto:streamrune-sqlite-crypto" to "org.streamrune.crypto.sqlite",
            ":streamrune-crypto:streamrune-vault-crypto" to "org.streamrune.crypto.vault",
            ":streamrune-outbox:streamrune-kafka-outbox" to "org.streamrune.outbox.kafka",
            ":streamrune-outbox:streamrune-rabbitmq-outbox" to "org.streamrune.outbox.rabbitmq")

        val hasModuleInfo = file("src/main/java/module-info.java").exists()
        val automaticModuleName = automaticModuleNames[project.path]
        require(hasModuleInfo != (automaticModuleName != null)) {
            if (hasModuleInfo) {
                "Published module ${project.path} has BOTH a module-info.java and an entry in " +
                    "automaticModuleNames (build.gradle.kts). The module name must have one " +
                    "source of truth: drop the map entry — an explicit module descriptor wins " +
                    "and Automatic-Module-Name would be ignored anyway."
            } else {
                "Published module ${project.path} has neither a module-info.java nor an entry in " +
                    "automaticModuleNames (build.gradle.kts), so its JPMS module name would be " +
                    "derived from the jar FILE NAME — a published API that changes whenever the " +
                    "artifactId does, and one that jlink refuses. Add an entry naming the " +
                    "module's root package."
            }
        }

        val projectVersion = version.toString()

        tasks.named<Jar>("jar") {
            manifest {
                attributes(
                    "Implementation-Title" to project.name,
                    "Implementation-Version" to projectVersion,
                    // Machine-readable licence signal for the SCA scanners that read a jar's
                    // manifest instead of resolving its POM. BUSL-1.1 is the SPDX short identifier
                    // for Business Source License 1.1 (the <name> the POM declares, verbatim).
                    "SPDX-License-Identifier" to "BUSL-1.1")
                if (automaticModuleName != null) {
                    attributes("Automatic-Module-Name" to automaticModuleName)
                }
            }
        }

        // ── Every published archive carries the licence texts ──────────────────────
        //
        // BSL 1.1's own Terms require "You must conspicuously display this License on each original
        // or modified copy of the Licensed Work". Without this block every published archive would
        // hold exactly two META-INF entries — the directory and MANIFEST.MF — and, since the
        // sources carry no per-file licence headers (and spotless no licenseHeaderFile rule), the
        // sources jar would carry nothing either. That would leave the POM as the sole licence
        // signal in the entire distribution, and make LICENSE-COMMERCIAL.md — which the POM's
        // <comments> tells a reader to consult — a pointer to a file no artifact contains. All
        // three texts ship inside every archive, so the grant is readable from the artifact alone,
        // offline, with no network round-trip.
        //
        // The three archives the `maven` publication ships come from three different mechanisms:
        // `jar` from the `java` plugin, `sourcesJar` from java.withSourcesJar() (which vanniktech's
        // SourcesJar.Sources() calls), and `plainJavadocJar` from its JavadocJar.Javadoc() — see
        // the JavaLibrary(...) declaration below, which is what fixes these three names.
        //
        // The type MUST be spelled `org.gradle.jvm.tasks.Jar`, not the bare `Jar` the Kotlin DSL
        // resolves. Gradle has two Jar classes: org.gradle.jvm.tasks.Jar, and the narrower
        // org.gradle.api.tasks.bundling.Jar that extends it and is what a build script's default
        // imports bind `Jar` to. `jar` and `sourcesJar` are the narrow subtype, but plainJavadocJar
        // is a com.vanniktech.maven.publish.tasks.JavadocJar, which extends the WIDE one — so
        // `withType<Jar>()` would silently match two of the three and the javadoc jar would ship
        // with no licence at all (its only META-INF entry would be MANIFEST.MF).
        //
        // Filtered by name rather than taking every Jar in the project, because not every Jar is
        // published: :streamrune-runtime's JMH plugin contributes a `jmhJar`, which is a local
        // benchmarking artifact that no publication ships. Sweeping it in would make `check`
        // depend on its output, and `jmhJar` cannot be stored in the configuration cache (it holds
        // a Project reference) — so a licensing rule would have cost the whole build its
        // configuration cache. src/jmh is still gated, just via `compileJmhJava` instead: see
        // the compile-every-source-set rule above. A name filter is safe here precisely because
        // verifyLicenseFilesPackaged below asserts all three classifiers were found: renaming or
        // dropping one of these tasks fails loudly instead of quietly shipping an unlicensed
        // archive.
        val licenseTexts =
            listOf(
                rootProject.file("LICENSE"),
                rootProject.file("NOTICE"),
                rootProject.file("LICENSE-COMMERCIAL.md"))
        val publishedArchives =
            tasks.withType<org.gradle.jvm.tasks.Jar>().matching {
                it.name in setOf("jar", "sourcesJar", "plainJavadocJar")
            }
        publishedArchives.configureEach {
            metaInf {
                from(licenseTexts)
            }
        }

        val verifyStableModuleName = tasks.register("verifyStableModuleName") {
            description = "Fails when the published jar declares no stable JPMS module name."
            group = "verification"
            val jarFile = tasks.named<Jar>("jar").flatMap { it.archiveFile }
            val expected = automaticModuleName
            val label = project.path
            val report = layout.buildDirectory.file("reports/stable-module-name.txt")
            inputs.file(jarFile).withPropertyName("jar")
            outputs.file(report).withPropertyName("report")
            doLast {
                val file = jarFile.get().asFile
                ZipFile(file).use { zip ->
                    val modular = zip.getEntry("module-info.class") != null
                    val declared = zip.getEntry("META-INF/MANIFEST.MF")?.let { entry ->
                        zip.getInputStream(entry).use { input ->
                            Manifest(input).mainAttributes.getValue("Automatic-Module-Name")
                        }
                    }
                    report.get().asFile.parentFile.mkdirs()
                    report.get().asFile.writeText(
                        "module: $label\njar: ${file.name}\nmodule-info.class: $modular\n" +
                            "Automatic-Module-Name: $declared\n")
                    if (!modular && declared == null) {
                        throw GradleException(
                            "$label publishes ${file.name} with neither a module-info.class nor " +
                                "an Automatic-Module-Name, so its JPMS module name falls back to " +
                                "the jar file name — unstable public API, and unusable with " +
                                "jlink.")
                    }
                    if (declared != null && declared != expected) {
                        throw GradleException(
                            "$label publishes Automatic-Module-Name '$declared' but the module " +
                                "name declared in the root build is '$expected'.")
                    }
                }
            }
        }
        tasks.named("check") { dependsOn(verifyStableModuleName) }

        // ── The public API: a checked-in baseline per module and the @Internal rules ─────────
        //
        // The README promises that a minor or patch release does not break code written against
        // the public API, everything but what is marked @Internal. Two things hold that promise in
        // the build. (1) `api/<module>.api` in each published module lists its public API: every
        // type application code can reach, with its supertypes and its public (and, in a
        // non-final type, protected) members and their generic signatures. verifyApiSurface, part
        // of `check` and `quickCheck`, compares the compiled classes with that file and fails on
        // any difference, listing the removed or changed lines (which break callers) apart from
        // the added ones; `./gradlew apiDump` rewrites the file after a deliberate change, so the
        // change is visible in review. (2) The rules of the marker: no listed signature names a
        // StreamRune type that is @Internal, nested in one, not exported by its module or not
        // public, and every @Internal declaration carries @hidden, so the API documentation
        // leaves it out. Both tasks enforce them. (3) The dependency rule: every type a listed
        // signature names is the JDK's, the module's own, or on the compile class path of an
        // application that depends on the module. That is what the module's `api` dependencies
        // bring, transitively (Maven `compile` scope in the published POM: the `apiScopePath`
        // configuration below resolves exactly that), or an optional dependency: one declared
        // `compileOnly`, absent from the POM, which the application adds to use the feature that
        // names it, listed in `optionalDependencies` below. A type of an optional dependency
        // the list leaves out fails it, and so does a listed one that no signature names a type of.
        // A type from an `implementation` dependency (Maven `runtime` scope) fails it:
        // the application has the jar when it runs, not when it compiles, so the documented call
        // that passes such a type does not compile. (4) The decorator rule: a class that
        // implements a StreamRune interface and holds an instance of it declares every method of
        // the interface, the defaults included, so that a default added in a minor release cannot
        // answer in place of the decorated instance; a default kept on purpose is listed in
        // `decoratorInherits` below with its reason.
        //
        // The checker is gradle/api-check/ApiSurfaceCheck.java, a JDK-only program that reads the
        // class files with java.lang.classfile; it runs with the source launcher of the module's
        // Java 25 toolchain (the JVM that runs Gradle may be older). It compares source shape, not
        // binary compatibility against a released artifact: verifyBinaryCompatibility, further
        // down in this file, does that.
        if (file("src/main/java").isDirectory) {
            val apiCheckSource = rootProject.file("gradle/api-check/ApiSurfaceCheck.java")
            val apiBaseline = file("api/${project.name}.api")
            val mainSourceSet = the<SourceSetContainer>()["main"]
            val apiClasses: FileCollection = mainSourceSet.output.classesDirs
            val apiSources: FileCollection = files(mainSourceSet.java.srcDirs)
            val apiClasspath: FileCollection = files(configurations.named("compileClasspath"))
            val apiScopePath =
                configurations.create("apiScopePath") {
                    isCanBeResolved = true
                    isCanBeConsumed = false
                    description =
                        "Resolves what an application that depends on this module compiles " +
                            "against, for the dependency rule of verifyApiSurface."
                    extendsFrom(configurations.getByName("api"))
                    attributes {
                        attribute(Usage.USAGE_ATTRIBUTE, objects.named(Usage::class.java, Usage.JAVA_API))
                        attribute(
                            Category.CATEGORY_ATTRIBUTE,
                            objects.named(Category::class.java, Category.LIBRARY))
                        attribute(
                            LibraryElements.LIBRARY_ELEMENTS_ATTRIBUTE,
                            objects.named(LibraryElements::class.java, LibraryElements.JAR))
                        attribute(
                            Bundling.BUNDLING_ATTRIBUTE,
                            objects.named(Bundling::class.java, Bundling.EXTERNAL))
                    }
                }
            val apiScopeFiles: FileCollection = files(apiScopePath)
            // The optional dependencies: the external jars on the compile class path that the
            // runtime class path does not have, by module (group and name, so that a version the
            // two paths resolve differently still matches). A compileOnly project dependency is not
            // optional: it counts as missing.
            fun moduleOf(artifact: ResolvedArtifactResult): String? =
                (artifact.id.componentIdentifier as? ModuleComponentIdentifier)?.let {
                    "${it.group}:${it.module}"
                }
            val runtimeModules =
                configurations.named("runtimeClasspath")
                    .flatMap { it.incoming.artifacts.resolvedArtifacts }
                    .map { artifacts -> artifacts.mapNotNull { moduleOf(it) }.toSet() }
            val apiOptionalArtifacts: Provider<List<Pair<String, File>>> =
                configurations.named("compileClasspath")
                    .flatMap { it.incoming.artifacts.resolvedArtifacts }
                    .zip(runtimeModules) { compile, runtime ->
                        compile.mapNotNull { artifact ->
                            moduleOf(artifact)?.takeIf { it !in runtime }?.let { it to artifact.file }
                        }
                    }
            val apiOptionalFiles: FileCollection =
                files(apiOptionalArtifacts.map { list -> list.map { it.second } })
            // The optional dependencies a public signature of this module names a type of, as
            // group:module: the application adds the dependency to use the feature that names it,
            // and CHANGELOG ("Dependency scopes") lists them. A type of any other optional
            // dependency fails the dependency rule, and so does an entry no signature needs.
            val optionalDependencies: List<String> =
                when (project.path) {
                    // OpenTelemetryTracing.of(OpenTelemetry, TracingSettings).
                    ":streamrune-runtime" -> listOf("io.opentelemetry:opentelemetry-api")
                    // Spring MVC (SseController), the health module of Spring Boot Actuator
                    // (StreamRuneHealthIndicator) and the Servlet API (ScopedValueFilter).
                    ":streamrune-integration:streamrune-spring" ->
                        listOf(
                            "jakarta.servlet:jakarta.servlet-api",
                            "org.springframework:spring-webmvc",
                            "org.springframework.boot:spring-boot-health")
                    // Quarkus REST, by the Jakarta REST API (StreamRuneRequestFilter, SseController),
                    // and SmallRye Health, by the MicroProfile Health API (StreamRuneHealthCheck).
                    ":streamrune-integration:streamrune-quarkus" ->
                        listOf(
                            "jakarta.ws.rs:jakarta.ws.rs-api",
                            "org.eclipse.microprofile.health:microprofile-health-api")
                    // Micronaut Management (StreamRuneHealthIndicator) and Micronaut Security
                    // (MicronautAuthenticatedUserResolver).
                    ":streamrune-integration:streamrune-micronaut" ->
                        listOf(
                            "io.micronaut:micronaut-management",
                            "io.micronaut.security:micronaut-security")
                    else -> emptyList()
                }
            // The defaults a decorator of this module keeps on purpose (the decorator rule of the
            // checker), as class#method(parameter types), each with its reason.
            val decoratorInherits: List<String> =
                when (project.path) {
                    // or(other) composes through isConnectionFailure, which the class forwards; the
                    // default keeps the store's classifier read on first use.
                    ":streamrune-runtime" ->
                        listOf(
                            "org.streamrune.runtime.StoreConnectionFailureClassifier#or(" +
                                "org.streamrune.core.ConnectionFailureClassifier)")
                    else -> emptyList()
                }
            val apiLauncher =
                the<JavaToolchainService>().launcherFor(the<JavaPluginExtension>().toolchain)
            val apiReport = layout.buildDirectory.file("reports/api-surface.txt")
            val apiLabel = project.path
            fun apiSurfaceTask(name: String, mode: String, text: String) =
                tasks.register<Exec>(name) {
                    group = "verification"
                    description = text
                    inputs.file(apiCheckSource).withPropertyName("checker")
                        .withPathSensitivity(PathSensitivity.NONE)
                    inputs.files(apiClasses).withPropertyName("classes")
                        .withPathSensitivity(PathSensitivity.RELATIVE)
                    inputs.files(apiSources).withPropertyName("sources")
                        .withPathSensitivity(PathSensitivity.RELATIVE)
                    inputs.files(apiClasspath).withPropertyName("classpath")
                        .withNormalizer(ClasspathNormalizer::class.java)
                    inputs.files(apiScopeFiles).withPropertyName("consumerClasspath")
                        .withNormalizer(ClasspathNormalizer::class.java)
                    inputs.files(apiOptionalFiles).withPropertyName("optionalClasspath")
                        .withNormalizer(ClasspathNormalizer::class.java)
                    inputs.property("decoratorInherits", decoratorInherits)
                    inputs.property("optionalDependencies", optionalDependencies)
                    inputs.property(
                        "optionalModules", apiOptionalArtifacts.map { list -> list.map { it.first } })
                    // The JDK's class-file and compiler APIs read the classes and sources: a new
                    // toolchain runs the check again.
                    inputs.property("jdk", apiLauncher.map { it.metadata.javaRuntimeVersion })
                    outputs.file(apiReport).withPropertyName("report")
                    if (mode == "check") {
                        inputs.files(apiBaseline).withPropertyName("baseline")
                            .withPathSensitivity(PathSensitivity.NONE)
                    } else {
                        outputs.file(apiBaseline).withPropertyName("baseline")
                        outputs.upToDateWhen { false }
                    }
                    argumentProviders.add(
                        CommandLineArgumentProvider {
                            listOf(
                                apiCheckSource.absolutePath,
                                "--mode", mode,
                                "--module", apiLabel,
                                "--baseline", apiBaseline.absolutePath,
                                "--report", apiReport.get().asFile.absolutePath,
                                "--scope-check", "on") +
                                apiClasses.files.flatMap { listOf("--classes", it.absolutePath) } +
                                apiClasspath.files.flatMap { listOf("--classpath", it.absolutePath) } +
                                apiScopeFiles.files.flatMap {
                                    listOf("--consumer-classpath", it.absolutePath)
                                } +
                                apiOptionalArtifacts.get().flatMap { (module, file) ->
                                    listOf("--optional-classpath", "$module=${file.absolutePath}")
                                } +
                                optionalDependencies.flatMap {
                                    listOf("--optional-dependency", it)
                                } +
                                decoratorInherits.flatMap { listOf("--decorator-inherits", it) } +
                                apiSources.files.flatMap { listOf("--sources", it.absolutePath) }
                        })
                    doFirst { executable = apiLauncher.get().executablePath.asFile.absolutePath }
                }
            val apiDump =
                apiSurfaceTask(
                    "apiDump", "dump",
                    "Rewrites api/${project.name}.api from the compiled public API (after a " +
                        "deliberate API change).")
            val verifyApiSurface =
                apiSurfaceTask(
                    "verifyApiSurface", "check",
                    "Fails when the public API differs from api/${project.name}.api or breaks " +
                        "the rules of the @Internal marker.")
            verifyApiSurface.configure { mustRunAfter(apiDump) }
            tasks.named("check") { dependsOn(verifyApiSurface) }
        }

        // A release goes to https://maven.streamrune.com or to Maven Central
        // (.github/workflows/release.yml, the `target` input); snapshots go to the Central Portal.
        // For maven.streamrune.com the workflow signs with publishToMavenLocal into an empty
        // repository and hands the files out; the rest of this comment is about the Portal.
        //
        // Publishing to Central goes through the Sonatype Central Portal (https://central.sonatype.com).
        // Plain `maven-publish` cannot speak the Portal's upload REST API (it is a bundle
        // upload, not a Maven repository), so the vanniktech plugin drives the upload:
        // it stages signed artifacts locally, zips them into a Portal bundle, and POSTs it.
        //
        // Credentials are the Gradle properties `mavenCentralUsername` / `mavenCentralPassword`.
        // Releases export the Portal user token as CENTRAL_USERNAME / CENTRAL_TOKEN — map them
        // when invoking Gradle:
        //   ORG_GRADLE_PROJECT_mavenCentralUsername="$CENTRAL_USERNAME" \
        //   ORG_GRADLE_PROJECT_mavenCentralPassword="$CENTRAL_TOKEN" \
        //   ./gradlew publishToMavenCentral -PreleaseVersion=<version>
        //
        // A -SNAPSHOT version takes a different path through the same task: the plugin points the
        // `mavenCentral` repository at https://central.sonatype.com/repository/maven-snapshots/
        // (a plain Maven repository, no bundle, no Portal validation) and marks signing as NOT
        // required, so a snapshot uploads unsigned with only the Portal token. Signing stays
        // mandatory for every other version. CI does exactly this on each push to main
        // (.github/workflows/publish-snapshot.yml): `./gradlew publishToMavenCentral`, default
        // version, no signing secrets.
        // Local verification without credentials: ./gradlew publishToMavenLocal
        apply(plugin = "com.vanniktech.maven.publish")

        // ── The POM licence <url> resolves to the text that actually governs ───────
        //
        // Derived from the same `version` the artifacts carry (the `releaseVersion` property,
        // defaulting to the development version), never hardcoded, so a release build and a snapshot
        // build each emit a URL pointing at the licence text of the code being published. A release
        // pins the tag `v<version>` rather than a branch: a release tag is never moved or deleted
        // once its version is public (the header of .github/workflows/release.yml asks for
        // a tag ruleset that enforces it), so the text a consumer reads years later is the text
        // that shipped. A snapshot has no tag by
        // construction and is published only to the snapshot repository, where it is replaced by
        // the next push to main, so it points at `main`.
        val licenseRef = if (projectVersion.endsWith("-SNAPSHOT")) "main" else "v$projectVersion"
        val licenseUrl = "https://raw.githubusercontent.com/StreamRune/streamrune/$licenseRef/LICENSE"

        // Run Javadoc as part of `check` for every PUBLISHED module, so a
        // broken {@link}/@see reference fails the same `./gradlew build` that gates merges instead
        // of failing the release publish mid-flight (after signing/staging has begun).
        //
        // CI-green => publish-green by construction, not by flag-matching: the vanniktech
        // JavadocJar.Javadoc() artifact task (`plainJavadocJar`) consumes the output of the
        // STANDARD `javadoc` task of this same project — verified with
        // `./gradlew :streamrune-core:plainJavadocJar --dry-run`, whose task graph is
        // compileJava -> classes -> javadoc -> plainJavadocJar. So `check` and the publish path
        // execute the SAME task instance with the SAME doclet options. Deliberately NO doclint
        // scoping is configured here: any `-Xdoclint:...` narrowing would apply to that one shared
        // task and would therefore weaken the RELEASE check too, trading the equivalence and the
        // signal for nothing. The gate is scoped to the publish set (this `umbrellaPaths` branch)
        // because the umbrella/e2e modules have no main sources — their `javadoc` is NO-SOURCE and
        // gates nothing.
        tasks.named("check") {
            dependsOn(tasks.withType<Javadoc>())
        }

        // The JDK javadoc tool copies its DejaVu web fonts into every module's output: about 4 MB
        // compressed per javadoc jar, against tens of KB for the HTML, scripts and search index of a
        // small module. `--no-fonts` leaves them out; the stylesheet's font stacks then fall back to
        // the reader's system sans-serif, serif and monospace fonts. It is a doclet option only, so
        // doclint, the documented API and the search index are untouched.
        tasks.withType<Javadoc>().configureEach {
            (options as StandardJavadocDocletOptions).addBooleanOption("-no-fonts", true)
            // A warning fails the task: a public or protected element without a comment, a
            // parameter, a return value or a declared exception that the comment does not describe.
            (options as StandardJavadocDocletOptions).addBooleanOption("Werror", true)
        }

        configure<com.vanniktech.maven.publish.MavenPublishBaseExtension> {
            publishToMavenCentral()
            signAllPublications()
            coordinates(group.toString(), project.name, version.toString())

            configure(
                com.vanniktech.maven.publish.JavaLibrary(
                    javadocJar = com.vanniktech.maven.publish.JavadocJar.Javadoc(),
                    sourcesJar = com.vanniktech.maven.publish.SourcesJar.Sources(),
                )
            )

            pom {
                name.set(project.name)
                description.set(
                    providers.provider { project.description ?: project.name }
                )
                url.set("https://github.com/StreamRune/streamrune")

                // <url> is the field tooling and lawyers follow, so it must resolve to the text
                // that governs. It does not point at https://mariadb.com/bsl11/, MariaDB's
                // UNPARAMETERISED template. That page has no Parameters block, so its Terms'
                // "The Licensor may make an Additional Use Grant, above, permitting limited
                // production use" refers to nothing, and anyone following the URL concludes that
                // NO production use is permitted: the exact opposite of this project's USD 5M
                // grant. The template link is kept, demoted to <comments> where it belongs as
                // provenance, and <url> points at StreamRune's own parameterised LICENSE.
                //
                // Exactly ONE <license> entry, deliberately, even though the project is dual
                // licensed. Maven's semantics for multiple entries are "the consumer may use the
                // artifact under any one of these", and a negotiated commercial agreement is not
                // something a consumer can select out of a POM — listing it would read as an offer
                // of terms nobody has signed. Akka (BSL + Lightbend commercial) and MySQL
                // Connector/J (GPL + commercial) both publish a single entry for this reason. The
                // commercial half is signalled in <comments> and by META-INF/LICENSE-COMMERCIAL.md
                // inside every artifact.
                licenses {
                    license {
                        // Verbatim the SPDX full name for BUSL-1.1.
                        name.set("Business Source License 1.1")
                        url.set(licenseUrl)
                        distribution.set("repo")
                        comments.set(
                            "SPDX-License-Identifier: BUSL-1.1. Production use is free while" +
                                " your organization's total annual gross revenue, combined with" +
                                " its affiliates', does not exceed USD 5,000,000 — that is the" +
                                " Additional Use Grant in the LICENSE named above, also bundled" +
                                " in this artifact at META-INF/LICENSE. Each version converts to" +
                                " Apache License 2.0 four years after its publication. Above the" +
                                " revenue threshold a commercial license is required:" +
                                " licensing@streamrune.com, details at" +
                                " META-INF/LICENSE-COMMERCIAL.md in this artifact. The" +
                                " unparameterised BSL 1.1 template is at" +
                                " https://mariadb.com/bsl11/; it carries no Additional Use Grant" +
                                " and does NOT state this project's terms — the parameterised" +
                                " text at the URL above is the one that governs."
                        )
                    }
                }

                developers {
                    developer {
                        id.set("mbednar")
                        name.set("Martin Bednář")
                        email.set("licensing@streamrune.com")
                    }
                }

                scm {
                    connection.set("scm:git:https://github.com/StreamRune/streamrune.git")
                    developerConnection.set("scm:git:ssh://git@github.com/StreamRune/streamrune.git")
                    url.set("https://github.com/StreamRune/streamrune")
                }
            }
        }

        // Registered here, AFTER the publishing configuration above, because only by this point
        // does the Jar task collection hold all three published archive tasks: `jar` (java plugin),
        // `sourcesJar` (registered by java.withSourcesJar(), which SourcesJar.Sources() calls) and
        // `plainJavadocJar` (registered by JavadocJar.Javadoc()). Enumerating the collection here
        // is what makes the check track the real publish set instead of a hand-kept list — the
        // same reason the bundling above uses withType.
        //
        // The classifier assertion is not decoration: it is the check that catches the failure the
        // entry check cannot see. If a whole archive kind drops OUT of the collection — exactly
        // what the org.gradle.jvm vs org.gradle.api.tasks.bundling Jar-type trap above does — then
        // every archive the check can see is compliant and it passes while an unlicensed jar is
        // published. Requiring all three classifiers turns that silence into a failure.
        val verifyLicenseFilesPackaged =
            tasks.register("verifyLicenseFilesPackaged") {
                description = "Fails when a published archive omits the licence texts in META-INF."
                group = "verification"
                val archives =
                    publishedArchives.map { it.archiveClassifier.getOrElse("") to it.archiveFile }
                val expected = licenseTexts.map { "META-INF/${it.name}" }.sorted()
                val requiredClassifiers = setOf("", "sources", "javadoc")
                val label = project.path
                val report = layout.buildDirectory.file("reports/license-files-packaged.txt")
                inputs.files(archives.map { it.second }).withPropertyName("publishedArchives")
                outputs.file(report).withPropertyName("report")
                doLast {
                    val classifiers = archives.map { it.first }.toSet()
                    val lines =
                        mutableListOf(
                            "module: $label",
                            "expected: $expected",
                            "archive classifiers: ${classifiers.sorted()}")
                    val offenders = mutableListOf<String>()
                    archives
                        .map { it.second.get().asFile }
                        .sortedBy { it.name }
                        .forEach { file ->
                            ZipFile(file).use { zip ->
                                val present = expected.filter { zip.getEntry(it) != null }
                                lines += "${file.name}: $present"
                                val missing = expected - present.toSet()
                                if (missing.isNotEmpty()) {
                                    offenders += "${file.name} is missing $missing"
                                }
                            }
                        }
                    report.get().asFile.parentFile.mkdirs()
                    report.get().asFile.writeText(lines.joinToString("\n") + "\n")

                    val unseen = requiredClassifiers - classifiers
                    if (unseen.isNotEmpty()) {
                        throw GradleException(
                            "$label: this check only saw archives with classifiers " +
                                "${classifiers.sorted()}, so the published " +
                                "${unseen.sorted()} archive(s) were never inspected and could " +
                                "ship with no licence text at all. The usual causes are an " +
                                "archive task renamed away from jar/sourcesJar/plainJavadocJar, " +
                                "one that does not extend org.gradle.jvm.tasks.Jar, or one " +
                                "registered after this check.")
                    }
                    if (offenders.isNotEmpty()) {
                        throw GradleException(
                            "$label would publish archives without their licence texts: " +
                                "${offenders.joinToString("; ")}. BSL 1.1 requires the License to " +
                                "be displayed on every copy of the Licensed Work, and the POM is " +
                                "not part of the copy a consumer unpacks. Every Jar task in a " +
                                "published module must inherit the metaInf { from(licenseTexts) } " +
                                "spec in the root build.gradle.kts.")
                    }
                }
            }
        tasks.named("check") { dependsOn(verifyLicenseFilesPackaged) }

        // ── A release cannot be uploaded before its tag exists ─────────────────────
        //
        // The POM's licence <url> is pinned to `v<version>` on GitHub. A published release is immutable:
        // if the artifacts go up before that tag is pushed and the tag is then never created (or is
        // created on a different commit), the licence URL of that release 404s forever and cannot
        // be corrected. This task turns that ordering into a build failure. It fires only for
        // non-SNAPSHOT versions — a snapshot has no tag by construction and its POM points at
        // `main` — and it is wired below as a dependency of the Central upload task, and the sign job of
        // .github/workflows/release.yml runs it before it signs the files for maven.streamrune.com;
        // `check` and `build` never invoke git.
        // It is also runnable on its own: `./gradlew verifyReleaseTag -PreleaseVersion=<version>`.
        //
        // Fails closed when git itself cannot be run: for a release upload, "cannot confirm the tag
        // exists" and "the tag does not exist" carry the same irreversible risk.
        val gitWorkTree = rootProject.projectDir
        val verifyReleaseTag =
            tasks.register("verifyReleaseTag") {
                description = "Fails a release publish when the matching v<version> git tag is absent."
                group = "verification"
                val label = project.path
                val versionUnderRelease = projectVersion
                val licenseUrlUnderRelease = licenseUrl
                val workTree = gitWorkTree
                outputs.upToDateWhen { false }
                doLast {
                    if (versionUnderRelease.endsWith("-SNAPSHOT")) {
                        logger.lifecycle(
                            "$label: version $versionUnderRelease is a snapshot — no release tag " +
                                "is expected (POM licence URL: $licenseUrlUnderRelease).")
                        return@doLast
                    }
                    val tag = "v$versionUnderRelease"
                    // Three arms, because a LOCAL tag proves none of what the POM
                    // licence URL actually depends on. That URL resolves against the tag as GitHub
                    // sees it, so the tag must (1) exist, (2) sit on the commit these artifacts were
                    // built from, and (3) be on the REMOTE. Only the first was checked, so a tag
                    // created but never pushed — or created on the wrong commit — published a URL
                    // that 404s or points at a different tree's LICENSE, immutably.
                    //
                    // Every arm fails closed: for an irreversible upload, "cannot confirm" and
                    // "confirmed wrong" carry the same risk. git is run with a hard timeout and with
                    // terminal prompting disabled, so a credential prompt on ls-remote fails the
                    // build instead of hanging a release pipeline forever.
                    fun git(vararg args: String): Pair<Int, String> =
                        try {
                            val process =
                                ProcessBuilder(listOf("git", *args))
                                    .directory(workTree)
                                    .redirectErrorStream(false)
                                    .redirectError(ProcessBuilder.Redirect.DISCARD)
                                    .also { it.environment()["GIT_TERMINAL_PROMPT"] = "0" }
                                    .start()
                            val output = process.inputStream.bufferedReader().readText()
                            if (!process.waitFor(120, TimeUnit.SECONDS)) {
                                process.destroyForcibly()
                                throw GradleException(
                                    "$label: `git ${args.joinToString(" ")}` did not finish within " +
                                        "120s while verifying the release tag $tag. A release " +
                                        "publish is refused when the tag cannot be confirmed.")
                            }
                            process.exitValue() to output.trim()
                        } catch (e: GradleException) {
                            throw e
                        } catch (e: Exception) {
                            throw GradleException(
                                "$label: could not run git to verify the release tag $tag " +
                                    "(${e.message}). A release publish is refused when the tag " +
                                    "cannot be confirmed, because a published release is " +
                                    "immutable and the POM's licence URL is pinned to that tag.", e)
                        }

                    // Arm 1 — the tag exists locally, and resolve the commit it names.
                    val (localExit, localCommit) =
                        git("rev-parse", "-q", "--verify", "refs/tags/$tag^{commit}")
                    if (localExit != 0 || localCommit.isEmpty()) {
                        throw GradleException(
                            "$label: git tag $tag does not exist, but this would release " +
                                "version $versionUnderRelease with the licence " +
                                "URL $licenseUrlUnderRelease. A release is immutable, so that URL " +
                                "would 404 forever. Tag and push the release commit first: " +
                                "git tag -a $tag -m '$tag' && git push origin $tag.")
                    }

                    // Arm 2 — the tag names the commit these artifacts were built from. A tag on an
                    // older commit publishes a licence URL pointing at a different tree's LICENSE.
                    val (headExit, headCommit) = git("rev-parse", "-q", "--verify", "HEAD^{commit}")
                    if (headExit != 0 || headCommit.isEmpty()) {
                        throw GradleException(
                            "$label: could not resolve HEAD to verify that release tag $tag is on " +
                                "the commit being published. A release publish is refused when " +
                                "that cannot be confirmed.")
                    }
                    if (localCommit != headCommit) {
                        throw GradleException(
                            "$label: git tag $tag points at $localCommit but the artifacts being " +
                                "published are built from HEAD ($headCommit). The POM licence URL " +
                                "$licenseUrlUnderRelease would resolve to a DIFFERENT tree's " +
                                "LICENSE, immutably. Move the tag onto the release commit: " +
                                "git tag -f -a $tag -m '$tag' && git push --force origin $tag.")
                    }

                    // Arm 3 — the tag is on the remote the URL resolves against. `ls-remote` prints
                    // the tag object for an annotated tag and, additionally, a `<tag>^{}` line
                    // carrying the peeled commit; a lightweight tag prints only the commit. Prefer
                    // the peeled line when present so both tag kinds compare as commits.
                    val (remoteExit, remoteOutput) =
                        git("ls-remote", "origin", "refs/tags/$tag", "refs/tags/$tag^{}")
                    if (remoteExit != 0) {
                        throw GradleException(
                            "$label: could not read the remote tags of `origin` (git ls-remote " +
                                "exited $remoteExit) while verifying release tag $tag. A release " +
                                "publish is refused when the tag cannot be confirmed on the remote, " +
                                "because the POM licence URL $licenseUrlUnderRelease resolves " +
                                "against the PUBLISHED repository and a release is immutable.")
                    }
                    val remoteRefs =
                        remoteOutput.lines().filter { it.isNotBlank() }.associate { line ->
                            val parts = line.split(Regex("\\s+"), limit = 2)
                            parts[1].trim() to parts[0].trim()
                        }
                    val remoteCommit =
                        remoteRefs["refs/tags/$tag^{}"] ?: remoteRefs["refs/tags/$tag"]
                    if (remoteCommit == null) {
                        throw GradleException(
                            "$label: git tag $tag exists locally but is NOT on `origin`, and the " +
                                "POM licence URL $licenseUrlUnderRelease resolves against the " +
                                "published repository — it would 404 for every consumer of an " +
                                "immutable artifact. Push it first: " +
                                "git push origin $tag.")
                    }
                    if (remoteCommit != localCommit) {
                        throw GradleException(
                            "$label: git tag $tag points at $localCommit locally but at " +
                                "$remoteCommit on `origin`, so the licence URL " +
                                "$licenseUrlUnderRelease would resolve to a different tree than " +
                                "the one these artifacts were built from. Reconcile them before " +
                                "publishing: git push --force origin $tag.")
                    }

                    // Arm 4 — the working tree, not just HEAD, is clean for
                    // TRACKED files. Arms 1-3 prove the TAG matches HEAD; they say nothing about
                    // whether the FILES ON DISK match HEAD. publishToMavenCentral builds from the
                    // working tree, not a `git archive` of the tagged commit — a locally modified,
                    // staged-but-uncommitted, or deleted tracked file would publish bytes that do
                    // not match the tagged tree, immutably, exactly like arms 1-3's failure mode.
                    //
                    // `--untracked-files=no` deliberately tolerates untracked files OUTSIDE a
                    // src/ tree (this repo's scratchpad/ directories, editor state, etc. — never a
                    // published artifact's input; an untracked file UNDER src/main or src/test is
                    // separately caught below by arm 5, since THAT one IS a published
                    // artifact's input) and, independently of that flag, `git status` never reports
                    // ignored files unless `--ignored` is explicitly passed, so both are already
                    // excluded. A staged-but-uncommitted new file (status `A`) is correctly treated
                    // as dirty:
                    // it is tracked in the index but absent from HEAD/the tag.
                    val (dirtyExit, dirtyOutput) =
                        git("status", "--porcelain", "--untracked-files=no")
                    if (dirtyExit != 0) {
                        throw GradleException(
                            "$label: could not run `git status` to verify the working tree is " +
                                "clean before publishing release tag $tag (git exited " +
                                "$dirtyExit). A release publish is refused when this cannot be " +
                                "confirmed, because a publish builds from the working " +
                                "tree, not the tagged commit.")
                    }
                    if (dirtyOutput.isNotBlank()) {
                        throw GradleException(
                            "$label: the working tree has uncommitted changes to TRACKED files, " +
                                "so this publish would upload bytes that do NOT match release tag " +
                                "$tag's tree — irreversibly, since a release is immutable " +
                                "(untracked files are fine; only tracked ones are checked). " +
                                "`git status --porcelain --untracked-files=no`:\n$dirtyOutput\n" +
                                "Commit or discard these changes before publishing.")
                    }

                    // Arm 5 — no UNTRACKED file sits under a published source tree. Arm 4
                    // deliberately tolerates untracked files (scratchpad/, editor state, etc.), but
                    // Gradle compiles and packages whatever is PHYSICALLY PRESENT under a module's
                    // src/main/java (and equivalent resource/test trees), regardless of git's index
                    // — an untracked stray file left under src/ on release day ships inside the
                    // published, immutable jar while being absent from the tag the arms above
                    // certify, exactly the tag<->artifact mismatch this task exists to prevent.
                    // Scoped to `src/main/` and `src/test/` specifically (not merely "untracked
                    // anywhere") so scratchpad/, build/, and other non-source untracked paths stay
                    // tolerated, as Arm 4 tolerates them.
                    val (untrackedExit, untrackedOutput) =
                        git("ls-files", "--others", "--exclude-standard")
                    if (untrackedExit != 0) {
                        throw GradleException(
                            "$label: could not run `git ls-files --others --exclude-standard` to " +
                                "check for untracked files under a src/ tree before publishing " +
                                "release tag $tag (git exited $untrackedExit). A release publish " +
                                "is refused when this cannot be confirmed.")
                    }
                    val untrackedSourcePaths =
                        untrackedOutput.lines()
                            .map { it.trim() }
                            .filter { it.isNotEmpty() }
                            .filter { Regex("""(^|/)src/(main|test)/""").containsMatchIn(it) }
                    if (untrackedSourcePaths.isNotEmpty()) {
                        throw GradleException(
                            "$label: untracked file(s) under a src/main or src/test tree would be " +
                                "compiled into the published artifacts for release tag $tag while " +
                                "being absent from that tag — a release is immutable, so the " +
                                "published jar would permanently contain code that is in no commit " +
                                "(untracked files OUTSIDE src/ — scratchpad/, editor state, etc. — " +
                                "remain tolerated, same as arm 4):\n" +
                                untrackedSourcePaths.sorted().joinToString("\n") +
                                "\nTrack, remove, or .gitignore these paths before publishing.")
                    }

                    logger.lifecycle(
                        "$label: release tag $tag verified — present locally and on origin, " +
                            "both at HEAD ($localCommit), working tree clean for tracked files, " +
                            "no untracked files under any src/main or src/test tree.")
                }
            }

        // ── A release cannot ship without CI having actually passed ───────────
        //
        // A release commit is checked by build.yml (its `build` and `postgres-17` jobs, from the
        // commit's push to main) and by broker-e2e-test.yml (its nightly run on main, or one started
        // by hand); on a release/* branch both are started by hand. The tag release.yml pushes starts
        // neither, and a tag pushed by hand starts both.
        // A run is not the same as enforcing: on its own, nothing makes a publish wait for or check
        // either workflow's result, so a release could be tagged and uploaded to the immutable
        // Central Portal from a commit whose test suite had never run at all, or had failed.
        // verifyReleaseTag (above) only proves git facts (the tag exists, on HEAD, on origin) — it
        // has no notion of CI.
        //
        // This task asks the GitHub Actions API for the workflow runs of the exact commit at HEAD and
        // refuses to proceed unless, for each workflow in ReleaseChecks.REQUIRED, the newest run that
        // counts has finished and its required jobs concluded `success` (the rule and why it reads
        // the newest run is at ReleaseChecks, near the top of this file; the root task
        // verifyReleaseChecksRule holds the rule to its cases on every `check`). A failed run re-run
        // green satisfies it, because the jobs listed are those of a run's latest attempt; a red run
        // newer than a green one refuses it, and so does a newer run still in progress — wait for it.
        //
        // Escape hatch: `-PskipCiVerification=true` skips this task entirely, logging loudly (a
        // WARN naming the version) so the bypass is never silent. Fails closed otherwise: an
        // unauthenticated/missing `gh` CLI, an API error, an answer it cannot read, or a required
        // check absent, still running or not green all REFUSE the publish, for the same reason
        // verifyReleaseTag fails closed — "cannot confirm CI passed" and "confirmed CI failed" carry
        // the same irreversible risk.
        //
        // Runnable on its own: `./gradlew verifyReleaseChecks -PreleaseVersion=<version>`.
        val githubRepoSlug = "StreamRune/streamrune"
        val verifyReleaseChecks =
            tasks.register("verifyReleaseChecks") {
                description = "Fails a release publish unless build/postgres-17 (Build) and broker-e2e " +
                    "(Broker E2E Tests) concluded success in the newest run of their workflow on the " +
                    "exact tagged commit."
                group = "verification"
                val label = project.path
                val versionUnderRelease = projectVersion
                val workTree = gitWorkTree
                val repoSlug = githubRepoSlug
                val skipCiVerificationProp = providers.gradleProperty("skipCiVerification")
                outputs.upToDateWhen { false }
                doLast {
                    val required = ReleaseChecks.REQUIRED
                    if (versionUnderRelease.endsWith("-SNAPSHOT")) {
                        logger.lifecycle(
                            "$label: version $versionUnderRelease is a snapshot — no CI-check " +
                                "verification is expected.")
                        return@doLast
                    }
                    if (skipCiVerificationProp.orNull == "true") {
                        logger.warn(
                            "$label: -PskipCiVerification=true — SKIPPING the required-CI-checks " +
                                "verification for version $versionUnderRelease. " +
                                "This publish proceeds WITHOUT confirming $required concluded " +
                                "success on this commit. Use only for a deliberate, understood " +
                                "override.")
                        return@doLast
                    }
                    val tag = "v$versionUnderRelease"

                    // Mirrors verifyReleaseTag's git() helper above (hard timeout, no terminal
                    // prompting, fails closed) — not shared across tasks: each task's `doLast`
                    // closure must not capture state from another task's configuration.
                    fun git(vararg args: String): Pair<Int, String> =
                        try {
                            val process =
                                ProcessBuilder(listOf("git", *args))
                                    .directory(workTree)
                                    .redirectErrorStream(false)
                                    .redirectError(ProcessBuilder.Redirect.DISCARD)
                                    .also { it.environment()["GIT_TERMINAL_PROMPT"] = "0" }
                                    .start()
                            val output = process.inputStream.bufferedReader().readText()
                            if (!process.waitFor(120, TimeUnit.SECONDS)) {
                                process.destroyForcibly()
                                throw GradleException(
                                    "$label: `git ${args.joinToString(" ")}` did not finish within " +
                                        "120s while verifying CI checks for release tag $tag. A " +
                                        "release publish is refused when this cannot be confirmed.")
                            }
                            process.exitValue() to output.trim()
                        } catch (e: GradleException) {
                            throw e
                        } catch (e: Exception) {
                            throw GradleException(
                                "$label: could not run git to resolve HEAD while verifying CI " +
                                    "checks for release tag $tag (${e.message}). A release publish " +
                                    "is refused when this cannot be confirmed.",
                                e)
                        }

                    val (headExit, headCommit) = git("rev-parse", "-q", "--verify", "HEAD^{commit}")
                    if (headExit != 0 || headCommit.isEmpty()) {
                        throw GradleException(
                            "$label: could not resolve HEAD to verify CI checks for release tag " +
                                "$tag. A release publish is refused when this cannot be confirmed.")
                    }

                    // `gh api ... --jq` does the JSON parsing (no JSON library on this script's
                    // classpath) into tab-separated lines; --paginate covers more runs or jobs than
                    // one page holds.
                    fun ghApi(endpoint: String, jq: String): String {
                        val (exit, output, error) =
                            try {
                                val process =
                                    ProcessBuilder(listOf("gh", "api", "--paginate", endpoint, "--jq", jq))
                                        .directory(workTree)
                                        .redirectErrorStream(false)
                                        .start()
                                val out = process.inputStream.bufferedReader().readText()
                                val err = process.errorStream.bufferedReader().readText()
                                if (!process.waitFor(120, TimeUnit.SECONDS)) {
                                    process.destroyForcibly()
                                    throw GradleException(
                                        "$label: `gh api $endpoint` did not finish within 120s " +
                                            "while verifying CI checks for release tag $tag. A release " +
                                            "publish is refused when this cannot be confirmed.")
                                }
                                Triple(process.exitValue(), out, err)
                            } catch (e: GradleException) {
                                throw e
                            } catch (e: Exception) {
                                throw GradleException(
                                    "$label: could not run `gh api` to verify CI checks for release " +
                                        "tag $tag (${e.message}). Install/authenticate the GitHub CLI " +
                                        "(`gh auth login`), or pass -PskipCiVerification=true to " +
                                        "deliberately bypass this gate. A release publish is refused " +
                                        "when CI status cannot be confirmed.", e)
                            }
                        if (exit != 0) {
                            throw GradleException(
                                "$label: `gh api $endpoint` exited $exit while verifying CI checks " +
                                    "for release tag $tag (stderr: ${error.trim().ifEmpty { "<empty>" }}). " +
                                    "Confirm `gh` is installed and authenticated (`gh auth status`), " +
                                    "or pass -PskipCiVerification=true to deliberately bypass this " +
                                    "gate. A release publish is refused when CI status cannot be " +
                                    "confirmed.")
                        }
                        return output
                    }

                    val problems =
                        try {
                            val runs =
                                ReleaseChecks.parseRuns(
                                    ghApi(
                                        "repos/$repoSlug/actions/runs?head_sha=$headCommit&per_page=100",
                                        ReleaseChecks.RUNS_JQ))
                            ReleaseChecks.problems(runs, repoSlug) { runId ->
                                ReleaseChecks.parseJobs(
                                    ghApi(
                                        "repos/$repoSlug/actions/runs/$runId/jobs?per_page=100",
                                        ReleaseChecks.JOBS_JQ))
                            }
                        } catch (e: IllegalArgumentException) {
                            throw GradleException(
                                "$label: could not read the answer of the GitHub Actions API while " +
                                    "verifying CI checks for release tag $tag (${e.message}). A release " +
                                    "publish is refused when CI status cannot be confirmed.", e)
                        }
                    if (problems.isNotEmpty()) {
                        throw GradleException(
                            "$label: commit $headCommit (release tag $tag) may not be released yet: " +
                                problems.joinToString("; ") + ". Required: $required, each in the " +
                                "newest push, schedule or workflow_dispatch run of its workflow on the " +
                                "commit. `build` and `postgres-17` come from the Build run of the " +
                                "commit's push to main, `broker-e2e` from a Broker E2E Tests run on main " +
                                "(nightly, or started by hand); on a release/* branch start both by hand; " +
                                "a tag pushed by the Release workflow starts neither. Re-run a failed run, or " +
                                "start a new one, and wait for " +
                                "it; or pass -PskipCiVerification=true to deliberately bypass this gate.")
                    }
                    logger.lifecycle(
                        "$label: required CI checks $required all concluded success in the newest " +
                            "run of their workflow on commit $headCommit (release tag $tag).")
                }
            }

        // Signing uses an in-memory PGP key from the SIGNING_KEY / SIGNING_PASSWORD env vars
        // (a release exports both). SIGNING_KEY_ID names the key that signs, by the last eight hex
        // digits of its fingerprint: an export of a signing subkey alone carries the primary key as
        // a stub without its secret, and without the subkey's id the plugin picks that stub and
        // signing fails. When it is absent or blank the first key of the export signs. When the key and
        // password are absent, every publish task warns loudly
        // instead of silently producing unsigned artifacts; release (non-SNAPSHOT) publishes
        // additionally fail outright because signAllPublications() marks signing as required
        // for them and no signatory is configured. A -SNAPSHOT version is the one exception the
        // plugin makes: signing is not required, the Sign tasks are skipped, and the snapshot
        // repository accepts the unsigned artifacts (CI publishes snapshots without any key).
        val signingKey = providers.environmentVariable("SIGNING_KEY")
        val signingPassword = providers.environmentVariable("SIGNING_PASSWORD")
        val signingKeyId = providers.environmentVariable("SIGNING_KEY_ID").map { it.trim() }.filter { it.isNotEmpty() }
        if (signingKey.isPresent && signingPassword.isPresent) {
            configure<SigningExtension> {
                useInMemoryPgpKeys(signingKeyId.orNull, signingKey.get(), signingPassword.get())
            }
        } else {
            val unsignedSnapshot = projectVersion.endsWith("-SNAPSHOT")
            val signingWarning = if (unsignedSnapshot) {
                "SIGNING_KEY / SIGNING_PASSWORD are not set — ${project.path} $projectVersion is a" +
                    " snapshot and is published unsigned (signing is required only for releases)."
            } else {
                "SIGNING_KEY / SIGNING_PASSWORD environment variables are not" +
                    " set — artifacts of ${project.path} will NOT be signed, and a release is" +
                    " published signed only. Export both variables before publishing."
            }
            tasks.withType<org.gradle.api.publish.maven.tasks.AbstractPublishToMaven>().configureEach {
                doFirst {
                    if (unsignedSnapshot) logger.lifecycle(signingWarning) else logger.warn(signingWarning)
                }
            }
        }

        // Fail fast with an actionable message when uploading to the Central Portal without
        // credentials (the plugin itself only fails deep inside the upload call otherwise).
        val centralUsername = providers.gradleProperty("mavenCentralUsername")
        tasks.withType<org.gradle.api.publish.maven.tasks.PublishToMavenRepository>().configureEach {
            if (name.endsWith("ToMavenCentralRepository")) {
                // The release-tag and CI-check gates fire here — the Central upload task, the last
                // point before the bytes leave the machine and become immutable.
                dependsOn(verifyReleaseTag)
                dependsOn(verifyReleaseChecks)
                doFirst {
                    if (!centralUsername.isPresent) {
                        throw GradleException(
                            "Gradle property 'mavenCentralUsername' is not set. Map the Central Portal" +
                                " token env vars when invoking Gradle:" +
                                " ORG_GRADLE_PROJECT_mavenCentralUsername=\"\$CENTRAL_USERNAME\"" +
                                " ORG_GRADLE_PROJECT_mavenCentralPassword=\"\$CENTRAL_TOKEN\""
                        )
                    }
                }
            }
        }
    }
}

// Resolve the git hooks directory, handling git worktrees correctly.
// In a worktree, .git is a file pointing to the worktree gitdir; hooks live
// in the common (main) .git/hooks directory resolved via --git-common-dir.
// ignoreExitValue: in a non-git tree (source archive, some CI cache restores)
// git exits non-zero with empty stdout and the provider yields "" instead of
// failing the build — installGitHooks is skipped there via onlyIf below.
val gitCommonDir = providers.exec {
    commandLine("git", "rev-parse", "--git-common-dir")
    workingDir = rootProject.projectDir
    isIgnoreExitValue = true
}.standardOutput.asText.map { it.trim() }

tasks.register<Copy>("installGitHooks") {
    description = "Installs git pre-commit hook from gradle/hooks/ (skipped outside a git checkout)."
    group = "build setup"
    // Local val on purpose: the onlyIf spec is serialized into the configuration
    // cache and must capture only plain values, never the script object or project.
    // `.git` is a directory in a main checkout and a file in a linked worktree;
    // absent in non-git trees, where running git would be pointless.
    val gitEntry = rootProject.file(".git")
    onlyIf("the project sits inside a git checkout") { gitEntry.exists() }
    from(rootProject.file("gradle/hooks/pre-commit"))
    into(gitCommonDir.map { rootProject.file("$it/hooks") })
    filePermissions { unix("755") }
}

tasks.named("build") {
    dependsOn("installGitHooks")
}

// Aggregate JaCoCo coverage report across all leaf modules, via Gradle's built-in
// jacoco-report-aggregation plugin: configuration-cache safe, no external tooling,
// output under build/reports/ so `clean` removes it. Leaf subprojects are picked up
// automatically, so a newly added module joins the aggregate without editing this file.
// Umbrella parents (:streamrune-crypto, :streamrune-integration, :streamrune-outbox)
// carry no sources and are skipped.
repositories {
    // The aggregation plugin applies `jacoco` to the root project, whose agent
    // dependency must be resolvable here (subprojects declare their own repositories).
    mavenCentral()
}

dependencies {
    subprojects
        .filter { it.childProjects.isEmpty() }
        .forEach { jacocoAggregation(project(it.path)) }
}

reporting {
    reports {
        create<JacocoCoverageReport>("jacocoAggregateReport") {
            testSuiteName = "test"
        }
    }
}

tasks.named<JacocoReport>("jacocoAggregateReport") {
    reports {
        xml.required.set(true)
        html.required.set(true)
    }
}

// Run the aggregate coverage report as part of every 'check'. It needs the tests of every module, so
// a part of the build (below) leaves it out; each module's own coverage gate runs in its part.
val buildPart = providers.gradleProperty("buildPart").orNull
if (buildPart == null) {
    tasks.named("check") {
        dependsOn(tasks.named("jacocoAggregateReport"))
    }
}

// ── The build in parts ──────────────────────────────────────────────────────────────────────
//
// build.yml runs the build in parts, side by side, each on a machine of its own:
//
//     ./gradlew buildPart -PbuildPart=postgres
//
// A part is the whole `check` of its modules. `rest` is every module no other part names, the checks
// of the root project and the jars of all modules, so a new module is built without a word here. The
// parts together are `./gradlew build` without the aggregate coverage report.
val buildParts =
    mapOf(
        "postgres" to listOf(":streamrune-postgres"),
        "frameworks" to
            subprojects
                .filter { it.childProjects.isEmpty() && it.path.startsWith(":streamrune-integration:") }
                .map { it.path })

tasks.register("buildPart") {
    description =
        "Runs one part of the build: -PbuildPart=${(buildParts.keys + "rest").joinToString("|")}."
    group = "verification"
    val part = buildPart
    val names = buildParts.keys + "rest"
    if (part == null || part !in names) {
        doFirst { throw GradleException("Pass -PbuildPart=<name>, one of $names") }
    } else if (part == "rest") {
        // A part the workflow does not start would be checked by nobody.
        val started = "part: [${names.joinToString(", ")}]"
        val workflow = file(".github/workflows/build.yml")
        inputs.file(workflow)
        doFirst {
            if (started !in workflow.readText()) {
                throw GradleException("$workflow does not start every part of the build: expected `$started`")
            }
        }
        val elsewhere = buildParts.values.flatten()
        dependsOn("check")
        dependsOn(subprojects.map { "${it.path}:assemble" })
        dependsOn(subprojects.filter { it.path !in elsewhere }.map { "${it.path}:check" })
    } else {
        dependsOn(buildParts.getValue(part).map { "$it:check" })
    }
    finalizedBy("testSummary")
}

// ── The PostgreSQL version matrix ───────────────────────────────────────────────────────────
//
// `postgresTest` is exactly what the `postgres-17` job of build.yml runs: the test task of every
// module that starts a PostgreSQL container, nothing else. Locally:
//
//     ./gradlew postgresTest -PpostgresImage=postgres:17-alpine
//
// (without the property the suites run on PostgresTestImage.DEFAULT, the newest supported server).
tasks.register("postgresTest") {
    description =
        "Runs the PostgreSQL-backed test suites; pass -PpostgresImage=<image> to run them on " +
            "another server version (build.yml runs them on postgres:17-alpine)."
    group = "verification"
    dependsOn(postgresBackedModules.map { "$it:test" })
}

// The test tasks of the modules `-PlibrariesOf` moves to the libraries of a framework's BOM. It
// refuses to run without the property: the suites would run on the catalog's versions, as `build`
// runs them.
tasks.register("frameworkLibrariesTest") {
    description =
        "Runs the suites of the core, the runtime and the stores on the library versions of a " +
            "framework's BOM: -PlibrariesOf=${frameworkBoms.keys.joinToString("|")}."
    group = "verification"
    if (librariesOf == null) {
        val names = frameworkBoms.keys.toList()
        doFirst { throw GradleException("Pass -PlibrariesOf=<name>, one of $names") }
    } else {
        dependsOn(frameworkLibrariesModules.map { "$it:test" })
    }
}

// `verifyPostgresTestImage` is the gate behind "every PostgreSQL container goes through
// PostgresTestImage". A hard-coded image in one forgotten test is invisible by construction — the
// default build is green on it — yet it makes the postgres-17 job run that test on 18, so the CI
// leg would report a version it did not test. Two rules, scanned over every module's sources
// (main, test, jmh, any other source set):
//   1. no source constructs a PostgreSQLContainer itself: it takes one from
//      `PostgresTestImage.container()`, which also keeps its connections reliable on a busy machine
//      (no SSL request, a port Docker forwards reliably); a mention in a comment or a string does not
//      count. No source names a `"postgres:<tag>"` image literal (the shared class itself aside);
//   2. only a module in `postgresBackedModules` constructs or imports PostgreSQLContainer — a
//      module outside it would get neither the shared class nor the postgres-17 job's coverage
//      (a Javadoc mention does not count).
val verifyPostgresTestImage =
    tasks.register("verifyPostgresTestImage") {
        description =
            "Fails when a PostgreSQL Testcontainers container does not come from " +
                "PostgresTestImage.container(), or a module outside postgresBackedModules starts one."
        group = "verification"
        val sharedClass = file("gradle/test-support/org/streamrune/testsupport/PostgresTestImage.java")
        val srcDirByModule = subprojects.associate { it.path to it.projectDir.resolve("src") }
        val sources =
            files(srcDirByModule.values).asFileTree.matching { include("**/*.java") }
        val backed = postgresBackedModules.toSet()
        val known = subprojects.map { it.path }.toSet()
        val root = rootDir
        val report = layout.buildDirectory.file("reports/postgres-test-image.txt")
        inputs.files(sources).withPropertyName("sources")
            .withPathSensitivity(PathSensitivity.RELATIVE)
        inputs.file(sharedClass).withPropertyName("sharedClass")
            .withPathSensitivity(PathSensitivity.NONE)
        outputs.file(report).withPropertyName("report")
        doLast {
            val unknown = backed - known
            if (unknown.isNotEmpty()) {
                throw GradleException(
                    "postgresBackedModules names projects that do not exist: $unknown")
            }
            val imageLiteral = Regex(""""(?:docker\.io/)?(?:library/)?postgres:[0-9A-Za-z][0-9A-Za-z._-]*"""")
            val container = Regex("""new\s+(?:[\w.]+\.)?PostgreSQLContainer\b""")
            // Both container rules read the code only: string literals, comments and Javadoc are
            // blanked first, so a mention such as "never new PostgreSQLContainer" breaks nothing.
            // The image rule reads the text as it is, string literals included.
            val notCode = Regex(""""(?:\\.|[^"\\\n])*"|/\*[\s\S]*?\*/|//[^\n]*""")
            // A construction or an import starts/uses a container; a bare mention (Javadoc) does not.
            val usesContainer = Regex("""new\s+(?:[\w.]+\.)?PostgreSQLContainer\b|import\s+[\w.]+\.PostgreSQLContainer\s*;""")
            val violations = mutableListOf<String>()
            var scanned = 0
            var containers = 0
            sources.files.sorted().forEach { file ->
                if (file == sharedClass) return@forEach
                scanned++
                val text = file.readText()
                val code = notCode.replace(text, " ")
                val module =
                    srcDirByModule.entries
                        .first { (_, dir) -> file.toPath().startsWith(dir.toPath()) }.key
                val where = file.relativeTo(root).path
                if (usesContainer.containsMatchIn(code)) {
                    containers++
                    if (module !in backed) {
                        violations +=
                            "$where: $module starts a PostgreSQL container but is not in " +
                                "postgresBackedModules, so it gets neither PostgresTestImage nor " +
                                "the postgres-17 CI leg"
                    }
                }
                container.findAll(code).forEach {
                    violations +=
                        "$where: new PostgreSQLContainer(...) — take the container from " +
                            "PostgresTestImage.container()"
                }
                imageLiteral.findAll(text).forEach {
                    violations +=
                        "$where: hard-coded image ${it.value} — use PostgresTestImage.container()"
                }
            }
            report.get().asFile.apply {
                parentFile.mkdirs()
                writeText(
                    "sources scanned: $scanned\nfiles using PostgreSQLContainer: " +
                        "$containers\nviolations: ${violations.size}\n")
            }
            if (violations.isNotEmpty()) {
                throw GradleException(
                    "${violations.size} PostgreSQL test-image violation(s) (every container " +
                        "must go through org.streamrune.testsupport.PostgresTestImage so the " +
                        "postgres-17 CI leg really tests 17):\n  " + violations.joinToString("\n  "))
            }
        }
    }

tasks.named("check") { dependsOn(verifyPostgresTestImage) }

// The shared test-support sources live in no module, so no module's spotless can own them (see
// the PostgreSQL-backed modules' wiring in `subprojects`); the root project formats them with the
// same formatter the modules use; the root's `check` runs its spotlessCheck as the modules' do.
apply(plugin = "com.diffplug.spotless")
configure<com.diffplug.gradle.spotless.SpotlessExtension> {
    java {
        target("gradle/test-support/**/*.java", "gradle/api-check/**/*.java")
        googleJavaFormat("1.34.1")
        removeUnusedImports()
    }
}

// ── Binary compatibility with the released version ─────────────────────────────────────────
//
// An application compiled against the released version runs with the new jars without being
// compiled again. `api/<module>.api` cannot show that: it lists what the source says, and it is
// rewritten with every deliberate change. japicmp compares the class files of a module with the
// released jar and fails on a removed or changed public or protected member a caller links to, and
// on a change that an implementor or a caller does not compile with, such as a method without a
// body added to an interface. What is marked @Internal is left out.
//
// The root project fetches the released jars: in a module, Gradle would resolve the released
// coordinates of that module to the module itself.
//
// The version compared with is the newest one CHANGELOG.md lists beside the one being built, so a
// release moves the check on without an edit here.
val releasedVersion =
    providers.fileContents(layout.projectDirectory.file("CHANGELOG.md")).asText.get().let { text ->
        val building =
            (findProperty("releaseVersion") as String? ?: project(":streamrune-core").version.toString())
                .removeSuffix("-SNAPSHOT")
        Regex("(?m)^## \\[(\\d+\\.\\d+\\.\\d+)]").findAll(text).map { it.groupValues[1] }
            .first { it != building }
    }
val binaryCheckedModules = listOf(":streamrune-core", ":streamrune-postgres", ":streamrune-test")

repositories {
    exclusiveContent {
        forRepository { maven("https://maven.streamrune.com") { name = "streamruneReleases" } }
        filter { includeGroup("org.streamrune") }
    }
}

val releasedModules =
    configurations.create("releasedModules") {
        isCanBeConsumed = false
        isTransitive = false
        description = "The released jars verifyBinaryCompatibility compares with."
    }

dependencies {
    binaryCheckedModules.forEach {
        releasedModules("org.streamrune:${it.substringAfterLast(':')}:$releasedVersion")
    }
}

val releasedJars =
    tasks.register<Sync>("releasedJars") {
        description = "Fetches the released jars verifyBinaryCompatibility compares with."
        from(releasedModules)
        into(layout.buildDirectory.dir("released-jars"))
    }

configure(subprojects.filter { it.path in binaryCheckedModules }) {
    val japicmp =
        configurations.create("japicmp") {
            isCanBeConsumed = false
            description = "The binary compatibility checker."
        }
    dependencies.add(japicmp.name, rootProject.libs.japicmp)
    val moduleName = name
    afterEvaluate {
        val jar = tasks.named<Jar>("jar").flatMap { it.archiveFile }
        val releasedJar =
            releasedJars.map { it.destinationDir.resolve("$moduleName-$releasedVersion.jar") }
        val types: FileCollection = files(configurations.named("compileClasspath"))
        val report = layout.buildDirectory.file("reports/binary-compatibility.html")
        val verifyBinaryCompatibility =
            tasks.register<JavaExec>("verifyBinaryCompatibility") {
                group = "verification"
                description =
                    "Fails when code compiled against $releasedVersion does not link to this module."
                classpath = files(japicmp)
                mainClass = "japicmp.JApiCmp"
                inputs.file(jar).withPropertyName("jar").withNormalizer(ClasspathNormalizer::class)
                inputs.files(releasedJars).withPropertyName("released")
                    .withNormalizer(ClasspathNormalizer::class)
                inputs.files(types).withPropertyName("types")
                    .withNormalizer(CompileClasspathNormalizer::class)
                outputs.file(report).withPropertyName("report")
                argumentProviders.add(
                    CommandLineArgumentProvider {
                        listOf(
                            "--old", releasedJar.get().absolutePath,
                            "--new", jar.get().asFile.absolutePath,
                            "--old-classpath", types.asPath,
                            "--new-classpath", types.asPath,
                            "-a", "protected",
                            "--exclude", "@org.streamrune.core.Internal",
                            "--only-modified", "--report-only-summary",
                            "--html-file", report.get().asFile.absolutePath,
                            "--error-on-binary-incompatibility",
                            "--error-on-source-incompatibility")
                    })
            }
        tasks.named("check") { dependsOn(verifyBinaryCompatibility) }
    }
}

// ── The test of the public API checker ─────────────────────────────────────────────────────
//
// gradle/api-check/ApiSurfaceCheckTest.java compiles small fixtures and runs ApiSurfaceCheck on
// them: the exposure rule, the @hidden rule, the baseline difference and what the baseline records.
// Without it a change to the checker could silence a rule while every verifyApiSurface stays green.
// Part of `check` and `quickCheck`; it runs with the source launcher of the Java 25 toolchain.
val testApiSurfaceCheck =
    tasks.register<Exec>("testApiSurfaceCheck") {
        group = "verification"
        description = "Tests the public API checker (gradle/api-check) on compiled fixtures."
        val checkerDir = file("gradle/api-check")
        val scratch = layout.buildDirectory.dir("api-check-test")
        val marker = layout.buildDirectory.file("reports/api-check-test.txt")
        val launcher =
            javaToolchains.launcherFor { languageVersion.set(JavaLanguageVersion.of(25)) }
        inputs.files(fileTree(checkerDir) { include("*.java") }).withPropertyName("checker")
            .withPathSensitivity(PathSensitivity.RELATIVE)
        inputs.property("jdk", launcher.map { it.metadata.javaRuntimeVersion })
        outputs.file(marker).withPropertyName("marker")
        argumentProviders.add(
            CommandLineArgumentProvider {
                listOf(
                    checkerDir.resolve("ApiSurfaceCheckTest.java").absolutePath,
                    scratch.get().asFile.absolutePath)
            })
        doFirst { executable = launcher.get().executablePath.asFile.absolutePath }
        doLast {
            marker.get().asFile.parentFile.mkdirs()
            marker.get().asFile.writeText("ApiSurfaceCheckTest passed\n")
        }
    }
tasks.named("check") { dependsOn(testApiSurfaceCheck) }

// ── testSummary and quickCheck ──────────────────────────────────────────────────────────────
//
// The summary files of the test tasks in this build's task graph, by task path. The map is set once
// the graph is ready (whenReady below); the configuration cache stores it with the graph, so a
// build that reuses the cache entry collects the same files.
val testSummaryFiles = objects.mapProperty<String, String>()

// testSummary declares no inputs or outputs on purpose: it is the printer, so it runs in every build
// that has it in its graph. An up-to-date check would let it skip and print nothing.
val testSummary =
    tasks.register("testSummary") {
        group = "verification"
        description =
            "Collects the summaries of this build's test tasks into " +
                "build/${TestSummary.AGGREGATE} and prints one line."
        val summaries = testSummaryFiles
        val runs = testRuns
        val aggregate = layout.buildDirectory.file(TestSummary.AGGREGATE)
        usesService(runs)
        mustRunAfter(subprojects.map { it.tasks.withType<Test>() })
        doLast {
            val totals =
                TestSummary.aggregate(
                    summaries.get().mapValues { File(it.value) },
                    runs.get().ran(),
                    runs.get().id,
                    aggregate.get().asFile)
            logger.lifecycle(TestSummary.line(totals))
        }
    }

// The modules' test tasks only: they write the summaries and record that they run (subprojects
// above). The root project's own test task has no sources and neither.
gradle.taskGraph.whenReady {
    testSummaryFiles.set(
        allTasks.filterIsInstance<Test>().filter { it.project.parent != null }.associate {
            it.path to
                it.project.layout.buildDirectory.file(TestSummary.fileName(it.name)).get().asFile.path
        })
}

listOf("test", "check", "build").forEach { tasks.named(it) { finalizedBy(testSummary) } }

// The rule of verifyReleaseChecks (ReleaseChecks, near the top of this file) decides its cases as
// its comment says: a red run newer than a green one refuses, a run of another workflow or of a pull
// request does not count. The release gate runs only at release time, so the rule is held to its
// cases here, in every `check` and quickCheck, without contacting GitHub.
val verifyReleaseChecksRule =
    tasks.register("verifyReleaseChecksRule") {
        group = "verification"
        description = "Holds the rule of verifyReleaseChecks to its cases, offline."
        doLast {
            val wrong = ReleaseChecks.selfCheck()
            if (wrong.isNotEmpty()) {
                throw GradleException("verifyReleaseChecks decides these cases wrongly: " + wrong.joinToString("; "))
            }
            logger.lifecycle("The rule of verifyReleaseChecks decides its cases as documented.")
        }
    }
tasks.named("check") { dependsOn(verifyReleaseChecksRule) }

// The fast lane for the edit-compile-test loop: compiles every source set of every module (main,
// test and runtime's JMH benchmarks, as `check` does), runs spotlessCheck (the root's and every
// module's), the tests of dockerFreeModules and the doc-lint tests of docLintModules. JaCoCo report
// and verification and Javadoc are not in its task graph (quickCheckOnly), and the Testcontainers
// suites are left to `build`. Every task it runs is one that `build` runs too. A green quickCheck is
// a fast signal, not a substitute: `./gradlew build` runs before every pull request.
tasks.register("quickCheck") {
    group = "verification"
    description =
        "Compiles every module, runs spotlessCheck, the tests of the Docker-free modules and " +
            "the doc-lint tests; skips JaCoCo and Javadoc."
    dependsOn(subprojects.map { it.tasks.withType<JavaCompile>() })
    dependsOn("spotlessCheck", subprojects.map { "${it.path}:spotlessCheck" })
    dependsOn(dockerFreeModules.map { "$it:test" })
    dependsOn(docLintModules.map { "$it:docLintTest" })
    // The saga_state write ratchet reads source text only and needs no Docker, though its module's
    // other tests do.
    dependsOn(":streamrune-postgres:sagaStateWriteRatchetTest")
    dependsOn(subprojects.map { p -> p.tasks.matching { it.name == "verifyApiSurface" } })
    dependsOn(testApiSurfaceCheck)
    dependsOn(verifyReleaseChecksRule)
    finalizedBy(testSummary)
}

configure(subprojects.filter { it.path in docLintModules }) {
    val testSourceSet = the<SourceSetContainer>()["test"]
    val docLintTest =
        tasks.register<Test>("docLintTest") {
            group = "verification"
            description = "Runs the doc-lint tests: the guides and READMEs against the code they describe."
            testClassesDirs = testSourceSet.output.classesDirs
            classpath = testSourceSet.runtimeClasspath
            // Jupiter only: the ArchUnit engine does not apply the class filter and would run the
            // module's architecture rules here a second time.
            useJUnitPlatform { includeEngines("junit-jupiter") }
            filter { includeTestsMatching("*DocLintTest") }
            inputs
                .files(docLintPageList, docLintPages)
                .withPropertyName("docLintPages")
                .withPathSensitivity(PathSensitivity.RELATIVE)
            // The JaCoCo report of the module depends on `test`; as a finalizer it would drag the
            // whole suite into a standalone doc-lint run. Coverage is measured by `test`, so only
            // the summary finalizer stays (the same choice as streamrune-e2e's brokerTest).
            setFinalizedBy(listOf(":testSummary"))
        }
    tasks.named<Test>("test") { filter { excludeTestsMatching("*DocLintTest") } }
    tasks.named("check") { dependsOn(docLintTest) }
}

// ── Mutation testing, on demand ──────────────────────────────────────────────────────────────
//
// `./gradlew :streamrune-core:pitest` (or `:streamrune-runtime:pitest`) runs PIT over the module:
// it changes the compiled code one small mutation at a time, runs the tests that cover the changed
// line against each mutant, and reports every mutant no test detects. Not part of `check`.
// `-PpitestTargets=` narrows the mutated classes and `-PpitestTests=` the tests run against them
// (comma-separated globs, both `org.streamrune.*` by default):
//
//     ./gradlew :streamrune-runtime:pitest -PpitestTargets=org.streamrune.runtime.saga.* \
//         -PpitestTests=org.streamrune.runtime.saga.*
//
// The repository-text ratchets are left out of the tests: they read files rather than exercise
// the mutated code, and LogSinkPolicyRatchetTest needs a system property only the `test` task
// supplies. The module's own `testRuntimeOnly` launcher is the one PIT uses, so the plugin adds
// none of its own and the `test` task's inputs stay as they are.
val mutationTestedModules = setOf(":streamrune-core", ":streamrune-runtime")
val pitEngineVersion = libs.versions.pitest.asProvider().get()
val pitJunit5PluginVersion = libs.versions.pitest.junit5.plugin.get()

configure(subprojects.filter { it.path in mutationTestedModules }) {
    apply(plugin = "info.solidsoft.pitest")
    val globs = { property: String ->
        providers
            .gradleProperty(property)
            .map { value -> value.split(',').map { it.trim() }.filter { it.isNotEmpty() } }
            .orElse(listOf("org.streamrune.*"))
    }
    configure<info.solidsoft.gradle.pitest.PitestPluginExtension> {
        pitestVersion.set(pitEngineVersion)
        junit5PluginVersion.set(pitJunit5PluginVersion)
        addJUnitPlatformLauncher.set(false)
        targetClasses.set(globs("pitestTargets"))
        targetTests.set(globs("pitestTests"))
        excludedTestClasses.set(listOf("org.streamrune.*RatchetTest"))
        threads.set(4)
        outputFormats.set(listOf("HTML", "XML"))
        timestampedReports.set(false)
    }
    tasks.named("pitest") {
        val report = layout.buildDirectory.file("reports/pitest/index.html")
        doLast { logger.lifecycle("Mutation report: ${report.get().asFile}") }
    }
}
