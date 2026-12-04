description = "StreamRune core API: event store contracts, aggregate state, event envelopes, upcasting."

// Minimal dependencies — jackson-annotations is needed for serialization support in downstream modules.
// No type of this module uses jackson-databind, so it is not on a consumer's classpath through core:
// a module whose public signatures name a databind type (ObjectMapper) declares it as `api` itself.
// The tests of core serialize its types, so databind is a test dependency.
dependencies {
    api(libs.jackson.annotations)
    testImplementation(libs.jackson.databind)
    testImplementation(project(":streamrune-test"))
    testImplementation(libs.assertj.core)
}

// ── core publishes only jackson-annotations ──────────────────────────────────
//
// Both `api` and `implementation` end up in the published POM (compile and runtime scope), so
// databind declared either way reaches every consumer. The check reads the resolved runtime
// classpath, which holds exactly those two scopes plus `runtimeOnly`, test dependencies excluded.
val verifyPublishedJackson = tasks.register("verifyPublishedJackson") {
    description = "Fails when streamrune-core publishes a Jackson artifact other than jackson-annotations."
    group = "verification"
    val jackson = configurations.getByName("runtimeClasspath").incoming.resolutionResult.rootComponent.map { root ->
        root.dependencies
            .filterIsInstance<org.gradle.api.artifacts.result.ResolvedDependencyResult>()
            .map { it.selected.moduleVersion!! }
            .filter { it.group.startsWith("com.fasterxml.jackson") || it.group.startsWith("tools.jackson") }
            .map { "${it.group}:${it.name}" }
            .distinct()
            .sorted()
    }
    inputs.property("jackson", jackson)
    doLast {
        val unexpected = jackson.get() - "com.fasterxml.jackson.core:jackson-annotations"
        if (unexpected.isNotEmpty()) {
            throw GradleException(
                "streamrune-core publishes $unexpected. Only jackson-annotations may be part of its " +
                    "published dependencies: a module whose public signatures name a databind type " +
                    "declares databind as `api` itself, and the tests of core use `testImplementation`.")
        }
    }
}
tasks.named("check") { dependsOn(verifyPublishedJackson) }

// ── The log-sink ratchet must RUN on the build that breaks it ────────────────
//
// LogSinkPolicyRatchetTest reads every module's `src/main/java` at runtime, but Gradle knew only
// about THIS module's sources, classes and classpath. streamrune-core depends on nothing, so
// adding an unsanitized log sink in streamrune-runtime — the 63rd site, the exact event the
// ratchet exists to catch — changed none of :streamrune-core:test's declared inputs. With
// `org.gradle.caching=true` (gradle.properties) and a build cache CI persists across runs, the
// task went UP-TO-DATE locally and FROM-CACHE on CI: the enforcement never executed, the build
// reported green, and the unsanitized sink shipped. Reproduced without these inputs — a genuine
// violation planted in SagaTimeoutRunner left `> Task :streamrune-core:test UP-TO-DATE` and
// BUILD SUCCESSFUL, while the same tree with `--rerun` failed the ratchet.
//
// Declaring the scanned tree as an input makes the task re-run exactly when what it scans
// changes. The cost is honest and bounded: a main-source edit in any module now re-runs core's
// test suite. Editing a leaf module (say streamrune-quarkus) is the only case that pays anything
// new — an edit to core/runtime already invalidated most of the repo's test tasks through the
// ordinary dependency graph.
//
// THE NEXT DEFECT THIS COULD BECOME: these globs drifting away from the test's own
// `productionSources()` rule, which would silently under-declare (a module at a nesting depth the
// globs miss re-opens the hole, and nothing would report it). So the correspondence is not left
// to inspection — the manifest below hands Gradle's declared list to the test, which fails when
// what it scanned and what Gradle declared differ in either direction.
val logSinkPolicySources =
    fileTree(rootDir) {
        // Mirrors LogSinkPolicyRatchetTest#productionSources: every .java under any module's
        // src/main/java, at any nesting depth, excluding build output and the stale nested
        // checkouts in .worktrees.
        include("**/src/main/java/**/*.java")
        exclude("**/build/**")
        exclude("**/.worktrees/**")
        // Pure walk pruning: neither can contain a `src/main/java/**.java` path, so excluding
        // them cannot remove anything the test scans.
        exclude(".git/**")
        exclude(".gradle/**")
    }

val logSinkPolicySourceManifest =
    tasks.register("logSinkPolicySourceManifest") {
        group = "verification"
        description =
            "Writes the production-source list declared as an input of the log-sink policy " +
                "ratchet, so the test can prove the declaration covers what it scans."
        val sources = logSinkPolicySources
        val repoRoot = rootDir
        val manifest = layout.buildDirectory.file("logsink-policy/declared-sources.txt")
        inputs
            .files(sources)
            .withPropertyName("logSinkPolicySources")
            .withPathSensitivity(PathSensitivity.RELATIVE)
        outputs.file(manifest)
        doLast {
            val file = manifest.get().asFile
            file.parentFile.mkdirs()
            file.writeText(
                sources.files
                    .map { it.relativeTo(repoRoot).invariantSeparatorsPath }
                    .sorted()
                    .joinToString("\n"),
            )
        }
    }

// InternalTrackerIdRatchetTest reads every public text file in the repository (sources, guides,
// build files, the files without an extension it reads by name), so a change to any of them must
// re-run it. Mirrors the test's own walk: the same pruned directories, extensions and names, and the
// test fails when the extensions and names included here are not the ones it reads, or when the
// files Gradle resolves for publicTextInputs are not the files it reads (publicTextSourceManifest).
// The internal planning directory's name is built from pieces, as in the test, so no published file
// names it.
val planningDirectory = "super" + "powers"
val publicTextSources =
    fileTree(rootDir) {
        include("**/*.java", "**/*.md", "**/*.kts", "**/*.gradle", "**/*.toml", "**/*.properties")
        include("**/*.yml", "**/*.yaml", "**/*.sql", "**/*.sh", "**/*.bat", "**/*.xml", "**/*.json")
        include("**/*.txt", "**/*.py", "**/.gitmessage", "**/.gitignore", "**/LICENSE", "**/NOTICE")
        include("**/CODEOWNERS", "**/pre-commit", "**/gradlew")
        exclude("**/build/**", "**/out/**", "**/.worktrees/**", "**/.idea/**", "**/.vscode/**")
        exclude("**/node_modules/**", "**/.kotlin/**", "**/scratchpad/**", "**/.$planningDirectory/**")
        exclude("**/.claude/**", "docs/$planningDirectory/**", "scripts/sonar/**")
        exclude("sonar-project.properties", ".git/**", ".gradle/**")
    }

// Gradle's default excludes drop every file named .gitignore from a file tree, whatever the tree
// includes, so the repository's .gitignore, which the test reads by name, is declared on its own. A
// .gitignore in a subdirectory needs a line of its own here too: the test fails when it reads a file
// that is not declared.
val publicTextInputs = files(publicTextSources, rootDir.resolve(".gitignore"))

// Hands the files Gradle resolves for publicTextInputs to the test, which fails when they are not
// the files its walk reads: a file the walk reads and Gradle does not declare would let an edit of
// it keep an earlier result.
val publicTextSourceManifest =
    tasks.register("publicTextSourceManifest") {
        group = "verification"
        description =
            "Writes the public-text file list declared as an input of the tracker-id ratchet, so " +
                "the test can prove the declaration covers what it scans."
        val sources = publicTextInputs
        val repoRoot = rootDir
        val manifest = layout.buildDirectory.file("public-text/declared-sources.txt")
        inputs
            .files(sources)
            .withPropertyName("publicTextSources")
            .withPathSensitivity(PathSensitivity.RELATIVE)
        outputs.file(manifest)
        doLast {
            val file = manifest.get().asFile
            file.parentFile.mkdirs()
            file.writeText(
                sources.files
                    .filter { it.isFile }
                    .map { it.relativeTo(repoRoot).invariantSeparatorsPath }
                    .sorted()
                    .joinToString("\n"),
            )
        }
    }

tasks.named<Test>("test") {
    inputs
        .files(publicTextInputs)
        .withPropertyName("publicTextSources")
        .withPathSensitivity(PathSensitivity.RELATIVE)
    inputs
        .files(logSinkPolicySources)
        .withPropertyName("logSinkPolicySources")
        .withPathSensitivity(PathSensitivity.RELATIVE)
    dependsOn(logSinkPolicySourceManifest, publicTextSourceManifest)
    val manifest = logSinkPolicySourceManifest.map { it.outputs.files.singleFile }
    val publicTextManifest = publicTextSourceManifest.map { it.outputs.files.singleFile }
    // Passed through an argument provider rather than `systemProperty` so the absolute path never
    // enters the task's cache key (the same shape streamrune-quarkus uses for its jar path).
    jvmArgumentProviders.add(
        org.gradle.process.CommandLineArgumentProvider {
            listOf(
                "-Dstreamrune.logsink.declared-sources=${manifest.get().absolutePath}",
                "-Dstreamrune.publictext.declared-sources=${publicTextManifest.get().absolutePath}",
            )
        },
    )
}

// MetricNamesDocLintTest reads the guides, the integration-api README and the pages listed in
// gradle/doc-lint-pages.txt (docLintTest, see the root build, which declares that list and its
// pages): declared, so an edit to any of them re-runs it.
tasks.named<Test>("docLintTest") {
    inputs
        .files(
            fileTree(rootDir.resolve("docs/guide")) { include("**/*.md") },
            rootDir.resolve("streamrune-integration/streamrune-integration-api/README.md"),
        )
        .withPropertyName("meterDocs")
        .withPathSensitivity(PathSensitivity.RELATIVE)
}
