// Jandex (io.smallrye:jandex) is used below to generate META-INF/jandex.idx for the
// published jar so Quarkus applications index this library without configuration.
buildscript {
    repositories {
        mavenCentral()
    }
    dependencies {
        classpath("io.smallrye:jandex:3.6.0")
    }
}

description = "StreamRune Quarkus integration: CDI producers, config mapping, request filter, lifecycle."

dependencies {
    api(project(":streamrune-core"))
    api(project(":streamrune-runtime"))
    // api: the event store is in the published POM (the producers build the Postgres stores), at
    // compile scope because public producer methods name Postgres store types.
    api(project(":streamrune-postgres"))
    api(project(":streamrune-integration:streamrune-integration-api"))

    // Crypto engine modules
    api(project(":streamrune-crypto:streamrune-crypto-api"))
    api(project(":streamrune-crypto:streamrune-filesystem-crypto"))
    api(project(":streamrune-crypto:streamrune-postgres-crypto"))
    api(project(":streamrune-crypto:streamrune-vault-crypto"))
    api(project(":streamrune-crypto:streamrune-aws-kms-crypto"))

    implementation(libs.aws.kms)
    // api: public types take and implement Quarkus, CDI, MicroProfile Config, Mutiny and Quarkus
    // Security (SecurityIdentity) types, which these bring.
    api(libs.quarkus.core)
    api(libs.quarkus.arc)
    api(libs.quarkus.security.api)
    implementation(libs.quarkus.vertx)
    compileOnly(libs.quarkus.rest)
    compileOnly(libs.quarkus.smallrye.health)
    // api: the tracing producer takes an OpenTelemetry instance.
    api(libs.opentelemetry.api)
    compileOnly(libs.quarkus.security)
    // The crypto-forget LISTEN pool is opened from the application's Agroal datasource settings
    // when the injected DataSource is Agroal (every quarkus-agroal application); compile-only so an
    // application without Agroal does not inherit it. In a native image without Agroal the class
    // that leads to the Agroal-typed code is substituted (org.streamrune.quarkus.graal.Target_AgroalAccess).
    compileOnly(libs.agroal.api)
    // Annotations of the native-image substitution in org.streamrune.quarkus.graal; the image
    // builder provides them, so nothing is added to the application.
    compileOnly(libs.graalvm.nativeimage)
    testImplementation(libs.graalvm.nativeimage)
    testImplementation(libs.micrometer.core)
    testImplementation(libs.jakarta.validation.api)
    testImplementation(libs.quarkus.security)
    testImplementation(libs.quarkus.rest)
    // SseWireFormatTest serves SseController through Quarkus REST over HTTP (QuarkusRestTestServer).
    testImplementation(libs.quarkus.rest.processor)
    testImplementation(libs.quarkus.smallrye.health)

    // Testing
    // Same Jandex version the jandexIndex task below uses to WRITE META-INF/jandex.idx, so
    // JandexConfigMappingIndexTest reads the shipped index with a format-compatible IndexReader.
    testImplementation("io.smallrye:jandex:3.6.0")
    testImplementation(libs.assertj.core)
    testImplementation(project(":streamrune-test"))
    // The configuration oracle the doc-lint test holds the guides and the metadata against.
    testImplementation(project(":streamrune-integration:streamrune-integration-tck"))
    // The boot test of an at-least-once projection beside a TRANSACTIONAL_LOCAL one awaits its write.
    testImplementation(libs.awaitility)
    testImplementation(project(":streamrune-postgres"))
    testImplementation(libs.quarkus.junit)
    // Real-Arc container boot test (QuarkusBeanWiringTest): QuarkusUnitTest builds a synthetic
    // deployment in-process and boots a genuine Arc container, so @DefaultBean resolution,
    // @ConfigMapping binding, and app-bean-wins-over-default are actually exercised — the defect
    // class that shipped the Micronaut DI bug. quarkus-arc-deployment supplies the Arc augmentation
    // step QuarkusUnitTest runs; both are test-only and never leak into the published jar.
    testImplementation(libs.quarkus.junit.internal)
    testImplementation(libs.quarkus.arc.deployment)
    testImplementation("org.junit.jupiter:junit-jupiter")
    testImplementation(libs.mockito.core)
    testImplementation(libs.opentelemetry.sdk.testing)
    // A real Agroal pool against a PostgreSQL container, the DataSource shape quarkus-agroal injects.
    testImplementation(libs.agroal.api)
    testImplementation(libs.agroal.pool)
    testImplementation(libs.postgresql)
    testImplementation(libs.bundles.testcontainers.pg)
    // QuarkusSqliteSelectionTest boots the producers on streamrune.backend=sqlite. Test scope only:
    // the integration loads the SQLite backend by name and names no SQLite type, so the published
    // POM gains no SQLite dependency; an application adds the modules itself.
    testImplementation(project(":streamrune-sqlite"))
    testImplementation(project(":streamrune-crypto:streamrune-sqlite-crypto"))
}

// The Quarkus version the tests run on: the one the module is compiled against and publishes or,
// with -PquarkusTestVersion=<version>, a newer one, which the `quarkus-4` CI job names. Its BOM
// raises the runtime classpath of the tests as a whole, as an application's BOM does. Compilation
// and the published POM stay on the catalog's version. QuarkusVersionTest checks that the test JVM
// runs on the version named here; as a system property it is a test-task input too.
val quarkusTestVersion = providers.gradleProperty("quarkusTestVersion").orNull

dependencies {
    quarkusTestVersion?.let { testRuntimeOnly(platform("io.quarkus:quarkus-bom:$it")) }
}

tasks.withType<Test>().configureEach {
    systemProperty(
        "expected-quarkus-version",
        quarkusTestVersion ?: libs.versions.quarkus.asProvider().get(),
    )
}

// The native-image metadata for Flyway is checked against the Flyway the Quarkus BOM manages as
// well as against the one on the test classpath: an application that enforces that BOM, or is built
// with Maven, runs it. The BOM alone decides the version, so an update of the BOM brings its Flyway.
/** Passes the jars of one BOM's Flyway to the tests as a system property named after the BOM. */
class ManagedFlyway(@get:Input val bom: String, @get:Classpath val jars: FileCollection) :
    CommandLineArgumentProvider {
    override fun asArguments() = listOf("-Dstreamrune.test.managed-flyway.$bom=${jars.asPath}")
}

listOfNotNull(libs.versions.quarkus.asProvider().get(), quarkusTestVersion).distinct().forEach { version ->
    val flyway = configurations.create("flywayOfQuarkus$version") {
        isCanBeConsumed = false
        attributes {
            attribute(Usage.USAGE_ATTRIBUTE, objects.named(Usage.JAVA_RUNTIME))
        }
    }
    dependencies {
        // The BOM of the build file in docs/guide/frameworks.md.
        flyway(enforcedPlatform("io.quarkus.platform:quarkus-bom:$version"))
        flyway("org.flywaydb:flyway-core")
        flyway("org.flywaydb:flyway-database-postgresql")
    }
    tasks.withType<Test>().configureEach {
        jvmArgumentProviders += ManagedFlyway("quarkus-bom-$version", flyway)
    }
}

// streamrune-sqlite's driver loads its native library and its instance guard calls flock(2)
// through the Foreign Function and Memory API; enabling native access keeps the JVM's
// restricted-method warnings out of the test output.
tasks.withType<Test>().configureEach {
    jvmArgs("--enable-native-access=ALL-UNNAMED")
}

// A test JVM without streamrune-sqlite-crypto: streamrune.backend=sqlite with a crypto engine
// enabled must fail naming the module. BackendSelection loads the class with its own class loader,
// so the module leaves the classpath.
val sqliteCryptoAbsentTestClass = "org.streamrune.quarkus.QuarkusSqliteCryptoAbsentTest"

val quarkusTestSourceSet = project.the<SourceSetContainer>()["test"]

val sqliteCryptoAbsentTest =
    tasks.register<Test>("sqliteCryptoAbsentTest") {
        group = "verification"
        description = "Boots streamrune.backend=sqlite with a crypto engine and no streamrune-sqlite-crypto."
        testClassesDirs = quarkusTestSourceSet.output.classesDirs
        classpath =
            quarkusTestSourceSet.runtimeClasspath.filter {
                !it.path.contains("streamrune-sqlite-crypto")
            }
        filter { includeTestsMatching(sqliteCryptoAbsentTestClass) }
    }

tasks.named<Test>("test") { filter { excludeTestsMatching(sqliteCryptoAbsentTestClass) } }

// Generates a Jandex index (META-INF/jandex.idx) from the compiled classes and packages
// it into the jar. Quarkus indexes dependency jars that ship either a Jandex index or a
// META-INF/beans.xml (this module ships both); without one of them, CDI producers and
// JAX-RS providers in this library are invisible to applications.
val jandexOutputDir = layout.buildDirectory.dir("generated/jandex")

val jandexIndex = tasks.register("jandexIndex") {
    dependsOn(tasks.named("classes"))
    val classesDirs = sourceSets["main"].output.classesDirs
    val indexFile = jandexOutputDir.get().file("META-INF/jandex.idx").asFile
    inputs.files(classesDirs)
    outputs.file(indexFile)
    doLast {
        val indexer = org.jboss.jandex.Indexer()
        classesDirs.files
            .flatMap { dir -> dir.walkTopDown().filter { it.isFile && it.extension == "class" }.toList() }
            .sortedBy { it.path }
            .forEach { classFile -> classFile.inputStream().use { indexer.index(it) } }
        indexFile.parentFile.mkdirs()
        indexFile.outputStream().use { org.jboss.jandex.IndexWriter(it).write(indexer.complete()) }
    }
}

tasks.named<Jar>("jar") {
    dependsOn(jandexIndex)
    from(jandexOutputDir)
}

// JandexConfigMappingIndexTest reads the assembled jar's META-INF/jandex.idx to prove the
// @ConfigMapping interface stays indexed — the only thing that makes StreamRuneQuarkusProperties
// resolvable in a published-jar consumer (this is a plain CDI-producers library, no -deployment
// module). Wire the test to the jar artifact and hand its path over via a system property.
tasks.named<Test>("test") {
    val jarArtifact = tasks.named<Jar>("jar").flatMap { it.archiveFile }
    dependsOn(tasks.named("jar"))
    jvmArgumentProviders.add(
        org.gradle.process.CommandLineArgumentProvider {
            listOf("-Dstreamrune.quarkus.jar=${jarArtifact.get().asFile.absolutePath}")
        },
    )
}

// A test JVM without Agroal: agroal-api is compile-only, so an application without quarkus-agroal
// has none of its jars, and the saga parallelism startup check must load and run there. A class
// loader that hides a package cannot hide it from the classes the parent defines, so the jars leave
// the classpath. The main test task leaves the tests out: Agroal is on its classpath. The SQLite
// pool-size check of the bundle producer reads the pool's size through the same class. The condition
// of the native-image Agroal substitution is checked there too.
val agroalAbsentTestClasses =
    listOf(
        "org.streamrune.quarkus.SagaParallelismAgroalAbsentTest",
        "org.streamrune.quarkus.SqlitePoolCheckAgroalAbsentTest",
        "org.streamrune.quarkus.graal.AgroalSubstitutionsAgroalAbsentTest",
    )

val agroalAbsentTest =
    tasks.register<Test>("agroalAbsentTest") {
        group = "verification"
        description =
            "Runs the saga parallelism and SQLite pool-size checks, and the condition of the " +
                "native-image Agroal substitution, on a classpath without the Agroal jars."
        val testSourceSet = project.the<SourceSetContainer>()["test"]
        testClassesDirs = testSourceSet.output.classesDirs
        classpath = testSourceSet.runtimeClasspath.filter { !it.name.startsWith("agroal-") }
        filter { agroalAbsentTestClasses.forEach { includeTestsMatching(it) } }
    }

tasks.named<Test>("test") {
    filter { agroalAbsentTestClasses.forEach { excludeTestsMatching(it) } }
}

tasks.named("check") {
    dependsOn(agroalAbsentTest)
}

// The versions this build declares for libraries the Quarkus BOM manages must stay in step with it.
// Gradle resolves the highest version requested, so a higher declared version replaces the
// Quarkus-managed one in a Gradle-built Quarkus application.
// - Micrometer: at most the managed version. The Quarkus Micrometer extension's native-image
//   configuration is written for the managed version, and the image fails to build with a newer one.
// - The OpenTelemetry API (an api dependency): at most the managed version. A higher one would run
//   beside the older OpenTelemetry SDK the Quarkus OpenTelemetry extension brings.
// - The Quarkus Security API (io.quarkus.security:quarkus-security, an api dependency) and Agroal
//   (compileOnly): exactly the managed version, the one the application's Quarkus runs.
// The configuration below resolves each with only the Quarkus BOM deciding the version.
val quarkusManaged: Configuration = configurations.create("quarkusManaged") {
    isCanBeConsumed = false
    isCanBeResolved = true
}

dependencies {
    quarkusManaged(platform(libs.quarkus.bom))
    quarkusManaged("io.micrometer:micrometer-core")
    quarkusManaged("io.opentelemetry:opentelemetry-api")
    quarkusManaged("io.quarkus.security:quarkus-security")
    quarkusManaged("io.agroal:agroal-api")
}

/** The rule of verifyQuarkusManagedVersions, with the cases verifyQuarkusManagedVersionsRule holds it to. */
private object QuarkusManagedVersions {

    /** Why a module may be declared at most at the managed version, by module. */
    val atMost =
        mapOf(
            "io.micrometer:micrometer-core" to
                "a higher version replaces the Quarkus-managed one in Gradle-built Quarkus " +
                "applications and breaks their native image",
            "io.opentelemetry:opentelemetry-api" to
                "a higher version replaces the Quarkus-managed one in Gradle-built Quarkus " +
                "applications, beside the older OpenTelemetry SDK of the Quarkus extension",
        )

    /**
     * Whether `declared` is a higher version than `managed`, number by number; the shorter one
     * counts as followed by zeros, so 1.62.0.1 is above 1.62.0 and 1.62 equals 1.62.0.
     */
    fun exceeds(declared: String, managed: String): Boolean {
        fun parts(version: String) = version.split('.', '-').mapNotNull { it.toIntOrNull() }
        val d = parts(declared)
        val m = parts(managed)
        return (0 until maxOf(d.size, m.size))
            .map { d.getOrElse(it) { 0 } to m.getOrElse(it) { 0 } }
            .firstOrNull { (dp, mp) -> dp != mp }
            ?.let { (dp, mp) -> dp > mp } ?: false
    }

    /** The declared versions out of step with the managed ones; empty when every one is in step. */
    fun problems(declared: Map<String, String>, managed: Map<String, String>): List<String> =
        declared.mapNotNull { (module, version) ->
            val bom = managed[module]
            val reason = atMost[module]
            when {
                bom == null -> "$module $version, but the Quarkus BOM does not manage $module."
                reason != null && exceeds(version, bom) ->
                    "$module $version, but the Quarkus BOM manages $bom. Declare at most $bom: $reason."
                reason == null && version != bom ->
                    "$module $version, but the Quarkus BOM manages $bom. Declare $bom, the " +
                        "version the application's Quarkus runs."
                else -> null
            }
        }

    /** The cases the rule must decide as written above; returns the cases it decides otherwise. */
    fun selfCheck(): List<String> {
        val micrometer = "io.micrometer:micrometer-core"
        val otel = "io.opentelemetry:opentelemetry-api"
        val security = "io.quarkus.security:quarkus-security"
        data class Case(val name: String, val module: String, val declared: String, val managed: String?, val pass: Boolean)
        val cases =
            listOf(
                Case("an at-most module at the managed version", otel, "1.62.0", "1.62.0", true),
                Case("an at-most module below the managed version", otel, "1.47.0", "1.62.0", true),
                Case("an at-most module a patch above", otel, "1.62.1", "1.62.0", false),
                Case("an at-most module a minor above, lower patch", micrometer, "1.17.0", "1.16.5", false),
                Case("versions compare by number, not text", micrometer, "1.9.0", "1.10.0", true),
                Case("a two-digit minor above a one-digit one", otel, "1.69.0", "1.9.0", false),
                Case("a longer version above", otel, "1.62.0.1", "1.62.0", false),
                Case("a patch above a version without one", otel, "1.62.1", "1.62", false),
                Case("a shorter version equal to a longer one", otel, "1.62", "1.62.0", true),
                Case("an exact module at the managed version", security, "2.3.2", "2.3.2", true),
                Case("an exact module below the managed version", security, "2.3.1", "2.3.2", false),
                Case("an exact module above the managed version", security, "2.3.3", "2.3.2", false),
                Case("a module the BOM does not manage", otel, "1.47.0", null, false),
            )
        return cases.mapNotNull { case ->
            val managed = if (case.managed == null) emptyMap() else mapOf(case.module to case.managed)
            val passes = problems(mapOf(case.module to case.declared), managed).isEmpty()
            if (passes == case.pass) null else case.name
        }
    }
}

val verifyQuarkusManagedVersions = tasks.register("verifyQuarkusManagedVersions") {
    description =
        "Fails when a declared version of a library the Quarkus BOM manages is out of step with it."
    group = "verification"
    val declared =
        mapOf(
            "io.micrometer:micrometer-core" to libs.versions.micrometer.get(),
            "io.opentelemetry:opentelemetry-api" to libs.versions.opentelemetry.api.get(),
            "io.quarkus.security:quarkus-security" to libs.versions.quarkus.security.api.get(),
            "io.agroal:agroal-api" to libs.versions.agroal.get(),
        )
    val managed = quarkusManaged.incoming.resolutionResult.rootComponent.map { root ->
        root.dependencies
            .filterIsInstance<org.gradle.api.artifacts.result.ResolvedDependencyResult>()
            .map { it.selected.moduleVersion!! }
            .associate { "${it.group}:${it.name}" to it.version }
    }
    inputs.property("declared", declared)
    inputs.property("managed", managed)
    doLast {
        val problems = QuarkusManagedVersions.problems(declared, managed.get())
        if (problems.isNotEmpty()) {
            throw GradleException(
                "gradle/libs.versions.toml declares " + problems.joinToString("\n  and "),
            )
        }
    }
}

// The rule above decides its cases as its comment says, held to them in every `check` without
// resolving the Quarkus BOM.
val verifyQuarkusManagedVersionsRule = tasks.register("verifyQuarkusManagedVersionsRule") {
    description = "Holds the rule of verifyQuarkusManagedVersions to its cases."
    group = "verification"
    doLast {
        val wrong = QuarkusManagedVersions.selfCheck()
        if (wrong.isNotEmpty()) {
            throw GradleException(
                "verifyQuarkusManagedVersions decides these cases wrongly: " + wrong.joinToString("; "),
            )
        }
        logger.lifecycle("The rule of verifyQuarkusManagedVersions decides its cases as documented.")
    }
}

tasks.named("check") {
    dependsOn(verifyQuarkusManagedVersions, verifyQuarkusManagedVersionsRule, sqliteCryptoAbsentTest)
}

// ConfigurationDocLintTest reads the guides, this module's README, the pages listed in
// gradle/doc-lint-pages.txt (declared by the root build) and the main sources of this module and of
// streamrune-integration-api (the keys read in code) (docLintTest, see the root build): declared, so
// an edit to any of them re-runs it.
tasks.named<Test>("docLintTest") {
    inputs
        .files(
            fileTree(rootDir.resolve("docs/guide")) { include("**/*.md") },
            file("README.md"),
            fileTree("src/main/java") { include("**/*.java") },
            fileTree(rootDir.resolve("streamrune-integration/streamrune-integration-api/src/main/java")) {
                include("**/*.java")
            },
        )
        .withPropertyName("configurationDocs")
        .withPathSensitivity(PathSensitivity.RELATIVE)
}

// IntegrationWiringContract, which this module's test task runs, reads the production guide (the
// health check names, the saga warning it quotes) and the configuration reference: declared, so an
// edit to either re-runs the contract.
tasks.named<Test>("test") {
    inputs
        .files(
            rootDir.resolve("docs/guide/production.md"),
            rootDir.resolve("docs/guide/configuration.md"),
        )
        .withPropertyName("wiringContractGuides")
        .withPathSensitivity(PathSensitivity.RELATIVE)
}
