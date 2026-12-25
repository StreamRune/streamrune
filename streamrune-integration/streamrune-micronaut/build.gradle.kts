description = "StreamRune Micronaut integration: factory beans, configuration properties, HTTP filter."

dependencies {
    annotationProcessor(libs.micronaut.inject.java)
    // Writes the Serde introspections GdprResultSerde imports.
    annotationProcessor(libs.micronaut.serde.processor)
    testAnnotationProcessor(libs.micronaut.inject.java)
    // Writes the Serde introspections of the tests' own events, JSON annotations included.
    testAnnotationProcessor(libs.micronaut.serde.processor)

    api(project(":streamrune-core"))
    api(project(":streamrune-runtime"))
    api(project(":streamrune-crypto:streamrune-crypto-api"))
    api(project(":streamrune-crypto:streamrune-filesystem-crypto"))
    api(project(":streamrune-crypto:streamrune-postgres-crypto"))
    api(project(":streamrune-crypto:streamrune-vault-crypto"))
    api(project(":streamrune-crypto:streamrune-aws-kms-crypto"))
    // The event store is in the published POM: StreamRuneMicronautModule references
    // PostgresEventStoreFactory/PostgresAuditStore/etc. from a @Requires(beans = DataSource.class)
    // @Factory method, so an application without it fails at context startup with
    // NoClassDefFoundError. There is no streamrune-micronaut-starter, so this module carries it
    // directly; api (compile scope), because public factory methods name Postgres store types.
    api(project(":streamrune-postgres"))
    api(project(":streamrune-integration:streamrune-integration-api"))

    // Micronaut core. api: public types take and implement Micronaut context, event, HTTP and
    // JSON types, which micronaut-runtime and micronaut-inject bring.
    api(libs.micronaut.runtime)
    implementation(libs.micronaut.http.server.netty)
    api(libs.micronaut.inject)
    implementation(libs.micronaut.validation)
    // api: the SSE controller takes the application's Micronaut JsonMapper.
    api(libs.micronaut.json.core)
    implementation(libs.micronaut.serde.jackson)
    implementation(libs.jakarta.annotation.api)
    implementation(libs.snakeyaml)

    // AWS SDK
    implementation(libs.aws.kms)

    // Health
    compileOnly(libs.micronaut.management)
    compileOnly(libs.opentelemetry.api)
    compileOnly(libs.micronaut.security)
    testImplementation(libs.micronaut.security)

    // Reactive. api: the SSE controller returns a Reactor Flux.
    api(libs.reactor.core)

    // Testing
    testImplementation(libs.assertj.core)
    testImplementation(project(":streamrune-test"))
    // The configuration oracle the doc-lint test holds the guides and the metadata against.
    testImplementation(project(":streamrune-integration:streamrune-integration-tck"))
    // The boot test that runs a TRANSACTIONAL_LOCAL and an AT_LEAST_ONCE_IDEMPOTENT projection on one
    // runner awaits their writes; no other dependency puts Awaitility on this test classpath.
    testImplementation(libs.awaitility)
    testImplementation(
        "io.micronaut:micronaut-http-client:${libs.versions.micronaut.asProvider().get()}")
    testImplementation(project(":streamrune-postgres"))
    testImplementation(libs.micronaut.management)
    testImplementation(libs.micronaut.test.junit5)
    testImplementation("org.junit.jupiter:junit-jupiter")
    testImplementation(libs.mockito.core)
    // MicronautOutboxMetricsWiringTest builds the factory's MicrometerStreamRuneMetrics over a
    // SimpleMeterRegistry to pin the four blockage/skip series, like Spring's and Quarkus's.
    testImplementation(libs.micrometer.core)
    testImplementation(libs.reactor.test)
    testImplementation(libs.opentelemetry.sdk.testing)
    // Mirroring the streamrune-runtime and streamrune-postgres precedent: the
    // SseController failure-path WARNs are only observable as the log line itself, so pinning them
    // needs a real slf4j binding whose events a test can capture (logback ListAppender). Without
    // it this module's tests bound slf4j to NOP. Test scope only — no main artifact gains a logging
    // backend. Quiet defaults in src/test/resources/logback-test.xml.
    testImplementation(libs.logback.classic)
    // The context test that boots the default wiring over a real PostgreSQL database (the event
    // store checks the server version and migrates the schema when it is built).
    testImplementation(libs.postgresql)
    testImplementation(libs.bundles.testcontainers.pg)
    // MicronautSqliteSelectionTest boots the integration on streamrune.backend=sqlite. Test scope
    // only: the integration loads the SQLite backend by name and names no SQLite type, so the
    // published POM gains no SQLite dependency; an application adds the modules itself.
    testImplementation(project(":streamrune-sqlite"))
    testImplementation(project(":streamrune-crypto:streamrune-sqlite-crypto"))
}

// The micronaut-core version the tests run on: the one the module is compiled against and publishes
// or, with -PmicronautTestVersion=<version>, a newer one, which the `micronaut-5.3` CI job names.
// Its BOM raises the runtime classpath of the tests as a whole, as an application's BOM does.
// Compilation and the published POM stay on the catalog's version. MicronautVersionTest checks that
// the test JVM runs on the version named here; as a system property it is a test-task input too.
val micronautTestVersion = providers.gradleProperty("micronautTestVersion").orNull

dependencies {
    micronautTestVersion?.let { testRuntimeOnly(platform("io.micronaut:micronaut-core-bom:$it")) }
}

tasks.withType<Test>().configureEach {
    systemProperty(
        "streamrune.test.micronaut-version",
        micronautTestVersion ?: libs.versions.micronaut.asProvider().get(),
    )
}

// The native-image metadata for Flyway is checked against the Flyway the Micronaut platform manages as
// well as against the one on the test classpath: an application that enforces that BOM, or is built
// with Maven, runs it. The BOM alone decides the version, so an update of the BOM brings its Flyway.
/** Passes the jars of one BOM's Flyway to the tests as a system property named after the BOM. */
class ManagedFlyway(@get:Input val bom: String, @get:Classpath val jars: FileCollection) :
    CommandLineArgumentProvider {
    override fun asArguments() = listOf("-Dstreamrune.test.managed-flyway.$bom=${jars.asPath}")
}

val flywayOfMicronautPlatform: Configuration =
    configurations.create("flywayOfMicronautPlatform") {
        isCanBeConsumed = false
        attributes {
            attribute(Usage.USAGE_ATTRIBUTE, objects.named(Usage.JAVA_RUNTIME))
        }
    }

dependencies {
    flywayOfMicronautPlatform(enforcedPlatform(libs.micronaut.platform))
    flywayOfMicronautPlatform("org.flywaydb:flyway-core")
    flywayOfMicronautPlatform("org.flywaydb:flyway-database-postgresql")
}

tasks.withType<Test>().configureEach {
    jvmArgumentProviders +=
        ManagedFlyway(
            "micronaut-platform-${libs.versions.micronaut.platform.get()}", flywayOfMicronautPlatform)
}

// streamrune-sqlite's driver loads its native library and its instance guard calls flock(2)
// through the Foreign Function and Memory API; enabling native access keeps the JVM's
// restricted-method warnings out of the test output.
tasks.withType<Test>().configureEach {
    jvmArgs("--enable-native-access=ALL-UNNAMED")
}

// A test JVM without OpenTelemetry: opentelemetry-api is compileOnly, so an application that does
// not use OpenTelemetry has none of its jars. The integration binds StreamRuneTracing.NOOP there and
// must start and run a command; only a classpath without the jars shows that no bean definition of
// the module needs them.
val openTelemetryAbsentTestClass = "org.streamrune.micronaut.OpenTelemetryAbsentTest"

val testSourceSet = project.the<SourceSetContainer>()["test"]

val openTelemetryAbsentTest =
    tasks.register<Test>("openTelemetryAbsentTest") {
        group = "verification"
        description = "Starts the integration and runs a command without any OpenTelemetry jar."
        testClassesDirs = testSourceSet.output.classesDirs
        classpath = testSourceSet.runtimeClasspath.filter { !it.name.startsWith("opentelemetry-") }
        filter { includeTestsMatching(openTelemetryAbsentTestClass) }
    }

// A test JVM without streamrune-sqlite-crypto: streamrune.backend=sqlite with a crypto engine
// enabled must fail naming the module. BackendSelection loads the class with its own class loader,
// so the module leaves the classpath.
val sqliteCryptoAbsentTestClass = "org.streamrune.micronaut.MicronautSqliteCryptoAbsentTest"

val sqliteCryptoAbsentTest =
    tasks.register<Test>("sqliteCryptoAbsentTest") {
        group = "verification"
        description = "Boots streamrune.backend=sqlite with a crypto engine and no streamrune-sqlite-crypto."
        testClassesDirs = testSourceSet.output.classesDirs
        classpath =
            testSourceSet.runtimeClasspath.filter { !it.path.contains("streamrune-sqlite-crypto") }
        filter { includeTestsMatching(sqliteCryptoAbsentTestClass) }
    }

tasks.named<Test>("test") {
    filter {
        excludeTestsMatching(openTelemetryAbsentTestClass)
        excludeTestsMatching(sqliteCryptoAbsentTestClass)
    }
}

// Commands compiled as the frameworks guide's Micronaut build compiles them, with
// micronaut-validation-processor: their introspections carry the marker Micronaut's validator
// descends into type arguments by, so the command validation startup check lets them start and the
// validator rejects what breaks a type-argument constraint. This module's own tests are compiled
// without the processor, the build the check refuses.
val validationProcessorTestSourceSet = project.the<SourceSetContainer>().create("validationProcessorTest") {
    compileClasspath += testSourceSet.output + testSourceSet.compileClasspath
    runtimeClasspath += testSourceSet.output + testSourceSet.runtimeClasspath
}

dependencies {
    "validationProcessorTestAnnotationProcessor"(libs.micronaut.inject.java)
    "validationProcessorTestAnnotationProcessor"(libs.micronaut.validation.processor)
}

val validationProcessorTest =
    tasks.register<Test>("validationProcessorTest") {
        group = "verification"
        description = "Checks commands compiled with micronaut-validation-processor."
        testClassesDirs = validationProcessorTestSourceSet.output.classesDirs
        classpath = validationProcessorTestSourceSet.runtimeClasspath
    }

tasks.named("check") {
    dependsOn(openTelemetryAbsentTest, sqliteCryptoAbsentTest, validationProcessorTest)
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
