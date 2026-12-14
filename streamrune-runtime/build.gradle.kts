plugins {
    alias(libs.plugins.jmh)
}

description = "StreamRune runtime: virtual-thread command bus, projection runners, aggregate locker."

dependencies {
    api(project(":streamrune-core"))
    compileOnly(libs.opentelemetry.api)
    // PUBLIC methods take crypto-api types directly — e.g.
    // DeadLetterRetryRunner.createObjectMapper(CryptoEngine) — so this must be api(...), not
    // implementation(...): an `implementation` dependency publishes at Maven `runtime` scope, and
    // a consumer calling either method needs CryptoEngine resolvable on ITS OWN compile classpath
    // to even write the call. Enforced by the verifyModularApiScopes check in the root build.
    api(project(":streamrune-crypto:streamrune-crypto-api"))
    // api: public signatures name Jackson's ObjectMapper (for example the dead-letter command
    // serialization), so a consumer needs databind on its own compile classpath.
    api(libs.jackson.databind)
    implementation(libs.jackson.datatype.jsr310)
    implementation(libs.slf4j.api)
    // api: CachingQueryBusBuilder.ticker takes a Caffeine Ticker.
    api(libs.caffeine)
    implementation(libs.cron.utils)
    testImplementation(project(":streamrune-test"))
    testImplementation(libs.opentelemetry.api)
    testImplementation(libs.opentelemetry.sdk.testing)
    testImplementation(libs.mockito.core)
    testImplementation(libs.mockito.junit.jupiter)
    testImplementation(libs.assertj.core)
    testImplementation(libs.awaitility)
    // @jakarta.annotation.Priority — used by CommandInterceptorOrderingTest to assert user
    // interceptors declare a cross-framework order that sorted() honors
    testImplementation(libs.jakarta.annotation.api)
    // Mirroring the streamrune-postgres precedent: the
    // OutboxPoller aggregated transport WARN's diagnosability — naming a representative entry and
    // not over-claiming "broker-wide" — is only observable as the log line itself, so pinning it
    // needs a real slf4j binding whose events a test can capture (logback ListAppender). Test scope
    // only — no main artifact gains a logging backend. Quiet defaults in src/test/resources/
    // logback-test.xml.
    testImplementation(libs.logback.classic)
    // Real JDBC for the tests of the store helpers shared by the Postgres and SQLite backends
    // (org.streamrune.runtime.jdbc) without Docker: a temp-file SQLite database. Test scope only —
    // runtime's main artifact gains no driver; its main code depends on java.sql alone.
    testImplementation(libs.sqlite.jdbc)

    // JSR-380 Bean Validation API. api: BeanValidationInterceptor and ValidatingProjectionDecorator
    // take a jakarta.validation.Validator.
    api(libs.jakarta.validation.api)
    // Hibernate Validator reference implementation (for tests)
    testImplementation(libs.hibernate.validator)
    testImplementation(libs.jakarta.el) // EL implementation for @Size
}

// The SQLite driver of the store-helper tests loads its native library through JNI; enabling
// native access keeps the JVM's restricted-method warnings out of the test output (copied from
// streamrune-sqlite).
tasks.withType<Test>().configureEach {
    jvmArgs("--enable-native-access=ALL-UNNAMED")
}

// The JMH setup — JSON results, the -PbenchCi settings of the nightly benchmark workflow, the
// JUnit dependencies and the `jmhSmokeTest` task of src/jmh, `jmhJar` declared incompatible with
// the configuration cache — is shared by every module that applies the plugin (root build).

// Runs GraalJitGuardLiveTest, and only that class, on a test JVM with the flags
// -PgraalJitGuardTestFlags names, so that the guard meets the JVM as an application meets it:
// `none` (the default, which the guard refuses on the Graal JIT) or `c2`
// (-XX:+UnlockExperimentalVMOptions -XX:-UseJVMCICompiler, which it accepts). Every
// other test JVM of a GraalVM build runs with the JVMCI compiler off (the root build). Not part of
// `check`: the GraalVM workflow (graalvm-jit.yml) runs it on GraalVM with each, and
// -PexpectGraalJitGuard says what the guard must answer.
val graalJitGuardTestFlags =
    when (val flags = (findProperty("graalJitGuardTestFlags") as String?) ?: "none") {
        "none" -> emptyList()
        "c2" -> listOf("-XX:+UnlockExperimentalVMOptions", "-XX:-UseJVMCICompiler")
        else -> throw GradleException("-PgraalJitGuardTestFlags must be none or c2, not '$flags'")
    }
tasks.register<Test>("graalJitGuardTest") {
    description =
        "Runs GraalJitGuardLiveTest on a test JVM with the flags -PgraalJitGuardTestFlags names."
    group = "verification"
    testClassesDirs = sourceSets["test"].output.classesDirs
    classpath = sourceSets["test"].runtimeClasspath
    useJUnitPlatform()
    filter { includeTestsMatching("org.streamrune.runtime.GraalJitGuardLiveTest") }
    jvmArgs(graalJitGuardTestFlags)
}

// RelayComponentNamesDocLintTest reads the production guide and the three integrations' health
// sources as text (docLintTest, see the root build): declared, so an edit to any of them re-runs it.
tasks.named<Test>("docLintTest") {
    inputs
        .files(
            rootDir.resolve("docs/guide/production.md"),
            rootDir.resolve(
                "streamrune-integration/streamrune-spring/src/main/java/org/streamrune/spring/" +
                    "StreamRuneAutoConfiguration.java"),
            rootDir.resolve(
                "streamrune-integration/streamrune-quarkus/src/main/java/org/streamrune/quarkus/" +
                    "StreamRuneHealthCheck.java"),
            rootDir.resolve(
                "streamrune-integration/streamrune-micronaut/src/main/java/org/streamrune/micronaut/" +
                    "StreamRuneHealthIndicator.java"),
        )
        .withPropertyName("healthDocs")
        .withPathSensitivity(PathSensitivity.RELATIVE)
    // TypeNamesDocLintTest reads the type-names guide page and the saga guide's quarantine table
    // against the classifiers, and the integrations' start-up refusals of command names from their
    // source as text.
    inputs
        .files(
            rootDir.resolve("docs/guide/advanced/type-names.md"),
            rootDir.resolve("docs/guide/advanced/saga.md"),
            rootDir.resolve("docs/guide/configuration.md"),
            rootDir.resolve(
                "streamrune-integration/streamrune-integration-api/src/main/java/org/streamrune/" +
                    "integration/CommandNamesWiring.java"),
            rootDir.resolve(
                "streamrune-postgres/src/main/resources/db/streamrune-migration/" +
                    "V001__streamrune_baseline.sql"),
        )
        .withPropertyName("typeNamesDocs")
        .withPathSensitivity(PathSensitivity.RELATIVE)
}
