import java.time.Duration

plugins {
    // No version: the root build script puts the plugin on the class path.
    id("io.quarkus")
}

description =
    "StreamRune Quarkus bootstrap tests: a real Quarkus application, built and started by the " +
        "Quarkus Gradle plugin on streamrune-quarkus, Quarkus REST, Agroal and MicroProfile Health, " +
        "against PostgreSQL."

// The Quarkus the application runs on, its BOM and its Gradle plugin alike: the version
// streamrune-quarkus is compiled against or the one -PquarkusTestVersion names (settings.gradle.kts
// gives the plugin that version). QuarkusVersionTest checks the one the test JVM runs on.
val quarkusVersion =
    providers.gradleProperty("quarkusTestVersion").getOrElse(libs.versions.quarkus.asProvider().get())

// Test-only module: no main sources. The application under test is the test source set itself —
// the Quarkus plugin augments it and @QuarkusTest starts it the way `quarkusBuild` and
// `quarkus-run.jar` would, static initialization included. streamrune-quarkus's own tests boot Arc
// and Quarkus REST piece by piece and cannot see what only a full Quarkus start does: SmallRye's
// refusal of an unmapped key under the mapping's prefix, the configuration a bean created during
// static initialization is given, and the container's shutdown after a start a startup observer
// refuses (@QuarkusMainTest starts the application as its main method would).
dependencies {
    testImplementation(enforcedPlatform("io.quarkus:quarkus-bom:$quarkusVersion"))
    testImplementation(project(":streamrune-integration:streamrune-quarkus"))
    testImplementation(libs.quarkus.rest)
    // The JSON mapper that writes what a resource returns (ExportResource).
    testImplementation(libs.quarkus.rest.jackson)
    // The data export ExportResource answers with, and the JSON a client must read.
    testImplementation(project(":streamrune-integration:streamrune-integration-tck"))
    // The readiness check is a bean only with the MicroProfile Health extension.
    testImplementation(libs.quarkus.smallrye.health)
    // The Validator bean the command validation startup check holds the registered commands'
    // constraints against (QuarkusCommandIndexTest).
    testImplementation(libs.quarkus.hibernate.validator)
    // Its HTTP server metrics take part in the end of a request (SseHttp2DisconnectTest); the other
    // applications switch the extension off.
    testImplementation(libs.quarkus.micrometer.prometheus)
    testImplementation(libs.quarkus.agroal)
    testImplementation(libs.quarkus.jdbc.postgresql)
    testImplementation(libs.quarkus.junit)
    testImplementation(libs.bundles.testcontainers.pg)
    testImplementation(libs.assertj.core)
}

// The application is the test source set, which @QuarkusTest builds and starts itself: the
// plugin's packaging of the (empty) main source set would only add an empty application to every
// `assemble`.
tasks
    .matching { it.name in setOf("quarkusBuild", "quarkusAppPartsBuild", "quarkusDependenciesBuild") }
    .configureEach { enabled = false }

// No main sources, so nothing to cover (see streamrune-e2e).
tasks.withType<JacocoCoverageVerification>().configureEach {
    enabled = false
}

tasks.withType<Test>().configureEach {
    // A start that hangs fails the task instead of the CI job: JUnit's own timeouts do not cover
    // the Quarkus start, which runs in the extension's beforeAll callback. The tests take 5 to 8
    // minutes on a CI runner, and over 10 when other PostgreSQL suites run beside them.
    timeout.set(Duration.ofMinutes(20))
    // A key set as a system property of the JVM the application starts in, beside the file keys
    // of src/test/resources/application.properties.
    systemProperty("streamrune.projections.legacy-feed.enabled", "false")
    systemProperty("expected-quarkus-version", quarkusVersion)
    // The application under test starts in the test JVM; JBoss LogManager is the Quarkus logging.
    systemProperty("java.util.logging.manager", "org.jboss.logmanager.LogManager")
    // The applications write their runtime log here; a test reads what a start logged.
    val startLog = layout.buildDirectory.file("quarkus-it-start.log")
    systemProperty("quarkus-it.start-log", startLog.get().asFile.absolutePath)
    doFirst { startLog.get().asFile.delete() }
}
