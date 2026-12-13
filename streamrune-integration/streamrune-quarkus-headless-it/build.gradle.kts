import java.time.Duration

plugins {
    alias(libs.plugins.quarkus)
}

description =
    "StreamRune Quarkus bootstrap tests without the optional extensions: a real Quarkus " +
        "application, built and started by the Quarkus Gradle plugin on streamrune-quarkus and " +
        "streamrune-sqlite only, with no Quarkus REST, no Agroal and no MicroProfile Health."

// Test-only module, like streamrune-quarkus-it: the application under test is the test source set,
// which the Quarkus plugin augments and @QuarkusTest starts. It holds the optional dependencies of
// streamrune-quarkus off the class path: a headless worker on its own SQLite file, the setup the
// SQLite guide gives for Quarkus. No Docker.
dependencies {
    testImplementation(enforcedPlatform(libs.quarkus.bom))
    testImplementation(project(":streamrune-integration:streamrune-quarkus"))
    testImplementation(project(":streamrune-sqlite"))
    testImplementation(libs.hikaricp)
    testImplementation(libs.quarkus.arc)
    testImplementation(libs.quarkus.junit5)
    testImplementation(libs.assertj.core)
}

// The application is the test source set (see streamrune-quarkus-it).
tasks
    .matching { it.name in setOf("quarkusBuild", "quarkusAppPartsBuild", "quarkusDependenciesBuild") }
    .configureEach { enabled = false }

// No main sources, so nothing to cover (see streamrune-e2e).
tasks.withType<JacocoCoverageVerification>().configureEach {
    enabled = false
}

tasks.withType<Test>().configureEach {
    // A start that hangs fails the task instead of the CI job (see streamrune-quarkus-it).
    timeout.set(Duration.ofMinutes(10))
    // The application under test starts in the test JVM; JBoss LogManager is the Quarkus logging.
    systemProperty("java.util.logging.manager", "org.jboss.logmanager.LogManager")
    // The SQLite driver loads its native library and the instance guard calls flock(2).
    jvmArgs("--enable-native-access=ALL-UNNAMED")
    // The application writes its runtime log here; the test reads what the start logged.
    val startLog = layout.buildDirectory.file("headless-start.log")
    systemProperty("headless.start-log", startLog.get().asFile.absolutePath)
    doFirst { startLog.get().asFile.delete() }
}
