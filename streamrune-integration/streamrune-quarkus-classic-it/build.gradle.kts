import java.time.Duration

plugins {
    alias(libs.plugins.quarkus)
}

description =
    "StreamRune Quarkus bootstrap tests on RESTEasy Classic: a real Quarkus application, built " +
        "and started by the Quarkus Gradle plugin on streamrune-quarkus and streamrune-sqlite, " +
        "with RESTEasy Classic in the place of Quarkus REST."

// Test-only module, like streamrune-quarkus-it: the application under test is the test source set,
// which the Quarkus plugin augments and @QuarkusTest starts. RESTEasy Classic and Quarkus REST
// cannot share one class path, hence a module of its own. No Docker: one SQLite file.
dependencies {
    testImplementation(enforcedPlatform(libs.quarkus.bom))
    testImplementation(project(":streamrune-integration:streamrune-quarkus"))
    testImplementation(project(":streamrune-integration:streamrune-integration-tck"))
    testImplementation(project(":streamrune-sqlite"))
    testImplementation(libs.hikaricp)
    testImplementation(libs.quarkus.arc)
    testImplementation(libs.quarkus.resteasy)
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
}
