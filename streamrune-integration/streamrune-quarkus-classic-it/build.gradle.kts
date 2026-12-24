import java.time.Duration

plugins {
    // No version: the root build script puts the plugin on the class path.
    id("io.quarkus")
}

description =
    "StreamRune Quarkus bootstrap tests on RESTEasy Classic: a real Quarkus application, built " +
        "and started by the Quarkus Gradle plugin on streamrune-quarkus and streamrune-sqlite, " +
        "with RESTEasy Classic in the place of Quarkus REST."

// The Quarkus the application runs on, its BOM and its Gradle plugin alike: the version
// streamrune-quarkus is compiled against or the one -PquarkusTestVersion names (settings.gradle.kts
// gives the plugin that version). QuarkusVersionTest checks the one the test JVM runs on.
val quarkusVersion =
    providers.gradleProperty("quarkusTestVersion").getOrElse(libs.versions.quarkus.asProvider().get())

// Test-only module, like streamrune-quarkus-it: the application under test is the test source set,
// which the Quarkus plugin augments and @QuarkusTest starts. RESTEasy Classic and Quarkus REST
// cannot share one class path, hence a module of its own. No Docker: one SQLite file.
dependencies {
    testImplementation(enforcedPlatform("io.quarkus:quarkus-bom:$quarkusVersion"))
    testImplementation(project(":streamrune-integration:streamrune-quarkus"))
    testImplementation(project(":streamrune-integration:streamrune-integration-tck"))
    testImplementation(project(":streamrune-sqlite"))
    testImplementation(libs.hikaricp)
    testImplementation(libs.quarkus.arc)
    testImplementation(libs.quarkus.resteasy)
    testImplementation(libs.quarkus.junit)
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
    systemProperty("expected-quarkus-version", quarkusVersion)
    // The application under test starts in the test JVM; JBoss LogManager is the Quarkus logging.
    systemProperty("java.util.logging.manager", "org.jboss.logmanager.LogManager")
    // The SQLite driver loads its native library and the instance guard calls flock(2).
    jvmArgs("--enable-native-access=ALL-UNNAMED")
}
