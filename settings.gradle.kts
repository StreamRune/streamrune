pluginManagement {
    // -PquarkusTestVersion=<version> runs the Quarkus test applications on another Quarkus version
    // than the one streamrune-quarkus is compiled against (see its build script). The Quarkus Gradle
    // plugin builds and starts them, and it goes with the Quarkus it builds.
    val quarkusTestVersion = providers.gradleProperty("quarkusTestVersion").orNull
    resolutionStrategy {
        eachPlugin {
            if (requested.id.id == "io.quarkus" && quarkusTestVersion != null) {
                useVersion(quarkusTestVersion)
            }
        }
    }
}

plugins {
    // Auto-provisions the Java 25 toolchain on machines/CI without a local JDK 25.
    id("org.gradle.toolchains.foojay-resolver-convention") version "1.0.0"
}

rootProject.name = "streamrune"

include(
    "streamrune-core",
    "streamrune-postgres",
    "streamrune-sqlite",
    "streamrune-runtime",
    "streamrune-crypto",
    "streamrune-crypto:streamrune-crypto-api",
    "streamrune-crypto:streamrune-filesystem-crypto",
    "streamrune-crypto:streamrune-postgres-crypto",
    "streamrune-crypto:streamrune-sqlite-crypto",
    "streamrune-crypto:streamrune-vault-crypto",
    "streamrune-crypto:streamrune-aws-kms-crypto",
    "streamrune-test",
    "streamrune-integration",
    "streamrune-integration:streamrune-integration-api",
    "streamrune-integration:streamrune-spring",
    "streamrune-integration:streamrune-quarkus",
    "streamrune-integration:streamrune-quarkus-it",
    "streamrune-integration:streamrune-quarkus-headless-it",
    "streamrune-integration:streamrune-quarkus-classic-it",
    "streamrune-integration:streamrune-micronaut",
    "streamrune-integration:streamrune-spring-boot-starter",
    "streamrune-integration:streamrune-e2e",
    "streamrune-integration:streamrune-integration-tck",
    "streamrune-outbox:streamrune-kafka-outbox",
    "streamrune-outbox:streamrune-rabbitmq-outbox"
)
