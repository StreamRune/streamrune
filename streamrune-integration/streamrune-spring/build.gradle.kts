description = "StreamRune Spring Boot integration: auto-configuration, configuration properties, scoped-value filter."

dependencies {
    api(project(":streamrune-core"))
    api(project(":streamrune-runtime"))
    // api, not compileOnly: the auto-configuration instantiates PostgresEventStoreFactory /
    // PostgresCommandInbox / PostgresOffsetStore when a DataSource is present, and the
    // streamrune-spring README tells users to add streamrune-spring alone, so the Postgres event
    // store is in the published POM; compileOnly would leave it out and fail the start with
    // NoClassDefFoundError. Compile scope, because public bean methods name Postgres store types.
    api(project(":streamrune-postgres"))
    api(project(":streamrune-integration:streamrune-integration-api"))
    api(project(":streamrune-crypto:streamrune-filesystem-crypto"))
    api(project(":streamrune-crypto:streamrune-postgres-crypto"))
    api(project(":streamrune-crypto:streamrune-vault-crypto"))
    api(project(":streamrune-crypto:streamrune-aws-kms-crypto"))
    api(project(":streamrune-crypto:streamrune-crypto-api"))
    implementation(libs.aws.kms)
    // Jackson 2 JavaTimeModule for the dead-letter fallback ObjectMapper (Boot 4 ships Jackson 3)
    implementation(libs.jackson.datatype.jsr310)
    // api: the auto-configuration's public types implement and take Spring types.
    api(libs.spring.boot.autoconfigure)
    compileOnly(libs.spring.boot.starter.web)
    compileOnly(libs.spring.boot.starter.actuator)
    compileOnly(libs.jakarta.servlet.api)
    compileOnly(libs.opentelemetry.api)
    compileOnly(libs.spring.security.core)

    // Testing
    testImplementation(project(":streamrune-test"))
    // The configuration oracle the doc-lint test holds the guides and the metadata against.
    testImplementation(project(":streamrune-integration:streamrune-integration-tck"))
    // ProjectionAutoConfigTest boots a runner over real in-memory stores and awaits its delivery.
    testImplementation(libs.awaitility)
    testImplementation(libs.spring.security.core)
    // ScopedValueFilterSpringBootTest runs the request filter behind a Spring Security filter chain
    // whose rules deny /error: the answer to a refused request must not depend on an error dispatch.
    testImplementation(libs.spring.security.web)
    testImplementation(libs.spring.security.config)
    // streamrune-postgres is an api dependency, so it is on the test classpath already.
    testImplementation(libs.spring.boot.starter.test)
    testImplementation(libs.spring.boot.starter.actuator)
    testImplementation(libs.spring.boot.starter.web)
    testImplementation(libs.jakarta.servlet.api)
    testImplementation(libs.opentelemetry.sdk.testing)
    // OpenTelemetryAutoConfigurationTest runs Spring Boot's own OpenTelemetry SDK auto-configuration.
    testImplementation(libs.spring.boot.opentelemetry)
    testImplementation(libs.jakarta.validation.api)
    testImplementation(libs.postgresql)
    testImplementation(libs.bundles.testcontainers.pg)
    // SpringSqliteSelectionTest boots the auto-configuration on streamrune.backend=sqlite. Test scope
    // only: the integration loads the SQLite backend by name and names no SQLite type, so the
    // published POM gains no SQLite dependency; an application adds the modules itself.
    testImplementation(project(":streamrune-sqlite"))
    testImplementation(project(":streamrune-crypto:streamrune-sqlite-crypto"))
    // SpringSqliteApplicationTransactionTest runs a @Transactional method (DataSourceTransactionManager,
    // JdbcTemplate) on the SQLite DataSource the stores use. Test scope only.
    testImplementation(libs.spring.boot.starter.jdbc)
    testRuntimeOnly(libs.hibernate.validator)
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

// A second test JVM whose classpath carries the Bean Validation API but NO provider —
// the state of every application without hibernate-validator, since streamrune-runtime brings the
// API. StreamRune starts there unless a registered command declares constraints that nothing would
// check, and refuses the start when one does. This cannot be expressed as a classloader trick
// inside the main test JVM: jakarta.validation's bootstrap falls back to resolving providers
// through its OWN classloader when the thread-context classloader yields none, so a
// FilteredClassLoader can never hide a provider that is on the JVM classpath. hibernate-validator
// therefore stays on the main `test` classpath (keeping the provider-present wiring covered) and
// the no-provider tests run here instead.
val noValidationProviderTestClass = "org.streamrune.spring.BeanValidationNoProviderTest"

// The command validation tests of the wiring contract run here too, where they assert the refusal
// of a command whose constraints no provider would check; the main test JVM, with
// hibernate-validator, asserts the same tests' checked side.
val noValidationProviderContractTests =
    "org.streamrune.spring.SpringIntegrationWiringContractTest.commandValidation*"

val testSourceSet = project.the<SourceSetContainer>()["test"]

val noValidationProviderTest =
    tasks.register<Test>("noValidationProviderTest") {
        group = "verification"
        description =
            "Runs the Bean Validation API-without-provider tests on a " +
                "classpath with hibernate-validator removed."
        testClassesDirs = testSourceSet.output.classesDirs
        classpath =
            testSourceSet.runtimeClasspath.filter { !it.name.startsWith("hibernate-validator") }
        filter {
            includeTestsMatching(noValidationProviderTestClass)
            includeTestsMatching(noValidationProviderContractTests)
        }
    }

// A test JVM whose classpath GENUINELY lacks the optional dependencies this
// module declares compileOnly — the servlet API, Spring Boot's health (actuator) module, Bean
// Validation, Spring MVC and Spring Web. That is a WebFlux app, a Jersey app, and a headless HA
// worker with no web dependency at all. FilteredClassLoader cannot express it: it owns no URLs and delegates every non-filtered
// name to the parent, so a framework class such as ScopedValueFilter is still DEFINED by the
// parent — whose classpath still has servlet-api — and its jakarta.servlet.Filter superinterface
// links fine. Only a real classpath makes Class#getDeclaredMethods fail on an optional-typed @Bean
// signature, which is what breaks the whole configuration class before any condition is consulted.
val optionalDependencyAbsentTestClass = "org.streamrune.spring.OptionalDependencyAbsentTest"

val optionalDependencyAbsentTest =
    tasks.register<Test>("optionalDependencyAbsentTest") {
        group = "verification"
        description =
            "Boots the auto-configuration on a classpath with the servlet API, Spring Boot " +
                "health, Bean Validation, Spring MVC and Spring Web removed."
        testClassesDirs = testSourceSet.output.classesDirs
        // Jar name prefixes to strip. Declared as a local (not a script property) so the filter
        // lambda captures only a plain list and stays configuration-cache serializable.
        // OptionalDependencyAbsentTest asserts the resulting absence itself, so a dependency
        // upgrade that renames or re-homes one of these fails loudly instead of silently
        // re-admitting the type and leaving every assertion vacuous.
        val strippedJarPrefixes =
            listOf(
                "jakarta.servlet-api",
                "tomcat-embed-core",
                "spring-webmvc",
                "spring-web-",
                "spring-boot-health",
                "jakarta.validation-api",
                "hibernate-validator",
            )
        classpath =
            testSourceSet.runtimeClasspath.filter { jar ->
                strippedJarPrefixes.none { prefix -> jar.name.startsWith(prefix) }
            }
        filter { includeTestsMatching(optionalDependencyAbsentTestClass) }
    }

// A test JVM without OpenTelemetry: opentelemetry-api is compileOnly, so an application that does
// not use OpenTelemetry has none of its jars. The auto-configuration binds StreamRuneTracing.NOOP
// there and must start and run a command. FilteredClassLoader cannot hide the jars from the classes
// the parent defines (see above), so the jars leave the classpath.
val openTelemetryAbsentTestClass = "org.streamrune.spring.OpenTelemetryAbsentTest"

val openTelemetryAbsentTest =
    tasks.register<Test>("openTelemetryAbsentTest") {
        group = "verification"
        description = "Boots the auto-configuration and runs a command without any OpenTelemetry jar."
        testClassesDirs = testSourceSet.output.classesDirs
        classpath = testSourceSet.runtimeClasspath.filter { !it.name.startsWith("opentelemetry-") }
        filter { includeTestsMatching(openTelemetryAbsentTestClass) }
    }

// A test JVM without streamrune-sqlite-crypto: streamrune.backend=sqlite with a crypto engine
// enabled must fail naming the module. BackendSelection loads the class with its own class loader,
// which a FilteredClassLoader cannot hide it from, so the module leaves the classpath.
val sqliteCryptoAbsentTestClass = "org.streamrune.spring.SpringSqliteCryptoAbsentTest"

val sqliteCryptoAbsentTest =
    tasks.register<Test>("sqliteCryptoAbsentTest") {
        group = "verification"
        description = "Boots streamrune.backend=sqlite with a crypto engine and no streamrune-sqlite-crypto."
        testClassesDirs = testSourceSet.output.classesDirs
        classpath =
            testSourceSet.runtimeClasspath.filter { !it.path.contains("streamrune-sqlite-crypto") }
        filter { includeTestsMatching(sqliteCryptoAbsentTestClass) }
    }

// The application of docs/QUICKSTART.md, section 8, on the class path a consumer of this module
// gets: the module's jar with its api and implementation dependencies (the variant the published
// POM is generated from), spring-boot-starter-web, spring-boot-starter-jdbc and
// spring-boot-starter-actuator, and nothing of the
// module's compileOnly or test dependencies. The Spring Boot BOM is an enforced platform: it sets the
// version of every library it manages, also one the module declares above it (Flyway), as
// spring-boot-starter-parent and io.spring.dependency-management do. The test harness adds JUnit,
// AssertJ and Testcontainers' PostgreSQL; the test asserts that no optional dependency of the module
// arrived with them. It starts the application on PostgreSQL, places an order over HTTP, reads it
// back from the read model and reads the health response.
val quickstartApplication =
    the<SourceSetContainer>().create("quickstartApplication") {
        java.srcDir(rootDir.resolve("gradle/test-support"))
    }

dependencies {
    "quickstartApplicationImplementation"(project(path))
    "quickstartApplicationImplementation"(
        enforcedPlatform(
            "org.springframework.boot:spring-boot-dependencies:${libs.versions.spring.boot.get()}"))
    "quickstartApplicationImplementation"(libs.spring.boot.starter.web)
    "quickstartApplicationImplementation"(libs.spring.boot.starter.jdbc)
    "quickstartApplicationImplementation"(libs.spring.boot.starter.actuator)
    "quickstartApplicationImplementation"(platform(libs.junit.bom))
    "quickstartApplicationImplementation"("org.junit.jupiter:junit-jupiter")
    "quickstartApplicationImplementation"(libs.assertj.core)
    "quickstartApplicationImplementation"(libs.testcontainers.postgresql)
    "quickstartApplicationRuntimeOnly"("org.junit.platform:junit-platform-launcher")
}

val quickstartApplicationTest =
    tasks.register<Test>("quickstartApplicationTest") {
        group = "verification"
        description =
            "Starts the QUICKSTART section 8 application on the consumer class path of this " +
                "module and places an order."
        testClassesDirs = quickstartApplication.output.classesDirs
        classpath = quickstartApplication.runtimeClasspath
    }

// streamrune-sqlite's driver loads its native library and its instance guard calls flock(2)
// through the Foreign Function and Memory API; enabling native access keeps the JVM's
// restricted-method warnings out of the test output.
tasks.withType<Test>().configureEach {
    jvmArgs("--enable-native-access=ALL-UNNAMED")
}

tasks.named<Test>("test") {
    filter {
        excludeTestsMatching(noValidationProviderTestClass)
        excludeTestsMatching(optionalDependencyAbsentTestClass)
        excludeTestsMatching(openTelemetryAbsentTestClass)
        excludeTestsMatching(sqliteCryptoAbsentTestClass)
    }

    // StreamRuneFailureAnalyzerTest reads this module's own
    // src/main/java as TEXT — deliberately, because a knob named only in a FailureAnalyzer's
    // javadoc or comment must still be a real property. Source text is not one of the test task's
    // inputs, though: the task sees the COMPILED classpath, and a comment-only edit that shifts no
    // line numbers produces byte-identical class files. Measured, not assumed — rewriting one
    // comment line in StreamRuneFailureAnalyzer.java to name `streamrune.no-such-knob` left
    // `> Task :streamrune-integration:streamrune-spring:test UP-TO-DATE` and a green build, with
    // the guard test that exists to catch exactly that never executing.
    //
    // Narrower than the repo-wide log-sink ratchet (this scan never leaves its own module), but the
    // same defect: a test whose subject is not among its declared inputs runs only by luck.
    // Declaring the tree costs nothing here — any change under it already recompiles this module.
    inputs
        .files(fileTree("src/main/java") { include("**/*.java") })
        .withPropertyName("failureAnalyzerSourceScan")
        .withPathSensitivity(PathSensitivity.RELATIVE)
}

tasks.named("check") {
    dependsOn(
        noValidationProviderTest,
        optionalDependencyAbsentTest,
        openTelemetryAbsentTest,
        sqliteCryptoAbsentTest,
        quickstartApplicationTest,
    )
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
