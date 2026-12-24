package org.streamrune.quarkus;

import static com.tngtech.archunit.base.DescribedPredicate.not;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.belongToAnyOf;
import static com.tngtech.archunit.core.domain.JavaClass.Predicates.resideInAnyPackage;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

import com.tngtech.archunit.base.DescribedPredicate;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;

/**
 * ArchUnit rules for streamrune-quarkus module.
 *
 * <p>These rules enforce Quarkus integration patterns.
 */
@AnalyzeClasses(
    packages = "org.streamrune.quarkus",
    importOptions = ImportOption.DoNotIncludeTests.class)
class ArchitectureTest {

  // ========== Dependency Rules ==========

  // org.jboss.resteasy.reactive itself (not its sub-packages) is the API package of Quarkus REST:
  // the endpoint annotations an application writes, such as @RestStreamElementType. The rest of
  // org.jboss stays out, except for the one class of the next rule.
  @ArchTest
  static final ArchRule no_other_framework_dependencies =
      noClasses()
          .that()
          .resideInAPackage("org.streamrune.quarkus..")
          .and(not(partOfTheExceptionMapper()))
          .should()
          .dependOnClassesThat(
              resideInAnyPackage("org.springframework..", "io.micronaut..", "org.jboss..")
                  .and(not(resideInAnyPackage("org.jboss.resteasy.reactive"))));

  // AuthorizationExceptionMapper is a mapper of Quarkus REST: it carries the annotation of the
  // server API and hands over to the kinds of mapper of the server SPI. No implementation package.
  @ArchTest
  static final ArchRule the_exception_mapper_uses_the_api_and_spi_of_quarkus_rest_only =
      noClasses()
          .that(partOfTheExceptionMapper())
          .should()
          .dependOnClassesThat(
              resideInAnyPackage("org.springframework..", "io.micronaut..", "org.jboss..")
                  .and(
                      not(
                          resideInAnyPackage(
                              "org.jboss.resteasy.reactive.server",
                              "org.jboss.resteasy.reactive.server.spi"))));

  private static DescribedPredicate<JavaClass> partOfTheExceptionMapper() {
    return belongToAnyOf(AuthorizationExceptionMapper.class);
  }

  // ========== No Business Logic ==========

  @ArchTest
  static final ArchRule no_domain_logic =
      noClasses()
          .that()
          .resideInAPackage("org.streamrune.quarkus..")
          .should()
          .haveNameMatching(".*(Decider|Command|Event|Projection)$");
}
