package org.streamrune.micronaut;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.*;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.micronaut.core.beans.exceptions.IntrospectionException;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validator;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

/** Tests for {@link IntrospectionSafeValidator}. */
class IntrospectionSafeValidatorTest {

  record PlainCommand(String name) {}

  record ConstrainedCommand(@jakarta.validation.constraints.NotBlank String name) {}

  @io.micronaut.core.annotation.Introspected
  record IntrospectedConstrainedCommand(@jakarta.validation.constraints.NotBlank String name) {}

  /** Captures the WARN lines of the validator's logger while {@code action} runs. */
  private static List<String> warnings(Runnable action) {
    Logger logger = (Logger) LoggerFactory.getLogger(IntrospectionSafeValidator.class);
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    logger.addAppender(appender);
    try {
      action.run();
    } finally {
      logger.detachAppender(appender);
    }
    return appender.list.stream()
        .filter(event -> event.getLevel() == Level.WARN)
        .map(ILoggingEvent::getFormattedMessage)
        .toList();
  }

  @Test
  void aSkippedTypeWithoutConstraintsLogsNothing() {
    var validator =
        new IntrospectionSafeValidator(mock(io.micronaut.validation.validator.Validator.class));

    assertEquals(List.of(), warnings(() -> validator.validate(new PlainCommand("x"))));
  }

  @Test
  void aSkippedTypeWithConstraintsLogsOneWarning() {
    var validator =
        new IntrospectionSafeValidator(mock(io.micronaut.validation.validator.Validator.class));

    List<String> logged =
        warnings(
            () -> {
              validator.validate(new ConstrainedCommand("x"));
              validator.validate(new ConstrainedCommand("y"));
            });

    assertEquals(1, logged.size(), logged.toString());
    assertTrue(logged.getFirst().contains(ConstrainedCommand.class.getName()), logged.toString());
  }

  @Test
  void aSkippedTypeWhoseMembersCannotBeReadLogsAWarningAndValidatesNothing() throws Exception {
    var validator =
        new IntrospectionSafeValidator(mock(io.micronaut.validation.validator.Validator.class));
    Class<?> unreadable = classWithAFieldOfAMissingType();

    List<String> logged =
        warnings(() -> assertTrue(validator.validateValue(unreadable, "missing", null).isEmpty()));

    assertEquals(1, logged.size(), logged.toString());
    assertTrue(logged.getFirst().contains("cannot read the constraints"), logged.toString());
  }

  /** A class with a field whose type is not on the class path: reading its fields fails. */
  private static Class<?> classWithAFieldOfAMissingType() throws IllegalAccessException {
    String name = IntrospectionSafeValidatorTest.class.getPackageName() + ".FieldOfAMissingType";
    byte[] bytes =
        java.lang.classfile.ClassFile.of()
            .build(
                java.lang.constant.ClassDesc.of(name),
                cb ->
                    cb.withFlags(java.lang.classfile.ClassFile.ACC_PUBLIC)
                        .withSuperclass(java.lang.constant.ConstantDescs.CD_Object)
                        .withField(
                            "missing",
                            java.lang.constant.ClassDesc.of("org.streamrune.absent.Missing"),
                            java.lang.classfile.ClassFile.ACC_PRIVATE));
    return java.lang.invoke.MethodHandles.lookup().defineClass(bytes);
  }

  @Test
  void theUncheckedTypesAreTheConstrainedOnesWithoutAnIntrospection() {
    var validator =
        new IntrospectionSafeValidator(mock(io.micronaut.validation.validator.Validator.class));

    assertEquals(
        List.of(ConstrainedCommand.class),
        validator.uncheckedConstrainedTypes(
            List.of(
                PlainCommand.class,
                ConstrainedCommand.class,
                IntrospectedConstrainedCommand.class,
                ConstrainedContract.class)));
  }

  /** An interface is never the class of a dispatched command, so it is not checked itself. */
  interface ConstrainedContract {
    @jakarta.validation.constraints.NotBlank
    String getName();
  }

  @Test
  void aValidatorThatReadsClassesByReflectionLeavesNothingUnchecked() {
    var validator = new IntrospectionSafeValidator(mock(Validator.class));

    assertEquals(List.of(), validator.uncheckedConstrainedTypes(List.of(ConstrainedCommand.class)));
    assertEquals(
        List.of(), validator.typesNeedingTheValidationProcessor(List.of(IntrospectedSkus.class)));
    assertEquals(List.of(), validator.typesWithUnexposedConstraints(List.of(FieldOnly.class)));
  }

  @io.micronaut.core.annotation.Introspected
  record IntrospectedSkus(List<@jakarta.validation.constraints.NotBlank String> skus) {}

  @io.micronaut.core.annotation.Introspected
  record IntrospectedNestedSkus(
      java.util.Map<String, List<@jakarta.validation.constraints.NotBlank String>> skus) {}

  record Line(@jakarta.validation.constraints.NotBlank String sku) {}

  @io.micronaut.core.annotation.Introspected
  record IntrospectedCascade(List<@jakarta.validation.Valid Line> lines) {}

  @io.micronaut.core.annotation.Introspected
  record IntrospectedPlainList(
      List<String> skus, @jakarta.validation.constraints.NotNull String id) {}

  @io.micronaut.core.annotation.Introspected
  static final class FieldOnly {
    @jakarta.validation.constraints.NotBlank private String name = "x";

    String name() {
      return name;
    }
  }

  @io.micronaut.core.annotation.Introspected
  static final class FieldWithGetter {
    @jakarta.validation.constraints.NotBlank private String name = "x";

    public String getName() {
      return name;
    }
  }

  @Test
  void anIntrospectionWithoutTheProcessorsMarkerNeedsTheProcessorForTypeArguments() {
    var validator =
        new IntrospectionSafeValidator(mock(io.micronaut.validation.validator.Validator.class));

    assertEquals(
        List.of(IntrospectedSkus.class, IntrospectedNestedSkus.class, IntrospectedCascade.class),
        validator.typesNeedingTheValidationProcessor(
            List.of(
                IntrospectedSkus.class,
                IntrospectedNestedSkus.class,
                IntrospectedCascade.class,
                IntrospectedPlainList.class,
                IntrospectedConstrainedCommand.class,
                ConstrainedCommand.class,
                PlainCommand.class)));
  }

  @Test
  void aConstrainedFieldWithoutAReadablePropertyIsUnexposed() {
    var validator =
        new IntrospectionSafeValidator(mock(io.micronaut.validation.validator.Validator.class));

    assertEquals(
        List.of(FieldOnly.class),
        validator.typesWithUnexposedConstraints(
            List.of(
                FieldOnly.class,
                FieldWithGetter.class,
                IntrospectedConstrainedCommand.class,
                ConstrainedCommand.class)));
  }

  @Test
  @SuppressWarnings("unchecked")
  void returnsDelegateViolations() {
    Validator delegate = mock(Validator.class);
    ConstraintViolation<PlainCommand> violation = mock(ConstraintViolation.class);
    when(delegate.validate(any(PlainCommand.class))).thenReturn(Set.of(violation));

    var validator = new IntrospectionSafeValidator(delegate);
    var violations = validator.validate(new PlainCommand("x"));

    assertEquals(Set.of(violation), violations);
  }

  @Test
  void treatsMissingIntrospectionAsNoConstraints() {
    Validator delegate = mock(Validator.class);
    when(delegate.validate(any(PlainCommand.class)))
        .thenThrow(new IntrospectionException("No bean introspection available"));

    var validator = new IntrospectionSafeValidator(delegate);

    assertTrue(validator.validate(new PlainCommand("x")).isEmpty());
    // second call hits the once-per-type warn path
    assertTrue(validator.validate(new PlainCommand("y")).isEmpty());
  }

  @Test
  void skipsNonIntrospectedTypesForMicronautValidator() {
    io.micronaut.validation.validator.Validator micronautValidator =
        mock(io.micronaut.validation.validator.Validator.class);

    var validator = new IntrospectionSafeValidator(micronautValidator);

    // PlainCommand has no @Introspected — must be skipped before reaching the delegate,
    // which would otherwise throw jakarta.validation.ValidationException.
    assertTrue(validator.validate(new PlainCommand("x")).isEmpty());
    assertTrue(validator.validateProperty(new PlainCommand("x"), "name").isEmpty());
    assertTrue(validator.validateValue(PlainCommand.class, "name", "x").isEmpty());
    verifyNoInteractions(micronautValidator);
  }

  @Test
  void validatePropertyAndValueAreGuarded() {
    Validator delegate = mock(Validator.class);
    when(delegate.validateProperty(any(), anyString(), any(Class[].class)))
        .thenThrow(new IntrospectionException("missing"));
    when(delegate.validateValue(any(), anyString(), any(), any(Class[].class)))
        .thenThrow(new IntrospectionException("missing"));

    var validator = new IntrospectionSafeValidator(delegate);

    assertTrue(validator.validateProperty(new PlainCommand("x"), "name").isEmpty());
    assertTrue(validator.validateValue(PlainCommand.class, "name", "x").isEmpty());
  }

  @Test
  void delegatesNonValidationMethods() {
    Validator delegate = mock(Validator.class);
    var validator = new IntrospectionSafeValidator(delegate);

    validator.getConstraintsForClass(PlainCommand.class);
    verify(delegate).getConstraintsForClass(PlainCommand.class);

    validator.forExecutables();
    verify(delegate).forExecutables();

    validator.unwrap(Validator.class);
    verify(delegate).unwrap(Validator.class);
  }
}
