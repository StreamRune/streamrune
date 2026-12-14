import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import javax.tools.JavaCompiler;
import javax.tools.ToolProvider;

/**
 * Tests {@link ApiSurfaceCheck} on small fixtures it compiles itself: the exposure rule, the
 * {@code @hidden} rule, the dependency rule, the decorator rule, the baseline difference and what
 * the baseline records. Run by the root build's {@code testApiSurfaceCheck} (part of {@code check})
 * with the source launcher, which compiles {@code ApiSurfaceCheck.java} beside it on demand. Exits
 * 1 on the first failed expectation; argument: a scratch directory.
 */
public final class ApiSurfaceCheckTest {

  private static final String MARKER =
      """
      package org.streamrune.core;

      import java.lang.annotation.*;

      @Retention(RetentionPolicy.CLASS)
      @Target({ElementType.TYPE, ElementType.METHOD, ElementType.FIELD, ElementType.CONSTRUCTOR})
      public @interface Internal {}
      """;

  private static int checks;

  public static void main(String[] args) throws IOException {
    Path scratch = Path.of(args[0]);
    deleteTree(scratch);
    Files.createDirectories(scratch);
    exposureRule(scratch.resolve("exposure"));
    hiddenRule(scratch.resolve("hidden"));
    unresolvedReference(scratch.resolve("unresolved"));
    dependencyRule(scratch.resolve("scope"));
    decoratorRule(scratch.resolve("decorator"));
    decoratorShapes(scratch.resolve("decorator-shapes"));
    decoratorOverloads(scratch.resolve("decorator-overloads"));
    differenceAndRecording(scratch.resolve("difference"));
    System.out.println("ApiSurfaceCheckTest: " + checks + " expectations hold");
  }

  // ── The cases ──────────────────────────────────────────────────────────────────────────────

  /** A listed signature naming a type application code may not name is reported, with why. */
  private static void exposureRule(Path dir) throws IOException {
    Path classes =
        compile(
            dir,
            Map.of(
                "module-info.java",
                "module fx { exports org.streamrune.fx.api; exports org.streamrune.core; }",
                "org/streamrune/core/Internal.java",
                MARKER,
                "org/streamrune/fx/api/Secret.java",
                """
                package org.streamrune.fx.api;
                /** @hidden */
                @org.streamrune.core.Internal
                public final class Secret {}
                """,
                "org/streamrune/fx/hidden/Unexported.java",
                "package org.streamrune.fx.hidden; public class Unexported {}",
                "org/streamrune/fx/api/Base.java",
                "package org.streamrune.fx.api; class Base {}",
                "org/streamrune/fx/api/Leaky.java",
                "package org.streamrune.fx.api; public class Leaky extends Base {}",
                "org/streamrune/fx/api/Outer.java",
                """
                package org.streamrune.fx.api;
                public final class Outer {
                  protected static class Prot {}
                  public Prot prot() { return null; }
                }
                """,
                "org/streamrune/fx/api/SecretException.java",
                """
                package org.streamrune.fx.api;
                /** @hidden */
                @org.streamrune.core.Internal
                public class SecretException extends Exception {}
                """,
                "org/streamrune/fx/api/Exposes.java",
                """
                package org.streamrune.fx.api;
                import java.util.List;
                import java.util.function.Supplier;
                public class Exposes {
                  public Secret field;
                  public void fails() throws SecretException {}
                  public <X extends Exception> void genericFails() throws X, SecretException {}
                  public Exposes(Secret secret) {}
                  public List<? super Secret> wildcard() { return null; }
                  public <T extends Supplier<Secret[]>> void bound(T value) {}
                  public org.streamrune.fx.hidden.Unexported unexported() { return null; }
                }
                """));
    Result result = run(dir, "dump", classes, List.of(), List.of());
    expect(result.status == 1, "an exposure fails the run", result);
    String names = "names org.streamrune.fx.api.Secret, which is marked @Internal";
    expect(
        result.err.contains("<init>(org.streamrune.fx.api.Secret)\n      " + names),
        "a constructor parameter",
        result);
    expect(result.err.contains("wildcard()\n      " + names), "a wildcard bound", result);
    expect(
        result.err.contains("public org.streamrune.fx.api.Secret field\n      " + names),
        "a field type",
        result);
    expect(
        result.err.contains(
            "fails() throws org.streamrune.fx.api.SecretException\n      names"
                + " org.streamrune.fx.api.SecretException, which is marked @Internal"),
        "a throws clause",
        result);
    expect(
        result.err.contains(
            "genericFails() throws X, org.streamrune.fx.api.SecretException\n      names"
                + " org.streamrune.fx.api.SecretException, which is marked @Internal"),
        "a throws clause in a generic signature",
        result);
    expect(result.err.contains("bound(T)\n      " + names), "a type-parameter bound", result);
    expect(
        result.err.contains(
            "names org.streamrune.fx.hidden.Unexported, whose package its module does not"
                + " export"),
        "a package the module does not export",
        result);
    expect(
        result.err.contains("names org.streamrune.fx.api.Base, which is not public"),
        "a package-private supertype",
        result);
    expect(
        result.err.contains("names org.streamrune.fx.api.Outer$Prot, which application code"),
        "a protected type nested in a final type",
        result);
    String api = Files.readString(dir.resolve("api.txt"));
    expect(
        !api.contains("class org.streamrune.fx.api.Secret"),
        "an @Internal type is left out",
        result);
    expect(
        !api.contains("class org.streamrune.fx.hidden.Unexported"),
        "an unexported type is left out",
        result);
  }

  /** Every @Internal without @hidden is found, in every spelling; another Internal is not. */
  private static void hiddenRule(Path dir) throws IOException {
    Path sources = dir.resolve("src");
    Path classes =
        compile(
            dir,
            Map.of(
                "org/streamrune/core/Internal.java",
                MARKER,
                "org/streamrune/fx/other/Internal.java",
                "package org.streamrune.fx.other; public @interface Internal {}",
                "org/streamrune/fx/WildcardImport.java",
                """
                package org.streamrune.fx;
                import org.streamrune.core.*;
                /** No tag. */
                @Internal
                public class WildcardImport {}
                """,
                "org/streamrune/fx/SameLine.java",
                """
                package org.streamrune.fx;
                import org.streamrune.core.Internal;
                public class SameLine {
                  /** No tag. */
                  @SuppressWarnings("unused") @Internal public void method() {}
                }
                """,
                "org/streamrune/fx/ModifierFirst.java",
                """
                package org.streamrune.fx;
                import org.streamrune.core.Internal;
                public class ModifierFirst {
                  /** No tag. */
                  public @Internal int field;
                }
                """,
                "org/streamrune/fx/Tagged.java",
                """
                package org.streamrune.fx;
                import org.streamrune.core.Internal;
                public class Tagged {
                  /**
                   * Tagged.
                   *
                   * @hidden
                   */
                  @Internal
                  public void method() {}
                }
                """,
                "org/streamrune/fx/LocalMarker.java",
                """
                package org.streamrune.fx;
                import org.streamrune.core.Internal;
                public class LocalMarker {
                  public void method() {
                    /** Tagged, but inside a method body. @hidden */
                    @Internal
                    class Helper {}
                  }
                }
                """,
                "org/streamrune/fx/OtherMarker.java",
                """
                package org.streamrune.fx;
                import org.streamrune.fx.other.Internal;
                /** Another framework's marker of the same simple name. */
                @Internal
                public class OtherMarker {}
                """));
    Result result = run(dir, "dump", classes, List.of(), List.of(sources));
    expect(result.status == 1, "a missing @hidden fails the run", result);
    expect(
        result.err.contains("org/streamrune/fx/WildcardImport.java:4 WildcardImport is marked"),
        "a class seen through a wildcard import",
        result);
    expect(
        result.err.contains("org/streamrune/fx/SameLine.java:5 method() is marked"),
        "a method with another annotation on the same line",
        result);
    expect(
        result.err.contains("org/streamrune/fx/ModifierFirst.java:5 field is marked"),
        "a field with the marker after a modifier",
        result);
    expect(!result.err.contains("Tagged.java"), "a tagged declaration passes", result);
    expect(!result.err.contains("OtherMarker"), "another framework's Internal is ignored", result);
    expect(
        result.err.contains(
            "org/streamrune/fx/LocalMarker.java: the class files mark 1 declaration(s)"
                + " [org.streamrune.fx.LocalMarker$1Helper] @Internal, the source reading found 0"),
        "a marker the source reading cannot see fails through the count",
        result);
    expect(
        result.err.indexOf("source reading found")
            == result.err.lastIndexOf("source reading found"),
        "the counts agree for every other file",
        result);
  }

  /** A StreamRune type a listed signature names but the class path lacks fails the run. */
  private static void unresolvedReference(Path dir) throws IOException {
    Path classes =
        compile(
            dir,
            Map.of(
                "org/streamrune/lib/Gone.java",
                "package org.streamrune.lib; public class Gone {}",
                "org/streamrune/uses/UsesGone.java",
                """
                package org.streamrune.uses;
                public class UsesGone { public org.streamrune.lib.Gone gone() { return null; } }
                """));
    Files.delete(classes.resolve("org/streamrune/lib/Gone.class"));
    Result result = run(dir, "dump", classes, List.of(), List.of());
    expect(result.status == 1, "an unresolved reference fails the run", result);
    expect(
        result.err.contains(
            "names org.streamrune.lib.Gone, which is not on the compile class path"),
        "the unresolved type is named",
        result);
  }

  /**
   * A listed signature naming a type of a jar an application does not compile against fails the
   * run; the jar on the published compile scope or optional passes, and so do JDK types.
   */
  private static void dependencyRule(Path dir) throws IOException {
    Path lib =
        compile(
            dir.resolve("lib"),
            Map.of(
                "com/acme/Client.java", "package com.acme; public class Client {}",
                "com/acme/Unused.java", "package com.acme; public class Unused {}",
                "com/acme/Listener.java", "package com.acme; public interface Listener {}",
                "com/acme/Failure.java",
                    "package com.acme; public class Failure extends Exception {}",
                "com/acme/Limit.java", "package com.acme; public class Limit {}",
                "com/acme/Config.java", "package com.acme; public class Config {}"));
    Path classes =
        compile(
            dir.resolve("module"),
            Map.of(
                "org/streamrune/scope/Publisher.java",
                """
                package org.streamrune.scope;
                public class Publisher {
                  public Publisher client(com.acme.Client client) { return this; }
                  public java.time.Duration timeout() { return null; }
                  public javax.sql.DataSource dataSource() { return null; }
                  void hidden(com.acme.Unused unused) {}
                }
                """,
                "org/streamrune/scope/Listening.java",
                "package org.streamrune.scope; public class Listening implements com.acme.Listener {}",
                "org/streamrune/scope/Holder.java",
                """
                package org.streamrune.scope;
                public class Holder {
                  public com.acme.Config config;
                  public void open() throws com.acme.Failure {}
                  public <T extends com.acme.Limit> void bounded(T value) {}
                }
                """),
            List.of(lib));
    List<String> base = List.of("--classpath", lib.toString(), "--scope-check", "on");

    Result runtimeScope = run(dir, "dump", classes, base);
    expect(runtimeScope.status == 1, "a type of a runtime-scope jar fails the run", runtimeScope);
    expect(
        runtimeScope.err.contains(
            "client(com.acme.Client)\n      names com.acme.Client, which comes from "
                + lib.getFileName()
                + ", not on an application's compile class path"),
        "the signature, the type and where it comes from are named",
        runtimeScope);
    expect(
        !runtimeScope.err.contains("Duration")
            && !runtimeScope.err.contains("DataSource")
            && !runtimeScope.err.contains("Unused"),
        "JDK types and signatures that are not listed pass",
        runtimeScope);
    expect(
        runtimeScope.err.contains(
            "org.streamrune.scope.Listening implements com.acme.Listener\n      names"
                + " com.acme.Listener, which comes from"),
        "a superinterface",
        runtimeScope);
    expect(
        runtimeScope.err.contains("config\n      names com.acme.Config, which comes from"),
        "a field type",
        runtimeScope);
    expect(
        runtimeScope.err.contains(
            "open() throws com.acme.Failure\n      names com.acme.Failure, which comes from"),
        "a thrown type",
        runtimeScope);
    expect(
        runtimeScope.err.contains("names com.acme.Limit, which comes from")
            && runtimeScope.err.contains("<T extends com.acme.Limit>"),
        "a type-parameter bound",
        runtimeScope);

    Result compileScope = run(dir, "dump", classes, concat(base, "--consumer-classpath", lib));
    expect(compileScope.status == 0, "a type of a compile-scope jar passes", compileScope);
    List<String> optionalJar = new ArrayList<>(base);
    optionalJar.addAll(List.of("--optional-classpath", "com.acme:lib=" + lib));
    Result unaccepted = run(dir, "dump", classes, optionalJar);
    expect(unaccepted.status == 1, "a type of an optional jar not accepted fails", unaccepted);
    expect(
        unaccepted.err.contains(
            "names com.acme.Client, which comes from the optional dependency com.acme:lib, which"
                + " the module does not accept (--optional-dependency)"),
        "the optional dependency is named",
        unaccepted);
    List<String> accepted = new ArrayList<>(optionalJar);
    accepted.addAll(List.of("--optional-dependency", "com.acme:lib"));
    Result optional = run(dir, "dump", classes, accepted);
    expect(optional.status == 0, "a type of an accepted optional jar passes", optional);
    List<String> staleOptional = new ArrayList<>(accepted);
    staleOptional.addAll(List.of("--optional-dependency", "com.acme:gone"));
    Result stale = run(dir, "dump", classes, staleOptional);
    expect(stale.status == 1, "an accepted optional dependency no signature names fails", stale);
    expect(
        stale.err.contains(
            "--optional-dependency com.acme:gone names no optional dependency that a listed"
                + " signature names a type of"),
        "the stale entry is named",
        stale);
    Result off = run(dir, "dump", classes, List.of("--classpath", lib.toString()));
    expect(off.status == 0, "without --scope-check on the rule does not run", off);
  }

  /**
   * A class holding the StreamRune interface it implements declares every method of it, defaults
   * and inherited interface methods included, or names the default it keeps.
   */
  private static void decoratorRule(Path dir) throws IOException {
    Path classes =
        compile(
            dir,
            Map.of(
                "org/streamrune/dx/Base.java",
                "package org.streamrune.dx; public interface Base { default int base() { return 0; } }",
                "org/streamrune/dx/Spi.java",
                """
                package org.streamrune.dx;
                public interface Spi extends Base {
                  void run();
                  default int answer() { return 1; }
                  static Spi none() { return () -> {}; }
                }
                """,
                "org/streamrune/dx/Partial.java",
                """
                package org.streamrune.dx;
                final class Partial implements Spi {
                  private final Spi delegate;
                  Partial(Spi delegate) { this.delegate = delegate; }
                  @Override public void run() { delegate.run(); }
                }
                """,
                "org/streamrune/dx/Lazy.java",
                """
                package org.streamrune.dx;
                import java.util.function.Supplier;
                final class Lazy implements Spi {
                  private final Supplier<? extends Spi> delegate;
                  Lazy(Supplier<? extends Spi> delegate) { this.delegate = delegate; }
                  @Override public void run() { delegate.get().run(); }
                  @Override public int answer() { return delegate.get().answer(); }
                }
                """,
                "org/streamrune/dx/ForwardingBase.java",
                """
                package org.streamrune.dx;
                abstract class ForwardingBase implements Spi {
                  @Override public int answer() { return 2; }
                  @Override public int base() { return 3; }
                }
                """,
                "org/streamrune/dx/Full.java",
                """
                package org.streamrune.dx;
                final class Full extends ForwardingBase {
                  private final Spi delegate;
                  Full(Spi delegate) { this.delegate = delegate; }
                  @Override public void run() { delegate.run(); }
                }
                """,
                "org/streamrune/dx/Adapter.java",
                """
                package org.streamrune.dx;
                final class Adapter implements Spi {
                  private final Runnable action;
                  Adapter(Runnable action) { this.action = action; }
                  @Override public void run() { action.run(); }
                }
                """));
    Result result = run(dir, "dump", classes, List.of());
    expect(result.status == 1, "a decorator that leaves a default fails the run", result);
    expect(
        result.err.contains(
            "org.streamrune.dx.Partial decorates org.streamrune.dx.Spi and leaves to the default:"
                + " answer() (default) of org.streamrune.dx.Spi, base() (default) of"
                + " org.streamrune.dx.Base"),
        "the decorator and every default it leaves, of the superinterface too",
        result);
    expect(
        result.err.contains(
            "org.streamrune.dx.Lazy decorates org.streamrune.dx.Spi and leaves to the default:"
                + " base() (default) of org.streamrune.dx.Base"),
        "a field holding a supplier of the interface makes a decorator",
        result);
    expect(
        !result.err.contains("dx.Full ") && !result.err.contains("dx.Adapter "),
        "methods of a superclass in the module count; a class without such a field is no"
            + " decorator",
        result);

    Result kept =
        run(
            dir,
            "dump",
            classes,
            List.of(
                "--decorator-inherits", "org.streamrune.dx.Partial#answer()",
                "--decorator-inherits", "org.streamrune.dx.Partial#base()",
                "--decorator-inherits", "org.streamrune.dx.Lazy#base()"));
    expect(kept.status == 0, "a named default passes", kept);
    Result stale =
        run(
            dir,
            "dump",
            classes,
            List.of(
                "--decorator-inherits", "org.streamrune.dx.Partial#answer()",
                "--decorator-inherits", "org.streamrune.dx.Partial#base()",
                "--decorator-inherits", "org.streamrune.dx.Lazy#base()",
                "--decorator-inherits", "org.streamrune.dx.Full#answer()"));
    expect(stale.status == 1, "a name no decorator needs fails the run", stale);
    expect(
        stale.err.contains(
            "--decorator-inherits org.streamrune.dx.Full#answer() names no method a decorator"
                + " leaves to its default"),
        "the stale name is named",
        stale);
  }

  /**
   * A kept default is named with its parameter types: naming one overload does not excuse another,
   * and a name without the parameter types excuses none.
   */
  private static void decoratorOverloads(Path dir) throws IOException {
    Path classes =
        compile(
            dir,
            Map.of(
                "org/streamrune/ox/Spi.java",
                """
                package org.streamrune.ox;
                public interface Spi {
                  void run();
                  default int answer() { return 1; }
                  default int answer(int scale, String[] labels) { return scale; }
                }
                """,
                "org/streamrune/ox/Partial.java",
                """
                package org.streamrune.ox;
                final class Partial implements Spi {
                  private final Spi delegate;
                  Partial(Spi delegate) { this.delegate = delegate; }
                  @Override public void run() { delegate.run(); }
                }
                """));
    Result one =
        run(
            dir,
            "dump",
            classes,
            List.of("--decorator-inherits", "org.streamrune.ox.Partial#answer()"));
    expect(one.status == 1, "an overload the named default does not cover fails the run", one);
    expect(
        one.err.contains(
                "org.streamrune.ox.Partial decorates org.streamrune.ox.Spi and leaves to the default:"
                    + " answer(int,java.lang.String[]) (default) of org.streamrune.ox.Spi")
            && !one.err.contains("answer() (default)"),
        "the overload left to its default is named with its parameter types",
        one);
    Result both =
        run(
            dir,
            "dump",
            classes,
            List.of(
                "--decorator-inherits", "org.streamrune.ox.Partial#answer()",
                "--decorator-inherits",
                    "org.streamrune.ox.Partial#answer(int,java.lang.String[])"));
    expect(both.status == 0, "each overload named passes", both);
    Result bare =
        run(
            dir,
            "dump",
            classes,
            List.of("--decorator-inherits", "org.streamrune.ox.Partial#answer"));
    expect(bare.status == 1, "a name without parameter types fails the run", bare);
    expect(
        bare.err.contains(
                "--decorator-inherits org.streamrune.ox.Partial#answer names no method a decorator"
                    + " leaves to its default")
            && bare.err.contains("answer() (default) of org.streamrune.ox.Spi, answer(int,"),
        "it excuses no overload and is reported as naming none",
        bare);
  }

  /**
   * A class implementing a subinterface while it holds the base interface, and a class holding a
   * concrete implementation of the interface it implements, are decorators too; declaring every
   * method passes.
   */
  private static void decoratorShapes(Path dir) throws IOException {
    Path classes =
        compile(
            dir,
            Map.of(
                "org/streamrune/ds/Spi.java",
                """
                package org.streamrune.ds;
                public interface Spi { void run(); default int answer() { return 1; } }
                """,
                "org/streamrune/ds/SubSpi.java",
                """
                package org.streamrune.ds;
                public interface SubSpi extends Spi { default int extra() { return 2; } }
                """,
                "org/streamrune/ds/Impl.java",
                """
                package org.streamrune.ds;
                public class Impl implements Spi { @Override public void run() {} }
                """,
                "org/streamrune/ds/ViaSub.java",
                """
                package org.streamrune.ds;
                final class ViaSub implements SubSpi {
                  private final Spi delegate;
                  ViaSub(Spi delegate) { this.delegate = delegate; }
                  @Override public void run() { delegate.run(); }
                }
                """,
                "org/streamrune/ds/ViaSubFull.java",
                """
                package org.streamrune.ds;
                final class ViaSubFull implements SubSpi {
                  private final Spi delegate;
                  ViaSubFull(Spi delegate) { this.delegate = delegate; }
                  @Override public void run() { delegate.run(); }
                  @Override public int answer() { return delegate.answer(); }
                }
                """,
                "org/streamrune/ds/ViaConcrete.java",
                """
                package org.streamrune.ds;
                final class ViaConcrete implements Spi {
                  private final Impl delegate;
                  ViaConcrete(Impl delegate) { this.delegate = delegate; }
                  @Override public void run() { delegate.run(); }
                }
                """,
                "org/streamrune/ds/ViaConcreteFull.java",
                """
                package org.streamrune.ds;
                final class ViaConcreteFull implements Spi {
                  private final Impl delegate;
                  ViaConcreteFull(Impl delegate) { this.delegate = delegate; }
                  @Override public void run() { delegate.run(); }
                  @Override public int answer() { return delegate.answer(); }
                }
                """,
                "org/streamrune/ds/HoldsSub.java",
                """
                package org.streamrune.ds;
                final class HoldsSub implements SubSpi {
                  private final SubSpi delegate;
                  HoldsSub(SubSpi delegate) { this.delegate = delegate; }
                  @Override public void run() { delegate.run(); }
                  @Override public int answer() { return delegate.answer(); }
                }
                """));
    Result result = run(dir, "dump", classes, List.of());
    expect(result.status == 1, "the two shapes fail the run", result);
    expect(
        result.err.contains(
            "org.streamrune.ds.ViaSub decorates org.streamrune.ds.Spi and leaves to the default:"
                + " answer() (default) of org.streamrune.ds.Spi"),
        "a subinterface implemented over a held base interface",
        result);
    expect(
        result.err.contains(
            "org.streamrune.ds.ViaConcrete decorates org.streamrune.ds.Spi and leaves to the"
                + " default: answer() (default) of org.streamrune.ds.Spi"),
        "a held class implementing the interface",
        result);
    expect(
        result.err.contains(
            "org.streamrune.ds.HoldsSub decorates org.streamrune.ds.SubSpi and leaves to the"
                + " default: extra() (default) of org.streamrune.ds.SubSpi"),
        "a held subinterface is checked with its own methods",
        result);
    expect(
        !result.err.contains("ds.ViaSubFull ")
            && !result.err.contains("ds.ViaConcreteFull ")
            && !result.err.contains("ds.HoldsSub decorates org.streamrune.ds.Spi ")
            && !result.err.contains("ds.Impl "),
        "a full decorator of either shape passes, a held subinterface is reported once, and a"
            + " class without such a field is no decorator",
        result);
  }

  /** The baseline records annotation and enum details, and the difference is per type. */
  private static void differenceAndRecording(Path dir) throws IOException {
    Path before =
        compile(
            dir.resolve("before"),
            Map.of(
                "org/streamrune/core/Internal.java",
                MARKER,
                "org/streamrune/d/R1.java",
                "package org.streamrune.d; public record R1(int a) {}",
                "org/streamrune/d/R2.java",
                "package org.streamrune.d; public record R2(int a) {}",
                "org/streamrune/d/Cfg.java",
                """
                package org.streamrune.d;
                import java.lang.annotation.*;
                @Retention(RetentionPolicy.RUNTIME)
                @Target({ElementType.TYPE, ElementType.METHOD})
                public @interface Cfg { int ttl() default 60; }
                """,
                "org/streamrune/d/Color.java",
                "package org.streamrune.d; public enum Color { RED, GREEN }",
                "org/streamrune/d/Op.java",
                """
                package org.streamrune.d;
                public enum Op {
                  PLUS { public int apply() { return 1; } };
                  public abstract int apply();
                }
                """,
                "org/streamrune/d/Holder.java",
                """
                package org.streamrune.d;
                public class Holder {
                  public class Inner { public Inner(int x) {} }
                  public void kept() {}
                  @Deprecated public void old() {}
                  /** @hidden */
                  @org.streamrune.core.Internal
                  public void internal() {}
                }
                """));
    Path baseline = dir.resolve("api.txt");
    Result dump = run(dir, "dump", before, List.of(), List.of());
    expect(dump.status == 0, "a clean fixture dumps", dump);
    String api = Files.readString(baseline);
    expect(api.contains("  public abstract int ttl() default 60"), "an annotation default", dump);
    expect(
        api.contains(
            "@Retention(java.lang.annotation.RetentionPolicy.RUNTIME) @Target({java.lang"
                + ".annotation.ElementType.TYPE, java.lang.annotation.ElementType.METHOD})"
                + " public @interface org.streamrune.d.Cfg"),
        "the retention and targets of an annotation type",
        dump);
    expect(api.contains("  constants RED, GREEN"), "the order of enum constants", dump);
    expect(api.contains("  @Deprecated public void old()"), "a deprecated member", dump);
    expect(!api.contains("internal()"), "an @Internal member is left out", dump);
    expect(api.contains("public enum org.streamrune.d.Op\n"), "an enum with bodies, plain", dump);
    expect(!api.contains("Op$1"), "an enum constant body is not listed", dump);
    expect(
        api.contains("public class org.streamrune.d.Holder$Inner\n  public <init>(int)\n"),
        "an inner class constructor without the enclosing instance",
        dump);

    Files.writeString(baseline, api.replace("\n", "\r\n"));
    Result crlf = run(dir, "check", before, List.of(), List.of());
    expect(crlf.status == 0, "a baseline with CRLF line ends matches", crlf);
    Files.writeString(baseline, api);

    Path after =
        compile(
            dir.resolve("after"),
            Map.of(
                "org/streamrune/core/Internal.java",
                MARKER,
                "org/streamrune/d/R1.java",
                "package org.streamrune.d; public record R1(int b) {}",
                "org/streamrune/d/R2.java",
                "package org.streamrune.d; public record R2(int a) {}",
                "org/streamrune/d/Cfg.java",
                """
                package org.streamrune.d;
                import java.lang.annotation.*;
                @Retention(RetentionPolicy.CLASS)
                @Target({ElementType.FIELD})
                public @interface Cfg { int ttl() default 300; }
                """,
                "org/streamrune/d/Color.java",
                "package org.streamrune.d; public enum Color { GREEN, RED }",
                "org/streamrune/d/Op.java",
                """
                package org.streamrune.d;
                public enum Op {
                  PLUS { public int apply() { return 1; } };
                  public abstract int apply();
                }
                """,
                "org/streamrune/d/Holder.java",
                """
                package org.streamrune.d;
                public class Holder {
                  public class Inner { public Inner(int x) {} }
                  public void kept() {}
                  @Deprecated public void old() {}
                  /** @hidden */
                  @org.streamrune.core.Internal
                  public void internal() {}
                  public void added() {}
                }
                """));
    Result check = run(dir, "check", after, List.of(), List.of());
    expect(check.status == 1, "a changed API fails the check", check);
    int removed = check.err.indexOf("Removed or changed");
    int added = check.err.indexOf("Added:");
    expect(removed >= 0 && added > removed, "both sections, removed first", check);
    String removedPart = check.err.substring(removed, added);
    String addedPart = check.err.substring(added);
    expect(
        removedPart.contains("-   public int a()    (in org.streamrune.d.R1)"),
        "a removed member whose text another type still has",
        check);
    expect(removedPart.contains("default 60"), "a changed annotation default", check);
    expect(
        removedPart.contains("@Retention(java.lang.annotation.RetentionPolicy.RUNTIME)"),
        "a changed retention",
        check);
    expect(removedPart.contains("constants RED, GREEN"), "a reordering of constants", check);
    expect(
        addedPart.contains("+   public void added()    (in org.streamrune.d.Holder)"),
        "an added member",
        check);
    expect(
        !check.err.contains("(in org.streamrune.d.R2)"), "an unchanged type is not listed", check);
  }

  // ── Support ────────────────────────────────────────────────────────────────────────────────

  private record Result(int status, String out, String err) {}

  private static Path compile(Path dir, Map<String, String> sources) throws IOException {
    return compile(dir, sources, List.of());
  }

  private static Path compile(Path dir, Map<String, String> sources, List<Path> classpath)
      throws IOException {
    Path src = dir.resolve("src");
    Path classes = dir.resolve("classes");
    List<Path> files = new ArrayList<>();
    for (Map.Entry<String, String> e : sources.entrySet()) {
      Path file = src.resolve(e.getKey());
      Files.createDirectories(file.getParent());
      Files.writeString(file, e.getValue());
      files.add(file);
    }
    Files.createDirectories(classes);
    JavaCompiler compiler = ToolProvider.getSystemJavaCompiler();
    List<String> arguments = new ArrayList<>(List.of("-d", classes.toString(), "-proc:none"));
    if (!classpath.isEmpty()) {
      arguments.add("-cp");
      arguments.add(
          String.join(java.io.File.pathSeparator, classpath.stream().map(Path::toString).toList()));
    }
    files.forEach(f -> arguments.add(f.toString()));
    ByteArrayOutputStream errors = new ByteArrayOutputStream();
    int status = compiler.run(null, null, errors, arguments.toArray(String[]::new));
    if (status != 0) {
      throw new IllegalStateException("fixture does not compile:\n" + errors);
    }
    return classes;
  }

  private static List<String> concat(List<String> args, String option, Path value) {
    List<String> all = new ArrayList<>(args);
    all.add(option);
    all.add(value.toString());
    return all;
  }

  private static Result run(Path dir, String mode, Path classes, List<String> extra)
      throws IOException {
    return run(dir, mode, classes, List.of(), List.of(), extra);
  }

  private static Result run(
      Path dir, String mode, Path classes, List<Path> classpath, List<Path> sources)
      throws IOException {
    return run(dir, mode, classes, classpath, sources, List.of());
  }

  private static Result run(
      Path dir,
      String mode,
      Path classes,
      List<Path> classpath,
      List<Path> sources,
      List<String> extra)
      throws IOException {
    List<String> args =
        new ArrayList<>(
            List.of(
                "--mode", mode,
                "--module", ":fixture",
                "--baseline", dir.resolve("api.txt").toString(),
                "--report", dir.resolve("report.txt").toString(),
                "--classes", classes.toString()));
    classpath.forEach(c -> args.addAll(List.of("--classpath", c.toString())));
    sources.forEach(s -> args.addAll(List.of("--sources", s.toString())));
    args.addAll(extra);
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    ByteArrayOutputStream err = new ByteArrayOutputStream();
    int status =
        ApiSurfaceCheck.run(
            args.toArray(String[]::new),
            new PrintStream(out, true, StandardCharsets.UTF_8),
            new PrintStream(err, true, StandardCharsets.UTF_8));
    return new Result(
        status, out.toString(StandardCharsets.UTF_8), err.toString(StandardCharsets.UTF_8));
  }

  private static void expect(boolean holds, String what, Result result) {
    checks++;
    if (!holds) {
      System.err.println(
          "ApiSurfaceCheckTest: expectation failed: "
              + what
              + "\n--- exit "
              + result.status
              + "\n--- out\n"
              + result.out
              + "--- err\n"
              + result.err);
      System.exit(1);
    }
  }

  private static void deleteTree(Path dir) throws IOException {
    if (!Files.exists(dir)) {
      return;
    }
    try (Stream<Path> walk = Files.walk(dir)) {
      for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
        Files.delete(p);
      }
    }
  }
}
