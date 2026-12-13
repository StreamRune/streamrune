package org.streamrune.integration.tck;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.streamrune.sqlite.SqliteDatabase;
import org.streamrune.sqlite.SqliteGuardException;

/**
 * Checks, from another process, that a SQLite file's instance guard is held: inside one JVM every
 * handle on a file shares the guard, so only a second process can tell.
 */
public final class SqliteInstanceGuard {

  private SqliteInstanceGuard() {}

  /**
   * Asserts that another process cannot open {@code file}: a forked JVM on this class path runs
   * {@link GuardProbe} on it and is refused with the {@code SqliteGuardException} that says the
   * database {@value GuardProbe#HELD}. Inside this JVM every handle shares the guard, so only
   * another process can tell that it is held. A guard refusal of another kind (the child may not
   * call flock(2), the lock file cannot be opened, the file has more than one hard link) fails the
   * assertion: it says nothing about whether the file is held.
   *
   * @param file the database file
   * @param which what the file is, for the failure message
   */
  public static void assertHeld(Path file, String which) {
    List<String> output = probe(file);
    assertTrue(
        output.contains(GuardProbe.REFUSED),
        () ->
            "the instance guard of "
                + which
                + " must be held while the application runs; another process opening it said:\n  "
                + String.join("\n  ", output));
  }

  /** The output of {@link GuardProbe} run on {@code file} in another JVM. */
  private static List<String> probe(Path file) {
    String java = ProcessHandle.current().info().command().orElse("java");
    List<String> output = new ArrayList<>();
    try {
      Process process =
          new ProcessBuilder(
                  java,
                  "--enable-native-access=ALL-UNNAMED",
                  "-cp",
                  System.getProperty("java.class.path"),
                  GuardProbe.class.getName(),
                  file.toString())
              .redirectErrorStream(true)
              .start();
      try (BufferedReader lines =
          new BufferedReader(
              new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
        for (String line = lines.readLine(); line != null; line = lines.readLine()) {
          output.add(line);
        }
      }
      if (!process.waitFor(60, TimeUnit.SECONDS)) {
        process.destroyForcibly();
        fail("the guard probe did not end within 60 s: " + output);
      }
    } catch (IOException e) {
      throw new UncheckedIOException("cannot run the guard probe", e);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("interrupted while the guard probe ran", e);
    }
    return output;
  }

  /**
   * Another process that tries to open a SQLite file: prints {@value #REFUSED} when its instance
   * guard is held elsewhere (the refusal says the database {@value #HELD}), {@value #OPENED} when
   * the file opened (it is closed again at once), or the failure otherwise, a guard refusal of
   * another kind included, with its message.
   */
  public static final class GuardProbe {

    /** Printed when another process holds the guard. */
    public static final String REFUSED = "REFUSED";

    /** What the guard's refusal says when another process holds it. */
    public static final String HELD = "is in use by another process";

    /** Printed when the file opened: no other process held the guard. */
    public static final String OPENED = "OPENED";

    private GuardProbe() {}

    /**
     * Tries to open the database file given as the only argument.
     *
     * @param args the database file
     */
    public static void main(String[] args) {
      HikariConfig config = new HikariConfig();
      config.setDriverClassName(SqliteTestDatabases.DRIVER_CLASS);
      config.setJdbcUrl(SqliteTestDatabases.url(Path.of(args[0])));
      config.setMaximumPoolSize(1);
      try (HikariDataSource pool = new HikariDataSource(config)) {
        try (var _ = SqliteDatabase.open(pool)) {
          System.out.println(OPENED);
        } catch (SqliteGuardException refused) {
          String message = String.valueOf(refused.getMessage());
          System.out.println(message.contains(HELD) ? REFUSED : "GUARD REFUSED OTHERWISE");
          System.out.println(message);
        }
      } catch (RuntimeException e) {
        System.out.println("FAILED " + e);
      }
    }
  }
}
