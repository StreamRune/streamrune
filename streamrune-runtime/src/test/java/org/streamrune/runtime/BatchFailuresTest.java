package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.ConnectException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.net.http.HttpConnectTimeoutException;
import java.net.http.HttpTimeoutException;
import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLTimeoutException;
import java.sql.SQLTransientConnectionException;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.crypto.CryptoMappingException;
import org.streamrune.core.crypto.CryptoOperationException;
import org.streamrune.core.projection.ProjectionErrorClass;

/** Which failures of a batch count towards the bound after which it is given up. */
class BatchFailuresTest {

  private static final int BOUND = 3;

  @ParameterizedTest
  @ValueSource(
      strings = {
        "08000", "08001", "08006", "08P01", "28P01", "28000", "53100", "53300", "57P01", "57P02",
        "57P03", "57P04", "58000", "58030", "25006"
      })
  void aDatabaseThatServesNobodyIsAnOutage(String sqlState) {
    assertThat(BatchFailures.isOutage(wrapped(new SQLException("failed", sqlState)))).isTrue();
  }

  /** The projection can cause each of these itself, on every try. */
  @ParameterizedTest
  @ValueSource(
      strings = {
        "40001", "40P01", "55P03", "57014", "53400", "53200", "42P01", "42501", "25P02", "P0001",
        "XX000", "54000", "23505"
      })
  void anythingElseTheDatabaseAnswersIsNot(String sqlState) {
    assertThat(BatchFailures.isOutage(wrapped(new SQLException("failed", sqlState)))).isFalse();
  }

  @ParameterizedTest
  @ValueSource(ints = {7, 10, 13, 14, 10 | (4 << 8)})
  void sqliteWithoutItsFileOrDiskIsAnOutage(int resultCode) {
    assertThat(BatchFailures.isOutage(wrapped(new SQLException("failed", null, resultCode))))
        .isTrue();
  }

  /** The write lock (5, 6) may be held by the batch itself. */
  @ParameterizedTest
  @ValueSource(ints = {1, 5, 6, 19})
  void anotherSqliteFailureIsNot(int resultCode) {
    assertThat(BatchFailures.isOutage(wrapped(new SQLException("failed", null, resultCode))))
        .isFalse();
  }

  @Test
  void aPoolWithoutAConnectionIsAnOutage() {
    assertThat(
            BatchFailures.isOutage(
                wrapped(new SQLTransientConnectionException("request timed out after 30000ms"))))
        .isTrue();
    assertThat(BatchFailures.isOutage(wrapped(new SQLException("Sorry, acquisition timeout!"))))
        .isTrue();
    assertThat(BatchFailures.isOutage(wrapped(new SQLNonTransientConnectionException("closed"))))
        .isTrue();
    assertThat(BatchFailures.isOutage(wrapped(new SQLTimeoutException("acquisition timeout"))))
        .isFalse();
  }

  /** It speaks for one destination of the projection, and the next batch may need another. */
  @ParameterizedTest
  @MethodSource("unreachable")
  void aConnectionOfTheProjectionsOwnIsNoOutage(IOException failure) {
    assertThat(BatchFailures.isOutage(new UncheckedIOException(failure))).isFalse();
    assertThat(BatchFailures.isOutage(new EventStoreException("lookup failed", failure))).isFalse();
  }

  @ParameterizedTest
  @MethodSource("unreachable")
  void aKeyStoreThatCannotBeReachedIsAnOutage(IOException failure) {
    assertThat(
            BatchFailures.isOutage(
                new EventStoreException(
                    "no read", new CryptoOperationException("no key", failure))))
        .isTrue();
    assertThat(BatchFailures.isOutage(new CryptoMappingException("no value", failure))).isFalse();
  }

  static Stream<IOException> unreachable() {
    return Stream.of(
        new ConnectException("refused"),
        new SocketException("Connection reset"),
        new UnknownHostException("search"),
        new HttpConnectTimeoutException("connect timed out"));
  }

  /** A key that is missing for good is reported the same way as a key store that is away. */
  @Test
  void aKeyStoreFailureWithoutSuchACauseIsNone() {
    assertThat(BatchFailures.isOutage(new CryptoOperationException("no key"))).isFalse();
    assertThat(
            BatchFailures.isOutage(
                new CryptoOperationException("no key", new SocketTimeoutException("read"))))
        .isFalse();
    assertThat(
            BatchFailures.isOutage(
                new CryptoOperationException("no key", new HttpTimeoutException("request"))))
        .isFalse();
  }

  /** A failure that counts used the bound up, and then the database went away. */
  @Test
  void anOutageNeverGivesTheBatchUp_evenPastTheBound() {
    BatchFailures failures = BatchFailures.NONE;
    for (int i = 0; i < BOUND; i++) {
      failures = failures.andOne(BatchFailures.isOutage(new EventStoreException("conflict")));
    }
    assertThat(failures.isRetried(ProjectionErrorClass.TRANSIENT, BOUND)).isFalse();

    failures =
        failures.andOne(BatchFailures.isOutage(wrapped(new SQLException("failed", "08006"))));

    assertThat(failures.isRetried(ProjectionErrorClass.TRANSIENT, BOUND)).isTrue();
    assertThat(failures.isRetried(ProjectionErrorClass.POISON, BOUND)).isFalse();
    assertThat(failures.inARow()).isEqualTo(BOUND + 1);
  }

  @Test
  void aCyclicCauseChainEnds() {
    var first = new RuntimeException("a");
    var second = new RuntimeException("b", first);
    first.initCause(second);

    assertThat(BatchFailures.isOutage(first)).isFalse();
  }

  private static RuntimeException wrapped(SQLException failure) {
    return new EventStoreException("Failed to save projection", failure);
  }
}
