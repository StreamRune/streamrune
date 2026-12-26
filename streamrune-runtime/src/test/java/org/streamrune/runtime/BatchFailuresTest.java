package org.streamrune.runtime;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.net.http.HttpConnectTimeoutException;
import java.net.http.HttpTimeoutException;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.sql.SQLTransientConnectionException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.crypto.CryptoOperationException;
import org.streamrune.core.projection.ProjectionErrorClass;

/** Which failures of a batch count towards the bound after which it is given up. */
class BatchFailuresTest {

  private static final int BOUND = 3;

  @ParameterizedTest
  @ValueSource(
      strings = {
        "08000", "08001", "08006", "28P01", "28000", "53100", "53200", "53300", "57P01", "57P02",
        "57P03", "58000", "58030", "25006"
      })
  void aDatabaseThatServesNobodyIsAnOutage(String sqlState) {
    assertThat(BatchFailures.isOutage(wrapped(new SQLException("failed", sqlState)))).isTrue();
  }

  /** The projection can cause each of these itself, on every try. */
  @ParameterizedTest
  @ValueSource(
      strings = {
        "40001", "40P01", "55P03", "57014", "53400", "42P01", "42501", "25P02", "P0001", "XX000",
        "54000", "23505"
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
    assertThat(BatchFailures.isOutage(wrapped(new SQLTimeoutException("acquisition timeout"))))
        .isFalse();
  }

  @Test
  void aNetworkThatCarriesNothingIsAnOutage_andASlowAnswerIsNot() {
    assertThat(BatchFailures.isOutage(new RuntimeException(new ConnectException("refused"))))
        .isTrue();
    assertThat(BatchFailures.isOutage(new RuntimeException(new UnknownHostException("search"))))
        .isTrue();
    assertThat(
            BatchFailures.isOutage(
                new RuntimeException(new HttpConnectTimeoutException("connect timed out"))))
        .isTrue();
    assertThat(BatchFailures.isOutage(new RuntimeException(new SocketTimeoutException("read"))))
        .isFalse();
    assertThat(BatchFailures.isOutage(new RuntimeException(new HttpTimeoutException("request"))))
        .isFalse();
  }

  /** A key that is missing for good is reported the same way as a key store that is away. */
  @Test
  void aKeyStoreFailureIsAnOutageOnlyWhenItsCauseIs() {
    assertThat(BatchFailures.isOutage(new CryptoOperationException("no key"))).isFalse();
    assertThat(
            BatchFailures.isOutage(
                new CryptoOperationException("no key", new ConnectException("refused"))))
        .isTrue();
  }

  /** A failure that counts used the bound up, and then the database went away. */
  @Test
  void anOutageNeverGivesTheBatchUp_evenPastTheBound() {
    BatchFailures failures = BatchFailures.NONE;
    for (int i = 0; i < BOUND; i++) {
      failures = failures.and(new EventStoreException("conflict"));
    }
    assertThat(failures.isRetried(ProjectionErrorClass.TRANSIENT, BOUND)).isFalse();

    failures = failures.and(wrapped(new SQLException("failed", "08006")));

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
