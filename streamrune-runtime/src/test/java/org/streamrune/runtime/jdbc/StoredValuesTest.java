package org.streamrune.runtime.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.SQLException;
import java.time.DateTimeException;
import org.junit.jupiter.api.Test;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.types.CommandId;

class StoredValuesTest {

  @Test
  void aDecodedValueIsReturned() throws SQLException {
    assertThat(StoredValues.decode("unused", () -> CommandId.of("c-1")))
        .isEqualTo(CommandId.of("c-1"));
  }

  @Test
  void aValueTheTypesRefuseIsAPlainStoreFailureWithTheRefusalAsItsDirectCause() {
    var refused = new IllegalArgumentException("blank");

    assertThatThrownBy(
            () ->
                StoredValues.decode(
                    "Failed to read the row",
                    () -> {
                      throw refused;
                    }))
        .isExactlyInstanceOf(EventStoreException.class)
        .hasMessage("Failed to read the row")
        .cause()
        .isSameAs(refused);
  }

  @Test
  void everyUncheckedDecodeFailureIsWrapped() {
    var outOfRange = new DateTimeException("instant out of range");

    assertThatThrownBy(
            () ->
                StoredValues.decode(
                    "Failed to read the row",
                    () -> {
                      throw outOfRange;
                    }))
        .isExactlyInstanceOf(EventStoreException.class)
        .cause()
        .isSameAs(outOfRange);
  }

  /** A read of a column is storage, not decoding: its SQLException is left to the store's catch. */
  @Test
  void anSqlExceptionOfAColumnReadPropagatesUnchanged() {
    var read = new SQLException("connection lost", "08006");

    assertThatThrownBy(
            () ->
                StoredValues.decode(
                    "Failed to read the row",
                    () -> {
                      throw read;
                    }))
        .isSameAs(read);
  }

  /** A decode that already reports a store failure keeps it: it is not wrapped a second time. */
  @Test
  void aStoreFailureOfTheDecodePropagatesUnchanged() {
    var failure = new EventStoreException("Failed to deserialize the read model");

    assertThatThrownBy(
            () ->
                StoredValues.decode(
                    "Failed to read the row",
                    () -> {
                      throw failure;
                    }))
        .isSameAs(failure);
  }

  @Test
  void anErrorPropagatesUnchanged() {
    var error = new AssertionError("bug");

    assertThatThrownBy(
            () ->
                StoredValues.decode(
                    "Failed to read the row",
                    () -> {
                      throw error;
                    }))
        .isSameAs(error);
  }
}
