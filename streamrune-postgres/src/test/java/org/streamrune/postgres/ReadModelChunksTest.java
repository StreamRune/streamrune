package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.TreeMap;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

class ReadModelChunksTest {

  private static final int LIMIT = (int) ReadModelChunks.MAX_BYTES;

  /** One-character ids from {@code a}, each with a document of the given number of characters. */
  private static List<List<String>> idsOfChunks(String character, int... lengths) {
    var documents = new TreeMap<String, String>();
    for (int i = 0; i < lengths.length; i++) {
      documents.put(String.valueOf((char) ('a' + i)), character.repeat(lengths[i]));
    }
    var chunks = ReadModelChunks.of(documents);
    for (var chunk : chunks) {
      for (int i = 0; i < chunk.ids().size(); i++) {
        assertThat(chunk.documents().get(i)).isEqualTo(documents.get(chunk.ids().get(i)));
      }
    }
    return chunks.stream().map(ReadModelChunks.Rows::ids).toList();
  }

  @Test
  void theByteLimitCountsIdsAndDocuments_andIsInclusive() {
    assertThat(idsOfChunks("x", LIMIT - 3, 1)).containsExactly(List.of("a", "b"));
    assertThat(idsOfChunks("x", LIMIT - 2, 1)).containsExactly(List.of("a"), List.of("b"));
    assertThat(idsOfChunks("x", 1, LIMIT - 1, 1))
        .containsExactly(List.of("a"), List.of("b"), List.of("c"));
  }

  @Test
  void theByteLimitCountsUtf8Bytes() {
    assertThat(idsOfChunks("\u20AC", LIMIT / 6, LIMIT / 6)).containsExactly(List.of("a", "b"));
    assertThat(idsOfChunks("\u20AC", LIMIT / 6, LIMIT / 6 + 1))
        .containsExactly(List.of("a"), List.of("b"));
  }

  @Test
  void aDocumentOverTheLimitHasAStatementOfItsOwn() {
    assertThat(idsOfChunks("x", 1, LIMIT + 1, 1, 1))
        .containsExactly(List.of("a"), List.of("b"), List.of("c", "d"));
  }

  @Test
  void theRowLimitSplitsInOrder() {
    var ids = IntStream.range(0, 2_001).mapToObj(i -> "row-%04d".formatted(i)).toList();
    var documents = new TreeMap<String, String>();
    ids.forEach(id -> documents.put(id, "{}"));

    var expected =
        List.of(ids.subList(0, 1_000), ids.subList(1_000, 2_000), ids.subList(2_000, 2_001));
    assertThat(ReadModelChunks.ofIds(ids)).isEqualTo(expected);
    assertThat(ReadModelChunks.of(documents).stream().map(ReadModelChunks.Rows::ids).toList())
        .isEqualTo(expected);
    assertThat(ReadModelChunks.ofIds(ids.subList(0, 1_000))).hasSize(1);
    assertThat(ReadModelChunks.ofIds(List.of())).isEmpty();
    assertThat(ReadModelChunks.of(new TreeMap<>())).isEmpty();
  }

  @Test
  void utf8LengthIsTheLengthOfTheEncodedText() {
    for (String text :
        List.of("", "a", "\u007F\u0080", "\u07FF\u0800", "\uFFFD", "x\uD83D\uDE00y")) {
      assertThat(ReadModelChunks.utf8Length(text))
          .as(text)
          .isEqualTo(text.getBytes(StandardCharsets.UTF_8).length);
    }
  }
}
