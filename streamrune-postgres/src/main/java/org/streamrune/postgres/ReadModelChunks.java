package org.streamrune.postgres;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.SortedMap;

/**
 * Splits the rows of one bulk call of {@link JdbcProjectionRepository} into the rows of its
 * statements, in the order given. The limits bound the input of one statement; what the driver
 * sends is larger by the framing and the escapes of the arrays. They are not configurable, and a
 * call of any size is still one transaction.
 */
final class ReadModelChunks {

  /** The most rows of one statement. */
  static final int MAX_ROWS = 1_000;

  /**
   * The most bytes of ids and documents, in UTF-8, of one statement with more than one row. A
   * larger document has a statement of its own.
   */
  static final long MAX_BYTES = 8L * 1024 * 1024;

  /**
   * The rows of one upsert: {@code documents[i]} is the JSON of {@code ids[i]}.
   *
   * @param ids the row ids
   * @param documents the read models as JSON
   */
  record Rows(List<String> ids, List<String> documents) {}

  private ReadModelChunks() {}

  /**
   * The documents to save, split by both limits.
   *
   * @param documents the read models as JSON, by id
   * @return the rows of each statement, in the order of the map
   */
  static List<Rows> of(SortedMap<String, String> documents) {
    var chunks = new ArrayList<Rows>();
    Rows chunk = null;
    long bytes = 0;
    for (var row : documents.entrySet()) {
      long size = utf8Length(row.getKey()) + utf8Length(row.getValue());
      if (chunk == null || chunk.ids().size() == MAX_ROWS || bytes + size > MAX_BYTES) {
        chunk = new Rows(new ArrayList<>(), new ArrayList<>());
        chunks.add(chunk);
        bytes = 0;
      }
      chunk.ids().add(row.getKey());
      chunk.documents().add(row.getValue());
      bytes += size;
    }
    return chunks;
  }

  /**
   * The ids to find or delete, split by the row limit (an id is at most 255 characters).
   *
   * @param ids the ids
   * @return the ids of each statement, in the order of the collection
   */
  static List<List<String>> ofIds(Collection<String> ids) {
    var all = List.copyOf(ids);
    var chunks = new ArrayList<List<String>>();
    for (int from = 0; from < all.size(); from += MAX_ROWS) {
      chunks.add(all.subList(from, Math.min(from + MAX_ROWS, all.size())));
    }
    return chunks;
  }

  /** The length of {@code text} in UTF-8, without encoding it. */
  static long utf8Length(String text) {
    long length = 0;
    for (int i = 0; i < text.length(); i++) {
      char c = text.charAt(i);
      if (c < 0x80) {
        length += 1;
      } else if (c < 0x800 || Character.isSurrogate(c)) {
        length += 2; // a surrogate pair is four bytes
      } else {
        length += 3;
      }
    }
    return length;
  }
}
