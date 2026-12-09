package org.streamrune.postgres;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

/**
 * The texts of both flights take the global write lane once: every text with events calls {@code
 * streamrune_take_offsets} exactly once, as the CTE {@code c}, and inserts exactly that many events
 * from it; a text without events does not call it. {@code streamrune_take_offsets} hands out
 * offsets after the highest stored one, so a second call in a statement, or a count that is not the
 * number of rows the statement inserts, would leave gaps or collide.
 */
class FlightTextTest {

  private static final Pattern CALL = Pattern.compile("streamrune_take_offsets\\(");

  private static final StatementTimeout BOUND = StatementTimeout.of(Duration.ofSeconds(30));

  @Test
  void eachSingleFlightTextTakesTheLaneOnceInC() {
    for (AppendFlight.Shape shape : appendShapes()) {
      String text = AppendFlight.of(shape, BOUND).text();
      if (!shape.events()) {
        assertThat(calls(text)).as("%s", shape).isZero();
        continue;
      }
      assertThat(calls(text)).as("%s", shape).isOne();
      // c gets the count of the events bound to the insert, which numbers them 1..count below it.
      assertThat(text)
          .as("%s", shape)
          .contains(
              " c AS (SELECT streamrune_take_offsets(?::int) AS next_value"
                  + " WHERE (SELECT go FROM ok)),")
          .contains("SELECT c.next_value - ?::int + u.ord,")
          .contains("FROM c, unnest(?::text[], ?::text[], ?::text[], ?::int[]) WITH ORDINALITY");
    }
  }

  @Test
  void eachGroupCommitTextTakesTheLaneOnceInC() {
    for (int bits = 0; bits < 16; bits++) {
      GroupCommitFlight.Shape shape =
          new GroupCommitFlight.Shape(
              (bits & 1) != 0, (bits & 2) != 0, (bits & 4) != 0, (bits & 8) != 0);
      String text = GroupCommitFlight.of(shape, BOUND).text();
      assertThat(calls(text)).as("%s", shape).isOne();
      // c gets tot, the count of u's rows, and the insert writes u's rows numbered 1..tot by rn.
      assertThat(text)
          .as("%s", shape)
          .contains(" tot AS MATERIALIZED (SELECT count(*) AS t FROM u),")
          .contains(
              " c AS (SELECT streamrune_take_offsets((SELECT t FROM tot)::int) AS next_value"
                  + " WHERE (SELECT t FROM tot) > 0),")
          .contains("SELECT c.next_value - (SELECT t FROM tot) + u.rn,")
          .contains("FROM c, u ORDER BY u.rn");
    }
  }

  private static int calls(String text) {
    Matcher matcher = CALL.matcher(text);
    int calls = 0;
    while (matcher.find()) {
      calls++;
    }
    return calls;
  }

  private static List<AppendFlight.Shape> appendShapes() {
    List<AppendFlight.Shape> shapes = new ArrayList<>();
    for (int bits = 0; bits < 32; bits++) {
      boolean events = (bits & 4) != 0;
      boolean outbox = (bits & 8) != 0;
      boolean audit = (bits & 16) != 0;
      if (events || !(outbox || audit)) {
        shapes.add(new AppendFlight.Shape((bits & 1) != 0, (bits & 2) != 0, events, outbox, audit));
      }
    }
    return shapes;
  }
}
