package org.streamrune.runtime;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;
import org.streamrune.core.DomainEvent;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventMetadata;
import org.streamrune.core.IdGenerator;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.CorrelationId;
import org.streamrune.core.types.EventType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.runtime.jdbc.StorableJson;
import org.streamrune.runtime.jdbc.StorableJson.CheckedEvent;

/**
 * The cost of the rules every appended value meets ({@link StorableJson}) on a typical event: an
 * order with a customer, an address, an amount and three lines, and its metadata.
 *
 * <p>{@code serializeOnly} is the serialization of the payload and the metadata with {@code
 * writeValueAsString}; {@code serializeChecked} is what an event store runs per event: the checked
 * write of both ({@link StorableJson#checkEvents}) and the rows' text ({@link
 * StorableJson#payloadJson}, {@link StorableJson#metadataJson}), which reuses the checked text for
 * an event without an {@code @Encrypted} field. The difference is the cost of the rules.
 *
 * <p>The annotations give a local run its settings; the nightly run overrides mode, unit and
 * iterations with {@code -PbenchCi} (root build). {@code AppendValueRulesBenchmarkSmokeTest} runs
 * the methods twice outside the harness, as part of {@code check}.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(1)
public class AppendValueRulesBenchmark {

  /** An order line. */
  public record Line(String sku, String name, int quantity, BigDecimal unitPrice) {}

  /** A typical event. */
  public record OrderPlaced(
      String orderId,
      String customerId,
      String customerName,
      String email,
      String street,
      String city,
      String postalCode,
      BigDecimal total,
      String currency,
      List<Line> lines,
      Instant placedAt)
      implements DomainEvent {}

  @State(Scope.Benchmark)
  public static class EventState {

    ObjectMapper mapper;
    StorableJson rules;
    EventEnvelope envelope;
    List<EventEnvelope> append;

    @Setup(Level.Trial)
    public void setup() {
      mapper = new ObjectMapper().registerModule(new JavaTimeModule());
      rules = new StorableJson(mapper);
      StreamId stream = StreamId.of(AggregateType.of("order"), AggregateId.of("order-4711"));
      envelope =
          new EventEnvelope(
              GlobalOffset.initial(),
              stream,
              Version.initial(),
              new EventType("OrderPlaced"),
              new OrderPlaced(
                  "order-4711",
                  "customer-42",
                  "Jana Nováková",
                  "jana.novakova@example.com",
                  "Vinohradská 1234/56",
                  "Praha",
                  "120 00",
                  new BigDecimal("1249.70"),
                  "CZK",
                  List.of(
                      new Line("SKU-1001", "Coffee beans 1 kg", 2, new BigDecimal("399.90")),
                      new Line("SKU-2002", "Grinder", 1, new BigDecimal("349.90")),
                      new Line("SKU-3003", "Filter papers", 1, new BigDecimal("100.00"))),
                  Instant.parse("2026-12-09T10:15:30Z")),
              new EventMetadata(
                  IdGenerator.generateEventId(),
                  IdGenerator.generateCommandId(),
                  null,
                  CorrelationId.of("bench-correlation"),
                  null,
                  null,
                  Instant.parse("2026-12-09T10:15:30Z")));
      append = List.of(envelope);
    }
  }

  /** The payload and the metadata serialized, without the rules. */
  @Benchmark
  public void serializeOnly(EventState state, Blackhole blackhole) throws JsonProcessingException {
    blackhole.consume(state.mapper.writeValueAsString(state.envelope.event()));
    blackhole.consume(state.mapper.writeValueAsString(state.envelope.metadata()));
  }

  /** The payload and the metadata checked and serialized, as an event store appends them. */
  @Benchmark
  public void serializeChecked(EventState state, Blackhole blackhole)
      throws JsonProcessingException {
    CheckedEvent checked = state.rules.checkEvents("order:order-4711", state.append).getFirst();
    blackhole.consume(state.rules.payloadJson(checked, "order:order-4711"));
    blackhole.consume(state.rules.metadataJson(checked, "order:order-4711"));
  }
}
