package org.streamrune.integration;

/**
 * The one reading of {@code streamrune.subscription.listen-notify.enabled}: whether, on the {@code
 * postgres} backend, the integration's {@code AppendSignal} bean listens for the event store's
 * {@code NOTIFY} and wakes the projection runners, the saga subscriptions, the outbox relay and the
 * Server-Sent Events feed with it, or leaves them to their polling interval. Unset, it is {@code
 * true}. It changes nothing on {@code sqlite}, whose signal is the database file's own.
 *
 * <p>The integrations read the property as text and parse it here, with the spellings {@link
 * RelaxedBoolean} accepts. An unknown spelling fails startup with a message that names the property
 * and the value.
 */
public final class ListenNotifySetting {

  /** The property name, {@value}. */
  public static final String PROPERTY = "streamrune.subscription.listen-notify.enabled";

  /**
   * The property of the shortest time a woken loop leaves between the end of a read and the next
   * read a {@code NOTIFY} brings forward, {@value}: a duration, {@link #DEFAULT_MIN_INTERVAL} when
   * unset; zero (or negative) leaves the 10 ms every append signal leaves.
   */
  public static final String MIN_INTERVAL_PROPERTY =
      "streamrune.subscription.listen-notify.min-interval";

  /** The minimum wake interval when {@link #MIN_INTERVAL_PROPERTY} is unset: 250 ms. */
  public static final java.time.Duration DEFAULT_MIN_INTERVAL = java.time.Duration.ofMillis(250);

  private ListenNotifySetting() {}

  /**
   * Whether the property applies to the backend of that name: on {@code postgres} only.
   *
   * @param backendName the name the backend's stores report ({@code BackendStores.backendName()})
   * @return {@code true} for {@code postgres}
   */
  public static boolean appliesTo(String backendName) {
    return "postgres".equals(backendName);
  }

  /**
   * Parses a configured value, case-insensitively and ignoring surrounding whitespace.
   *
   * @param value the configured text; {@code null} and blank mean {@code true}
   * @return whether push delivery is on
   * @throws IllegalArgumentException if the value is not a boolean spelling; the message names the
   *     property and the value
   */
  public static boolean enabled(String value) {
    try {
      return RelaxedBoolean.parse(value, true);
    } catch (IllegalArgumentException _) {
      throw new IllegalArgumentException(
          PROPERTY
              + " must be true or false (case-insensitive; on/off, yes/no, y/n, t/f and 1/0 are"
              + " accepted too); got: '"
              + value
              + "'");
    }
  }
}
