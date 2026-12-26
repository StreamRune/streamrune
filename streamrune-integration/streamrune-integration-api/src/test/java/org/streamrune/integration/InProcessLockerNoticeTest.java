package org.streamrune.integration;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.test.ScriptedSubscriptionLeadership;

class InProcessLockerNoticeTest {

  private final SubscriptionLeadership lease = ScriptedSubscriptionLeadership.granting();

  @Test
  void aLeaseTheApplicationSwitchedOnIsAWarning() {
    assertThat(logged("true", lease, true)).containsExactly("warn");
  }

  @Test
  void aLeaseThatIsOnByDefaultIsAnInfo() {
    assertThat(logged(null, lease, true)).containsExactly("info");
    assertThat(logged(" ", lease, true)).containsExactly("info");
  }

  @Test
  void withoutALeaseOrWithAnotherLockerNothingIsLogged() {
    assertThat(logged("true", SubscriptionLeadership.NOOP, true)).isEmpty();
    assertThat(logged("true", null, true)).isEmpty();
    assertThat(logged("true", lease, false)).isEmpty();
  }

  /** The names of the logger methods called, each with the notice's text. */
  private static List<String> logged(
      String leaseSwitch, SubscriptionLeadership leadership, boolean inProcess) {
    List<String> calls = new ArrayList<>();
    Logger log =
        (Logger)
            java.lang.reflect.Proxy.newProxyInstance(
                Logger.class.getClassLoader(),
                new Class<?>[] {Logger.class},
                (_, method, args) -> {
                  assertThat(args).containsExactly(InProcessLockerNotice.TEXT);
                  calls.add(method.getName());
                  return null;
                });
    InProcessLockerNotice.log(leaseSwitch, leadership, inProcess, log);
    return calls;
  }
}
