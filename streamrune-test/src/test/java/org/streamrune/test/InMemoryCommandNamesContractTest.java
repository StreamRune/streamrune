package org.streamrune.test;

/** The command names contract against the in-memory event store, inbox and dead letter queue. */
class InMemoryCommandNamesContractTest extends CommandNamesContract {

  @Override
  protected Stores openStores() {
    var inbox = new InMemoryCommandInbox();
    return new Stores(
        new InMemoryEventStore(EVENT_TYPES).withCommandInbox(inbox),
        inbox,
        new InMemoryDeadLetterQueue());
  }
}
