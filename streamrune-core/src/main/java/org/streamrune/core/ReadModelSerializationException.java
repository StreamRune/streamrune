package org.streamrune.core;

/**
 * The application's mapper could not write a read model as JSON: a component of a type it has no
 * serializer for, an accessor that throws, a reference cycle. A read-model repository throws it
 * from a write, before it stores anything, with the mapper's exception as the cause.
 *
 * <p>The same read model fails again, so {@link
 * org.streamrune.core.projection.ProjectionErrorClassifier#DEFAULT} calls it {@link
 * org.streamrune.core.projection.ProjectionErrorClass#POISON}, unless the cause chain says
 * otherwise: an {@link org.streamrune.core.crypto.Encrypted} component whose key store does not
 * answer fails with a {@link org.streamrune.core.crypto.CryptoOperationException} under the
 * mapper's exception, and a retry can succeed.
 *
 * <p>A stored read model that cannot be read into its class is not reported with this type: it is a
 * plain {@link EventStoreException} with the mapper's exception as the cause. It is {@code POISON}
 * as well, except for a property, a type id or an enum constant the class does not have: a
 * deployment that knows the stored shape reads it.
 */
public class ReadModelSerializationException extends EventStoreException {

  /**
   * Creates an exception for a read model that could not be written.
   *
   * @param message which read model could not be written
   * @param cause the mapper's failure
   */
  public ReadModelSerializationException(String message, Throwable cause) {
    super(message, cause);
  }
}
