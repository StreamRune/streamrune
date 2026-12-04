package org.streamrune.micronaut;

import io.micronaut.serde.annotation.SerdeImport;
import org.streamrune.core.gdpr.SubjectExport;
import org.streamrune.core.types.SubjectId;
import org.streamrune.runtime.gdpr.ForgetResult;

/**
 * Lets Micronaut Serde write a {@link SubjectExport} or a {@link ForgetResult} a controller
 * returns. Serde writes only types it has a compile-time introspection of; {@code streamrune-core}
 * and {@code streamrune-runtime} know no framework and carry none. These are the only types of the
 * framework it imports: the endpoints that answer a data subject return them, while an application
 * chooses which other types its endpoints show.
 *
 * <p>To change the JSON, an application declares a {@code Serializer} bean of the type or returns a
 * type of its own. A {@code @SerdeImport} of its own with a mixin is not a way: Micronaut keeps one
 * introspection per type, and which one depends on the order of the class path.
 */
@SerdeImport(SubjectExport.class)
@SerdeImport(ForgetResult.class)
@SerdeImport(ForgetResult.PurgeOutcome.class)
@SerdeImport(SubjectId.class)
final class GdprResultSerde {

  private GdprResultSerde() {}
}
