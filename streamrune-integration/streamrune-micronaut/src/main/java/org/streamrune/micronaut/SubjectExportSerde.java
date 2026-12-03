package org.streamrune.micronaut;

import io.micronaut.serde.annotation.SerdeImport;
import org.streamrune.core.gdpr.SubjectExport;
import org.streamrune.core.types.SubjectId;

/**
 * Lets Micronaut Serde write a {@link SubjectExport} a controller returns. Serde writes only types
 * it has a compile-time introspection of; {@code streamrune-core} knows no framework and carries
 * none.
 *
 * <p>To change the JSON, an application declares a {@code Serializer<SubjectExport>} bean or
 * returns a type of its own. A {@code @SerdeImport} of its own with a mixin is not a way: Micronaut
 * keeps one introspection per type, and which one depends on the order of the class path.
 */
@SerdeImport(SubjectExport.class)
@SerdeImport(SubjectId.class)
final class SubjectExportSerde {

  private SubjectExportSerde() {}
}
