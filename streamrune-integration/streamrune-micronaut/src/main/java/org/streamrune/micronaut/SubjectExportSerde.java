package org.streamrune.micronaut;

import io.micronaut.serde.annotation.SerdeImport;
import org.streamrune.core.gdpr.SubjectExport;
import org.streamrune.core.types.SubjectId;

/**
 * Lets Micronaut Serde write a {@link SubjectExport} a controller returns. Serde writes only types
 * it has a compile-time introspection of; {@code streamrune-core} knows no framework and carries
 * none.
 */
@SerdeImport(SubjectExport.class)
@SerdeImport(SubjectId.class)
final class SubjectExportSerde {

  private SubjectExportSerde() {}
}
