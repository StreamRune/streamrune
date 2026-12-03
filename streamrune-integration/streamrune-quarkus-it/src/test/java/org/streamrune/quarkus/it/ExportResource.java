package org.streamrune.quarkus.it;

import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import org.streamrune.core.gdpr.SubjectExport;
import org.streamrune.integration.tck.SubjectExportSample;

/** Answers with a subject's data export, written by the JSON mapper of the application. */
@Path("/export")
public class ExportResource {

  /**
   * The sample export.
   *
   * @return the export
   */
  @GET
  public SubjectExport export() {
    return SubjectExportSample.export();
  }
}
