package org.streamrune.quarkus.it;

import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import org.streamrune.integration.tck.ForgetResultSample;
import org.streamrune.runtime.gdpr.ForgetResult;

/** Answers with the outcome of an erasure, written by the JSON mapper of the application. */
@Path("/forget")
public class ForgetResource {

  /**
   * The sample of a partial erasure.
   *
   * @return the result
   */
  @GET
  @Path("/partial")
  public ForgetResult partial() {
    return ForgetResultSample.partial();
  }

  /**
   * The sample of an erasure without purgers.
   *
   * @return the result
   */
  @GET
  @Path("/without-purgers")
  public ForgetResult withoutPurgers() {
    return ForgetResultSample.withoutPurgers();
  }
}
