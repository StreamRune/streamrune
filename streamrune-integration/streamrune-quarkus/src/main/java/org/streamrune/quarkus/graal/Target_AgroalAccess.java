package org.streamrune.quarkus.graal;

import com.oracle.svm.core.annotate.Substitute;
import com.oracle.svm.core.annotate.TargetClass;
import java.util.OptionalInt;
import javax.sql.DataSource;

/**
 * Native-image substitution of {@code org.streamrune.quarkus.AgroalAccess}, the only way into the
 * classes of {@code streamrune-quarkus} that name Agroal types, applied only when the image has no
 * Agroal ({@link AgroalAbsent}).
 *
 * <p><b>Why.</b> Agroal is a compile-only dependency of {@code streamrune-quarkus}: an application
 * on quarkus-agroal has it, an application that produces its own pool (a HikariCP pool on SQLite,
 * say) does not. On the JVM the Agroal classes are reached only for a {@code DataSource} that
 * implements {@code io.agroal.api.AgroalDataSource}, so they are never loaded without Agroal. A
 * native image is analysed before it runs: the image builder parses every method that a reachable
 * call names, and Quarkus links every class at image build time, so a method body that names a
 * missing Agroal type fails the build ({@code Discovered unresolved type during parsing:
 * io.agroal.api.AgroalDataSource}). Substituted, the methods of {@code AgroalAccess} name no Agroal
 * class, and the image builder never parses one: the image holds methods that throw, which their
 * callers never reach, since no {@code DataSource} of the image is an Agroal one. With Agroal in
 * the image the substitution does not apply and the methods run as written.
 *
 * <p>The target is a class whose own signatures name no Agroal type: the image builder loads a
 * substitution's target class and its declared methods, which fails for a class with an Agroal type
 * in a signature.
 */
@TargetClass(className = "org.streamrune.quarkus.AgroalAccess", onlyWith = AgroalAbsent.class)
final class Target_AgroalAccess {

  private Target_AgroalAccess() {}

  @Substitute
  static OptionalInt maximumSize(DataSource pool) {
    throw AgroalAbsent.unreachable();
  }

  @Substitute
  static DataSource openForgetListenPool(DataSource dataSource) {
    throw AgroalAbsent.unreachable();
  }

  @Substitute
  static DataSource openEventsListenPool(DataSource dataSource) {
    throw AgroalAbsent.unreachable();
  }
}
