package org.streamrune.quarkus;

import io.vertx.core.Context;
import io.vertx.core.Vertx;
import io.vertx.core.http.HttpServer;
import io.vertx.ext.web.Router;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.ext.ContextResolver;
import jakarta.ws.rs.ext.ExceptionMapper;
import jakarta.ws.rs.ext.MessageBodyReader;
import jakarta.ws.rs.ext.MessageBodyWriter;
import jakarta.ws.rs.ext.Providers;
import java.lang.annotation.Annotation;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.lang.reflect.Type;
import java.net.InetAddress;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.jboss.jandex.AnnotationInstance;
import org.jboss.jandex.DotName;
import org.jboss.jandex.Index;
import org.jboss.jandex.IndexView;
import org.jboss.resteasy.reactive.common.core.BlockingOperationSupport;
import org.jboss.resteasy.reactive.common.model.ResourceExceptionMapper;
import org.jboss.resteasy.reactive.server.ServerExceptionMapper;
import org.jboss.resteasy.reactive.server.core.CurrentRequestManager;
import org.jboss.resteasy.reactive.server.core.RequestContextFactory;
import org.jboss.resteasy.reactive.server.core.reflection.ReflectiveContextInjectedBeanFactory;
import org.jboss.resteasy.reactive.server.processor.ResteasyReactiveDeploymentManager;
import org.jboss.resteasy.reactive.server.processor.ScannedApplication;
import org.jboss.resteasy.reactive.server.processor.generation.exceptionmappers.ServerExceptionMapperGenerator;
import org.jboss.resteasy.reactive.server.processor.scanning.AsyncReturnTypeScanner;
import org.jboss.resteasy.reactive.server.processor.scanning.FeatureScanner;
import org.jboss.resteasy.reactive.server.processor.util.GeneratedClass;
import org.jboss.resteasy.reactive.server.processor.util.GeneratedClassOutput;
import org.jboss.resteasy.reactive.server.spi.RuntimeConfiguration;
import org.jboss.resteasy.reactive.server.vertx.ResteasyReactiveVertxHandler;
import org.jboss.resteasy.reactive.server.vertx.VertxRequestContextFactory;
import org.jboss.resteasy.reactive.spi.BeanFactory;
import org.jboss.resteasy.reactive.spi.ThreadSetupAction;

/**
 * Serves one JAX-RS resource through Quarkus REST over HTTP, without a Quarkus application.
 *
 * <p>A {@code @QuarkusTest} needs the Quarkus Gradle plugin, which this library module does not
 * apply. Quarkus REST itself runs without it: {@link ResteasyReactiveDeploymentManager} scans the
 * resource the way the Quarkus build does (the same endpoint indexer reads {@code @Produces} and
 * {@code @RestStreamElementType}), and the result is deployed on a Vert.x HTTP server with the same
 * request handlers a Quarkus application uses. A response therefore goes through the real Quarkus
 * REST serialization, including the Server-Sent Events writer and the lookup of a {@link
 * jakarta.ws.rs.ext.MessageBodyWriter} for each frame.
 *
 * <p>The resource is the instance handed in, so a test builds it with its own collaborators, or
 * takes the bean from an Arc container: a client proxy of a normal-scoped resource is scanned as
 * its bean class and serves every request through the bean's contextual instance. The message body
 * readers and writers are the Quarkus REST built-ins plus the {@code @Provider} classes named by
 * the test — the stand-in for the JSON extension an application chooses. A provider that needs
 * collaborators (a request filter) is handed in as an instance; so is a class with
 * {@code @ServerExceptionMapper} methods, around which the mappers a Quarkus build generates are
 * generated.
 *
 * <p><b>The CDI request context.</b> Started with a {@link ThreadSetupAction} — Quarkus REST's own
 * {@code ArcThreadSetupAction} over the Arc container's request context — each request runs inside
 * a CDI request context of its own, activated on every thread the request moves to, the way a
 * Quarkus application runs it: a request-scoped bean a filter writes is the one the resource method
 * reads. Started without one, no request context is active.
 *
 * <p><b>Threads.</b> The HTTP server runs on Vert.x event-loop threads. A blocking resource method
 * is dispatched to the worker executor, whose threads are named {@value #WORKER_THREAD_PREFIX}…,
 * the stand-in for the worker pool of a Quarkus application. Quarkus REST decides whether a
 * dispatch is needed by asking whether the current thread may block; the server answers the way a
 * Quarkus application does: every thread but a Vert.x event-loop thread may.
 */
final class QuarkusRestTestServer implements AutoCloseable {

  /** The name prefix of the threads a blocking resource method runs on. */
  static final String WORKER_THREAD_PREFIX = "quarkus-rest-test-worker-";

  private final Vertx vertx;
  private final ExecutorService workers;
  private final ResteasyReactiveDeploymentManager.RunnableApplication application;
  private final int port;

  private QuarkusRestTestServer(
      Vertx vertx,
      ExecutorService workers,
      ResteasyReactiveDeploymentManager.RunnableApplication application,
      int port) {
    this.vertx = vertx;
    this.workers = workers;
    this.application = application;
    this.port = port;
  }

  /**
   * Deploys {@code resource} and starts the HTTP server on a free port of {@code localhost}.
   *
   * @param resource the resource instance that serves the requests
   * @param providers the {@code @Provider} classes of the application (each with a no-argument
   *     constructor)
   * @return the running server
   * @throws Exception if the resource cannot be scanned or the server cannot start
   */
  static QuarkusRestTestServer start(Object resource, Class<?>... providers) throws Exception {
    return start(resource, List.of(), providers);
  }

  /**
   * Deploys {@code resource} with providers that are already built and starts the HTTP server on a
   * free port.
   *
   * @param resource the resource instance that serves the requests
   * @param providerInstances the {@code @Provider} instances of the application, each serving every
   *     request (a request filter built with its collaborators)
   * @param providers the {@code @Provider} classes of the application (each with a no-argument
   *     constructor)
   * @return the running server
   * @throws Exception if the resource cannot be scanned or the server cannot start
   */
  static QuarkusRestTestServer start(
      Object resource, List<Object> providerInstances, Class<?>... providers) throws Exception {
    return start(resource, providerInstances, null, providers);
  }

  /**
   * Deploys {@code resource} with providers that are already built, runs every request inside the
   * request context {@code requestScope} activates, and starts the HTTP server on a free port.
   *
   * @param resource the resource instance that serves the requests
   * @param providerInstances the {@code @Provider} instances of the application, each serving every
   *     request (a request filter built with its collaborators)
   * @param requestScope activates a request's CDI request context on each thread the request runs
   *     on; {@code null} for none
   * @param providers the {@code @Provider} classes of the application (each with a no-argument
   *     constructor)
   * @return the running server
   * @throws Exception if the resource cannot be scanned or the server cannot start
   */
  static QuarkusRestTestServer start(
      Object resource,
      List<Object> providerInstances,
      ThreadSetupAction requestScope,
      Class<?>... providers)
      throws Exception {
    Map<String, Object> instances = new HashMap<>();
    instances.put(classOf(resource).getName(), resource);
    providerInstances.forEach(provider -> instances.put(classOf(provider).getName(), provider));
    List<Class<?>> indexed = new ArrayList<>(List.of(providers));
    instances.values().forEach(instance -> indexed.add(classOf(instance)));
    ResteasyReactiveDeploymentManager.ScanStep scan =
        ResteasyReactiveDeploymentManager.start(Index.of(indexed.toArray(Class<?>[]::new)));
    // The scanner Quarkus registers for reactive return types; it is what serves a Multi.
    scan.addMethodScanner(new AsyncReturnTypeScanner());
    scan.addFeatureScanner(QuarkusRestTestServer::exceptionMapperMethods);
    ResteasyReactiveDeploymentManager.ScanResult scanned = scan.scan();
    GeneratedClasses generated = new GeneratedClasses(scanned.getGeneratedClasses());
    ResteasyReactiveDeploymentManager.PreparedApplication prepared =
        scanned.prepare(
            generated,
            className -> {
              if (instances.containsKey(className)) {
                return existingInstance(instances.get(className));
              }
              return generated.holds(className)
                  ? existingInstance(generated.create(className, instances))
                  : ReflectiveContextInjectedBeanFactory.STRING_FACTORY.apply(className);
            });
    prepared.addScannedSerializers();
    prepared.addBuiltinSerializers();

    // What a Quarkus application installs at startup: a thread may block unless it is an event
    // loop.
    BlockingOperationSupport.setIoThreadDetector(() -> !Context.isOnEventLoopThread());
    ExecutorService workers =
        Executors.newThreadPerTaskExecutor(
            Thread.ofVirtual().name(WORKER_THREAD_PREFIX, 0).factory());
    Vertx vertx = Vertx.vertx();
    try {
      ResteasyReactiveDeploymentManager.RunnableApplication application =
          prepared.createApplication(
              new RequestLimits(),
              requestScope == null
                  ? new VertxRequestContextFactory()
                  : requestContexts(requestScope),
              workers);
      Router router = Router.router(vertx);
      router
          .route()
          .handler(new ResteasyReactiveVertxHandler(_ -> {}, application.getInitialHandler()));
      HttpServer server =
          vertx
              .createHttpServer()
              .requestHandler(router)
              // localhost, which the tests call, not the wildcard address: see LoopbackBinding.
              // The JDK resolves the name, as it does for the clients.
              .listen(0, InetAddress.getByName("localhost").getHostAddress())
              .toCompletionStage()
              .toCompletableFuture()
              .get(10, TimeUnit.SECONDS);
      return new QuarkusRestTestServer(vertx, workers, application, server.actualPort());
    } catch (Exception e) {
      vertx.close();
      workers.shutdownNow();
      throw e;
    }
  }

  /**
   * The request contexts of Quarkus REST on Vert.x, each running its request inside the CDI request
   * context {@code requestScope} activates instead of the deployment's, which activates none. A
   * proxy over Quarkus REST's own factory that replaces that one argument: the other parameters of
   * the factory method differ between Quarkus 3 and Quarkus 4, and the tests run on both.
   */
  private static RequestContextFactory requestContexts(ThreadSetupAction requestScope) {
    RequestContextFactory contexts = new VertxRequestContextFactory();
    return (RequestContextFactory)
        Proxy.newProxyInstance(
            QuarkusRestTestServer.class.getClassLoader(),
            new Class<?>[] {RequestContextFactory.class},
            (_, method, arguments) -> {
              Object[] forwarded = arguments == null ? new Object[0] : arguments.clone();
              Class<?>[] types = method.getParameterTypes();
              for (int i = 0; i < types.length; i++) {
                if (types[i] == ThreadSetupAction.class) {
                  forwarded[i] = requestScope;
                }
              }
              try {
                return method.invoke(contexts, forwarded);
              } catch (InvocationTargetException e) {
                throw e.getCause();
              }
            });
  }

  /**
   * The limits Quarkus REST holds a request to. {@code fileSizeThreshold} and {@code
   * maxMultipartFileSize} implement methods that only Quarkus 4 declares, so they carry no
   * {@code @Override}: the class compiles and runs on Quarkus 3 and Quarkus 4 alike.
   */
  private static final class RequestLimits
      implements RuntimeConfiguration,
          RuntimeConfiguration.Body,
          RuntimeConfiguration.Body.MultiPart,
          RuntimeConfiguration.Limits {

    @Override
    public Duration readTimeout() {
      return Duration.ofMinutes(1);
    }

    @Override
    public RuntimeConfiguration.Body body() {
      return this;
    }

    @Override
    public RuntimeConfiguration.Limits limits() {
      return this;
    }

    @Override
    public boolean deleteUploadedFilesOnEnd() {
      return true;
    }

    @Override
    public String uploadsDirectory() {
      return System.getProperty("java.io.tmpdir");
    }

    @Override
    public Charset defaultCharset() {
      return StandardCharsets.UTF_8;
    }

    @Override
    public RuntimeConfiguration.Body.MultiPart multiPart() {
      return this;
    }

    @Override
    public List<String> fileContentTypes() {
      return List.of();
    }

    public long fileSizeThreshold() {
      return 0;
    }

    @Override
    public OptionalLong maxBodySize() {
      return OptionalLong.empty();
    }

    @Override
    public long maxFormAttributeSize() {
      return 2048;
    }

    @Override
    public int maxParameters() {
      return 1000;
    }

    @Override
    public int maxMultipartPartHeaderSize() {
      return 8192;
    }

    @Override
    public int maxMultipartHeaderCount() {
      return 128;
    }

    public OptionalLong maxMultipartFileSize() {
      return OptionalLong.empty();
    }
  }

  /**
   * The class Quarkus REST scans for an instance: its own, or the bean class of an Arc client proxy
   * (a subclass that carries none of the JAX-RS annotations), which then serves the requests the
   * way a Quarkus application's normal-scoped resource does.
   */
  private static Class<?> classOf(Object instance) {
    return instance instanceof io.quarkus.arc.ClientProxy
        ? instance.getClass().getSuperclass()
        : instance.getClass();
  }

  /** The port the server listens on. */
  int port() {
    return port;
  }

  @Override
  public void close() throws Exception {
    try {
      vertx.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
    } finally {
      application.close();
      workers.shutdownNow();
    }
  }

  /**
   * Generates and adds the mapper of each {@code @ServerExceptionMapper} method the way the Quarkus
   * build does: the priority is set before the mapper is added, because adding it compares it with
   * the other mapper of its exception type. The library's own {@code ServerExceptionMappingFeature}
   * sets it afterwards, so the default priority would decide.
   */
  private static FeatureScanner.FeatureScanResult exceptionMapperMethods(
      IndexView index, ScannedApplication application) {
    GeneratedClassOutput output = new GeneratedClassOutput();
    for (AnnotationInstance annotation :
        index.getAnnotations(DotName.createSimple(ServerExceptionMapper.class))) {
      ServerExceptionMapperGenerator.generateGlobalMapper(
              annotation.target().asMethod(), output, Set.of(), Set.of(), _ -> false)
          .forEach(
              (exceptionType, mapperClass) -> {
                ResourceExceptionMapper<Throwable> mapper = new ResourceExceptionMapper<>();
                mapper.setClassName(mapperClass);
                if (annotation.value("priority") != null) {
                  mapper.setPriority(annotation.value("priority").asInt());
                }
                application.getExceptionMappers().addExceptionMapper(exceptionType, mapper);
              });
    }
    return new FeatureScanner.FeatureScanResult(output.getOutput());
  }

  /**
   * The classes Quarkus REST generates while it scans: the exception mapper around each
   * {@code @ServerExceptionMapper} method, built with the instance the method is called on.
   */
  private static final class GeneratedClasses extends ClassLoader {

    private final Map<String, byte[]> classes = new HashMap<>();

    GeneratedClasses(List<GeneratedClass> generated) {
      super(QuarkusRestTestServer.class.getClassLoader());
      generated.forEach(c -> classes.put(c.getName(), c.getData()));
    }

    boolean holds(String className) {
      return classes.containsKey(className);
    }

    Object create(String className, Map<String, Object> instances) {
      try {
        for (Constructor<?> constructor : loadClass(className).getConstructors()) {
          if (constructor.getParameterCount() == 1) {
            return constructor.newInstance(
                instances.get(constructor.getParameterTypes()[0].getName()));
          }
        }
      } catch (ReflectiveOperationException e) {
        throw new IllegalStateException(e);
      }
      throw new IllegalStateException(className + " has no constructor that takes its delegate");
    }

    @Override
    protected Class<?> findClass(String name) throws ClassNotFoundException {
      byte[] data = classes.get(name);
      if (data == null) {
        throw new ClassNotFoundException(name);
      }
      return defineClass(name, data, 0, data.length);
    }
  }

  /**
   * The {@link Providers} of the deployment that serves the current request: the bean the Quarkus
   * REST extension produces in a Quarkus application.
   */
  static class CurrentProviders implements Providers {

    private static Providers current() {
      return CurrentRequestManager.get().getProviders();
    }

    @Override
    public <T> MessageBodyReader<T> getMessageBodyReader(
        Class<T> type, Type genericType, Annotation[] annotations, MediaType mediaType) {
      return current().getMessageBodyReader(type, genericType, annotations, mediaType);
    }

    @Override
    public <T> MessageBodyWriter<T> getMessageBodyWriter(
        Class<T> type, Type genericType, Annotation[] annotations, MediaType mediaType) {
      return current().getMessageBodyWriter(type, genericType, annotations, mediaType);
    }

    @Override
    public <T extends Throwable> ExceptionMapper<T> getExceptionMapper(Class<T> type) {
      return current().getExceptionMapper(type);
    }

    @Override
    public <T> ContextResolver<T> getContextResolver(Class<T> contextType, MediaType mediaType) {
      return current().getContextResolver(contextType, mediaType);
    }
  }

  private static BeanFactory<Object> existingInstance(Object instance) {
    return () ->
        new BeanFactory.BeanInstance<>() {
          @Override
          public Object getInstance() {
            return instance;
          }

          @Override
          public void close() {
            // the test owns the instance
          }
        };
  }
}
