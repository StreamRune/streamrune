description = "StreamRune Outbox adapter for RabbitMQ."

dependencies {
    api(project(":streamrune-core"))
    // api: the builder takes the caller's Channel, so an application compiles against amqp-client
    // (Maven compile scope).
    api(libs.rabbitmq.client)
    testImplementation(libs.mockito.core)
    testImplementation(libs.testcontainers.rabbitmq)
    testImplementation(libs.testcontainers.junit)
}
