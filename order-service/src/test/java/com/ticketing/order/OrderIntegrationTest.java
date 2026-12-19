package com.ticketing.order;

import static org.assertj.core.api.Assertions.assertThat;

import io.micrometer.core.instrument.MeterRegistry;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.*;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.core.env.Environment;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import tools.jackson.databind.json.JsonMapper;

/**
 * Teste de integração do order-service com Postgres e Kafka reais em containers.
 * Cobre a criação do pedido (POST /orders -> banco -> Kafka) e o consumo das respostas do
 * ticket-service, que aqui são simuladas publicando as mensagens direto nos tópicos.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "app.kafka.retry.initial-interval=50",
        "app.kafka.retry.max-interval=200"
})
@Testcontainers
class OrderIntegrationTest {

    private static final String PAYMENTS_APPROVED = "payments.approved";
    private static final String PAYMENTS_DECLINED = "payments.declined";
    private static final String TICKETS_FAILED = "tickets.reservation-failed";
    private static final String TICKETS_EXPIRED = "tickets.reservation-expired";

    @Container
    @ServiceConnection
    static PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:16");

    @Container
    @ServiceConnection
    static KafkaContainer kafka = new KafkaContainer("apache/kafka:3.8.0");

    private static KafkaProducer<String, String> producer;

    @Autowired
    Environment environment;

    @Autowired
    OrderRepository orderRepository;

    @Autowired
    OutboxEventRepository outboxRepository;

    @Autowired
    OutboxCleaner outboxCleaner;

    @Autowired
    MeterRegistry meterRegistry;

    private final HttpClient http = HttpClient.newHttpClient();
    private final JsonMapper json = JsonMapper.builder().build();

    @BeforeAll
    static void setUpKafka() throws Exception {
        // Cria os tópicos (1 partição cada) antes de a aplicação subir. Com uma só partição, a
        // ordem das mensagens de um tópico é garantida, o que os testes abaixo aproveitam.
        try (AdminClient admin = AdminClient.create(
                Map.<String, Object>of("bootstrap.servers", kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(
                    new NewTopic(OrderEventPublisher.ORDERS_CREATED_TOPIC, 1, (short) 1),
                    new NewTopic(PAYMENTS_APPROVED, 1, (short) 1),
                    new NewTopic(PAYMENTS_DECLINED, 1, (short) 1),
                    new NewTopic(TICKETS_FAILED, 1, (short) 1),
                    new NewTopic(TICKETS_EXPIRED, 1, (short) 1),
                    new NewTopic(PAYMENTS_APPROVED + ".DLT", 1, (short) 1))).all().get();
        }

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producer = new KafkaProducer<>(props);
    }

    @AfterAll
    static void tearDownKafka() {
        if (producer != null) {
            producer.close();
        }
    }

    // ------------------------------------------------------------ criação do pedido

    @Test
    void postOrder_returns202_savesPendingOrder_andPublishesOrderCreated() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID showId = UUID.randomUUID();

        HttpResponse<String> response = post(orderJson(userId, showId, 2));

        assertThat(response.statusCode()).isEqualTo(202);
        Map<?, ?> body = json.readValue(response.body(), Map.class);
        assertThat(body.get("status")).isEqualTo("PENDING");
        UUID orderId = UUID.fromString((String) body.get("orderId"));

        // O pedido foi gravado no banco como PENDING
        Order saved = orderRepository.findById(orderId).orElseThrow();
        assertThat(saved.getStatus()).isEqualTo(OrderStatus.PENDING);
        assertThat(saved.getQuantity()).isEqualTo(2);
        assertThat(saved.getShowId()).isEqualTo(showId);

        // O evento chegou ao tópico, com o showId como chave
        ConsumerRecord<String, String> record = awaitRecordFor(orderId);
        assertThat(record.key()).isEqualTo(showId.toString());

        Map<?, ?> event = json.readValue(record.value(), Map.class);
        assertThat(event.get("orderId")).isEqualTo(orderId.toString());
        assertThat(event.get("userId")).isEqualTo(userId.toString());
        assertThat(event.get("showId")).isEqualTo(showId.toString());
        assertThat(event.get("quantity")).isEqualTo(2);
        assertThat(event.get("messageId")).isNotNull();
        assertThat(event.get("occurredAt")).isNotNull();
    }

    // ----------------------------------------------------------- erros da API (RFC 9457)

    @Test
    void postOrder_withInvalidQuantity_returns400WithFieldErrors() throws Exception {
        HttpResponse<String> response = post(orderJson(UUID.randomUUID(), UUID.randomUUID(), 0));

        assertThat(response.statusCode()).isEqualTo(400);
        assertProblemJson(response);
        Map<?, ?> problem = json.readValue(response.body(), Map.class);
        assertThat(problem.get("status")).isEqualTo(400);
        assertThat(problem.get("title")).isEqualTo("Requisição inválida");

        List<?> errors = (List<?>) problem.get("errors");
        assertThat(errors).hasSize(1);
        Map<?, ?> error = (Map<?, ?>) errors.get(0);
        assertThat(error.get("field")).isEqualTo("quantity");
        assertThat(error.get("message")).isEqualTo("deve ser no mínimo 1");
    }

    @Test
    void postOrder_withMissingFields_listsEveryInvalidField() throws Exception {
        HttpResponse<String> response = post("{\"quantity\":2}");

        assertThat(response.statusCode()).isEqualTo(400);
        assertProblemJson(response);

        Map<?, ?> problem = json.readValue(response.body(), Map.class);
        List<?> errors = (List<?>) problem.get("errors");

        assertThat(errors.stream()
                .map(e -> (String) ((Map<?, ?>) e).get("field"))
                .toList())
                .containsExactlyInAnyOrder("userId", "showId");
    }

    @Test
    void postOrder_withMalformedJson_returns400ProblemDetails() throws Exception {
        HttpResponse<String> response = post("{isto nao e json");

        assertThat(response.statusCode()).isEqualTo(400);
        assertProblemJson(response);
        Map<?, ?> problem = json.readValue(response.body(), Map.class);
        assertThat(problem.get("title")).isEqualTo("Requisição inválida");
    }

    @Test
    void getOrder_withInvalidUuid_returns400ProblemDetails() throws Exception {
        HttpResponse<String> response = get("/orders/nao-e-um-uuid");

        assertThat(response.statusCode()).isEqualTo(400);
        assertProblemJson(response);
        Map<?, ?> problem = json.readValue(response.body(), Map.class);
        assertThat(problem.get("title")).isEqualTo("Parâmetro inválido");
    }

    @Test
    void getOrder_unknownId_returns404ProblemDetails() throws Exception {
        UUID id = UUID.randomUUID();

        HttpResponse<String> response = get("/orders/" + id);

        assertThat(response.statusCode()).isEqualTo(404);
        assertProblemJson(response);
        Map<?, ?> problem = json.readValue(response.body(), Map.class);
        assertThat(problem.get("status")).isEqualTo(404);
        assertThat(problem.get("title")).isEqualTo("Pedido não encontrado");
        assertThat((String) problem.get("detail")).contains(id.toString());
    }

    // ------------------------------------------ resultados da saga (pagamento e estoque)

    @Test
    void paymentApproved_confirmsPendingOrder() throws Exception {
        UUID orderId = createOrder();

        sendPaymentApproved(orderId);

        awaitStatus(orderId, OrderStatus.CONFIRMED);
    }

    @Test
    void paymentDeclined_cancelsPendingOrder() throws Exception {
        UUID orderId = createOrder();

        sendPaymentDeclined(orderId);

        awaitStatus(orderId, OrderStatus.CANCELLED);
    }

    @Test
    void ticketsReservationFailed_cancelsPendingOrder() throws Exception {
        UUID orderId = createOrder();

        sendFailed(orderId);

        awaitStatus(orderId, OrderStatus.CANCELLED);
    }

    @Test
    void reservationExpired_cancelsPendingOrder() throws Exception {
        UUID orderId = createOrder();

        sendReservationExpired(orderId);

        awaitStatus(orderId, OrderStatus.CANCELLED);
    }

    @Test
    void reservationExpired_forAConfirmedOrder_isIgnored() throws Exception {
        UUID confirmed = createOrder();
        sendPaymentApproved(confirmed);
        awaitStatus(confirmed, OrderStatus.CONFIRMED);

        // Aviso de expiração para um pedido já confirmado
        sendReservationExpired(confirmed);

        // O tópico tem uma partição, então, quando este pedido for cancelado, o aviso anterior
        // já foi processado
        UUID sentinel = createOrder();
        sendReservationExpired(sentinel);
        awaitStatus(sentinel, OrderStatus.CANCELLED);

        assertThat(statusOf(confirmed)).isEqualTo(OrderStatus.CONFIRMED);
    }

    @Test
    void replyForAnAlreadyFinalOrder_isIgnored() throws Exception {
        UUID confirmed = createOrder();
        sendPaymentApproved(confirmed);
        awaitStatus(confirmed, OrderStatus.CONFIRMED);

        // Resposta contraditória para um pedido já confirmado
        sendPaymentDeclined(confirmed);

        // O tópico tem uma partição, então, quando este pedido for cancelado, a mensagem
        // contraditória anterior já foi processada
        UUID sentinel = createOrder();
        sendPaymentDeclined(sentinel);
        awaitStatus(sentinel, OrderStatus.CANCELLED);

        assertThat(statusOf(confirmed)).isEqualTo(OrderStatus.CONFIRMED);
    }

    @Test
    void replyForUnknownOrder_doesNotStopTheConsumer() throws Exception {
        sendPaymentDeclined(UUID.randomUUID());

        UUID orderId = createOrder();
        sendPaymentDeclined(orderId);

        awaitStatus(orderId, OrderStatus.CANCELLED);
    }

    @Test
    void invalidReplyMessage_goesToDeadLetterTopic_andConsumerKeepsWorking() throws Exception {
        String garbage = "payload-invalido-" + UUID.randomUUID();

        producer.send(new ProducerRecord<>(PAYMENTS_APPROVED, "chave", garbage)).get();

        ConsumerRecord<String, String> dead = awaitDeadLetter(PAYMENTS_APPROVED + ".DLT", garbage);
        assertThat(dead.value()).isEqualTo(garbage);

        // O consumer continua funcionando depois da mensagem inválida
        UUID orderId = createOrder();
        sendPaymentApproved(orderId);
        awaitStatus(orderId, OrderStatus.CONFIRMED);
    }

    /** Espera, por até 20 s, uma mensagem da dead letter topic cujo valor contenha o texto indicado. */
    private ConsumerRecord<String, String> awaitDeadLetter(String dltTopic, String marker) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(dltTopic));
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (System.nanoTime() < deadline) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                    if (record.value() != null && record.value().contains(marker)) {
                        return record;
                    }
                }
            }
        }
        throw new AssertionError("Nenhuma mensagem com '" + marker + "' chegou à " + dltTopic);
    }

    // -------------------------------------------------------------------- outbox

    @Test
    void orderCreated_goesThroughTheOutbox_andIsPublishedByTheRelay() throws Exception {
        UUID orderId = createOrder();

        // O evento foi gravado no outbox junto com o pedido e o relay o marcou como publicado
        awaitOutboxPublished(orderId);
        List<OutboxEvent> events = outboxRepository.findByAggregateId(orderId);
        assertThat(events).hasSize(1);
        assertThat(events.get(0).getTopic()).isEqualTo(OrderEventPublisher.ORDERS_CREATED_TOPIC);

        // E chegou ao Kafka exatamente como estava gravado
        ConsumerRecord<String, String> record = awaitRecordFor(orderId);
        assertThat(record.value()).isEqualTo(events.get(0).getPayload());
    }

    @Test
    void orderIsAccepted_whenKafkaIsDown_andEventIsPublishedWhenItComesBack() throws Exception {
        UUID orderId;
        kafka.getDockerClient().pauseContainerCmd(kafka.getContainerId()).exec();
        try {
            // Com o Kafka fora do ar o pedido continua sendo aceito, porque só grava no banco
            orderId = createOrder();

            // Dá tempo ao relay de tentar e falhar: o evento segue pendente, sem se perder
            Thread.sleep(2000);
            List<OutboxEvent> pending = outboxRepository.findByAggregateId(orderId);
            assertThat(pending).hasSize(1);
            assertThat(pending.get(0).getPublishedAt()).isNull();

            // A limpeza nunca remove eventos pendentes, mesmo com um corte no futuro
            outboxCleaner.deleteOlderThan(Instant.now().plus(Duration.ofDays(1)));
            assertThat(outboxRepository.findByAggregateId(orderId)).hasSize(1);

            // O backlog aparece na métrica
            assertThat(meterRegistry.get("outbox.pending").gauge().value()).isGreaterThanOrEqualTo(1.0);
        } finally {
            kafka.getDockerClient().unpauseContainerCmd(kafka.getContainerId()).exec();
        }

        // Quando o Kafka volta, o relay publica o evento
        awaitOutboxPublished(orderId);
        awaitRecordFor(orderId);
    }

    @Test
    void outboxCleaner_removesOnlyOldPublishedEvents() throws Exception {
        UUID orderId = createOrder();
        awaitOutboxPublished(orderId);

        // Com o corte da retenção padrão (7 dias atrás), um evento recém-publicado fica
        outboxCleaner.deleteOlderThan(Instant.now().minus(Duration.ofDays(7)));
        assertThat(outboxRepository.findByAggregateId(orderId)).hasSize(1);

        // Com um corte no futuro, o evento publicado passa a ser considerado antigo e é removido
        outboxCleaner.deleteOlderThan(Instant.now().plus(Duration.ofMinutes(1)));
        assertThat(outboxRepository.findByAggregateId(orderId)).isEmpty();
    }

    private HttpResponse<String> get(String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl() + path)).GET().build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static void assertProblemJson(HttpResponse<String> response) {
        Optional<String> contentType = response.headers().firstValue("Content-Type");

        assertThat(contentType)
                .hasValueSatisfying(value ->
                        assertThat(value).contains("application/problem+json"));
    }

    /** Espera, por até 30 s, todos os eventos do pedido estarem marcados como publicados. */
    private void awaitOutboxPublished(UUID orderId) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < deadline) {
            List<OutboxEvent> events = outboxRepository.findByAggregateId(orderId);
            if (!events.isEmpty() && events.stream().allMatch(e -> e.getPublishedAt() != null)) {
                return;
            }
            Thread.sleep(200);
        }
        throw new AssertionError("O outbox do pedido " + orderId + " não foi publicado a tempo");
    }

    // ---------------------------------------------------------------- helpers

    private String baseUrl() {
        return "http://localhost:" + environment.getProperty("local.server.port");
    }

    private HttpResponse<String> post(String body) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl() + "/orders"))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static String orderJson(UUID userId, UUID showId, int quantity) {
        return """
                {"userId":"%s","showId":"%s","quantity":%d}
                """.formatted(userId, showId, quantity);
    }

    private UUID createOrder() throws Exception {
        HttpResponse<String> response = post(orderJson(UUID.randomUUID(), UUID.randomUUID(), 1));
        assertThat(response.statusCode()).isEqualTo(202);
        Map<?, ?> body = json.readValue(response.body(), Map.class);
        return UUID.fromString((String) body.get("orderId"));
    }

    private void sendPaymentApproved(UUID orderId) throws Exception {
        String value = """
                {"messageId":"%s","occurredAt":"%s","orderId":"%s","showId":"%s","quantity":1}
                """.formatted(UUID.randomUUID(), Instant.now(), orderId, UUID.randomUUID());
        producer.send(new ProducerRecord<>(PAYMENTS_APPROVED, orderId.toString(), value)).get();
    }

    private void sendPaymentDeclined(UUID orderId) throws Exception {
        String value = """
                {"messageId":"%s","occurredAt":"%s","orderId":"%s","showId":"%s","quantity":1,"reason":"LIMIT_EXCEEDED"}
                """.formatted(UUID.randomUUID(), Instant.now(), orderId, UUID.randomUUID());
        producer.send(new ProducerRecord<>(PAYMENTS_DECLINED, orderId.toString(), value)).get();
    }

    private void sendReservationExpired(UUID orderId) throws Exception {
        String value = """
                {"messageId":"%s","occurredAt":"%s","orderId":"%s","showId":"%s","quantity":1}
                """.formatted(UUID.randomUUID(), Instant.now(), orderId, UUID.randomUUID());
        producer.send(new ProducerRecord<>(TICKETS_EXPIRED, orderId.toString(), value)).get();
    }

    private void sendFailed(UUID orderId) throws Exception {
        String value = """
                {"messageId":"%s","occurredAt":"%s","orderId":"%s","showId":"%s","reason":"OUT_OF_STOCK"}
                """.formatted(UUID.randomUUID(), Instant.now(), orderId, UUID.randomUUID());
        producer.send(new ProducerRecord<>(TICKETS_FAILED, orderId.toString(), value)).get();
    }

    private OrderStatus statusOf(UUID orderId) {
        return orderRepository.findById(orderId).orElseThrow().getStatus();
    }

    /** Espera, por até 20 s, o pedido chegar ao estado esperado. */
    private void awaitStatus(UUID orderId, OrderStatus expected) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        OrderStatus current = null;
        while (System.nanoTime() < deadline) {
            current = orderRepository.findById(orderId).map(Order::getStatus).orElse(null);
            if (current == expected) {
                return;
            }
            Thread.sleep(200);
        }
        throw new AssertionError("Pedido " + orderId + " deveria estar " + expected + ", mas está " + current);
    }

    /** Lê o tópico orders.created desde o início até achar a mensagem do pedido (máx. 20 s). */
    private ConsumerRecord<String, String> awaitRecordFor(UUID orderId) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(OrderEventPublisher.ORDERS_CREATED_TOPIC));
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (System.nanoTime() < deadline) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                    if (record.value().contains(orderId.toString())) {
                        return record;
                    }
                }
            }
        }
        throw new AssertionError("OrderCreated não chegou ao tópico para orderId=" + orderId);
    }
}
