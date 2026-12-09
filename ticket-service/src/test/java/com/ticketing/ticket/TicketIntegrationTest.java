package com.ticketing.ticket;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.core.env.Environment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import tools.jackson.databind.json.JsonMapper;

/**
 * Publica OrderCreated direto no Kafka (como o order-service faria) e verifica a resposta
 * do ticket-service e o estoque no banco, com Postgres e Kafka reais em containers.
 * Cobre também a idempotência, o retry com backoff e o envio para a dead letter topic.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        // Backoff curto para os testes de retry não demorarem (50 ms, 100 ms, 200 ms, 200 ms)
        "app.kafka.retry.initial-interval=50",
        "app.kafka.retry.max-interval=200"
})
@Testcontainers
class TicketIntegrationTest {

    private static final String ORDERS_CREATED = "orders.created";
    private static final String ORDERS_CREATED_DLT = "orders.created.DLT";
    private static final String TICKETS_RESERVED = "tickets.reserved";
    private static final String TICKETS_FAILED = "tickets.reservation-failed";

    @Container
    @ServiceConnection
    static PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:16");

    @Container
    @ServiceConnection
    static KafkaContainer kafka = new KafkaContainer("apache/kafka:3.8.0");

    private static KafkaProducer<String, String> producer;

    @Autowired
    ShowRepository showRepository;

    @Autowired
    Environment environment;

    private final HttpClient http = HttpClient.newHttpClient();

    // Spy para simular falhas ao publicar a resposta; é reiniciado depois de cada teste
    @MockitoSpyBean
    TicketEventPublisher publisher;

    private final JsonMapper json = JsonMapper.builder().build();

    private record Reply(String topic, Map<?, ?> body) {
    }

    @BeforeAll
    static void setUpKafka() throws Exception {
        // Cria os tópicos antes de a aplicação subir, para o consumer já encontrá-los
        try (AdminClient admin = AdminClient.create(
                Map.<String, Object>of("bootstrap.servers", kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(
                    new NewTopic(ORDERS_CREATED, 1, (short) 1),
                    new NewTopic(ORDERS_CREATED_DLT, 1, (short) 1),
                    new NewTopic(TICKETS_RESERVED, 1, (short) 1),
                    new NewTopic(TICKETS_FAILED, 1, (short) 1))).all().get();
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

    // ------------------------------------------------------------------ reserva

    @Test
    void orderCreated_withStock_reservesTicketsAndPublishesTicketsReserved() throws Exception {
        Show show = showRepository.save(new Show("Show A", 10));
        UUID orderId = UUID.randomUUID();

        sendOrderCreated(orderId, show.getId(), 2);

        Reply reply = awaitReplies(Set.of(orderId)).get(orderId);
        assertThat(reply.topic()).isEqualTo(TICKETS_RESERVED);
        assertThat(reply.body().get("orderId")).isEqualTo(orderId.toString());
        assertThat(reply.body().get("quantity")).isEqualTo(2);

        assertThat(availableOf(show)).isEqualTo(8);
    }

    @Test
    void orderCreated_withoutEnoughStock_publishesFailureAndKeepsStock() throws Exception {
        Show show = showRepository.save(new Show("Show B", 1));
        UUID orderId = UUID.randomUUID();

        sendOrderCreated(orderId, show.getId(), 2);

        Reply reply = awaitReplies(Set.of(orderId)).get(orderId);
        assertThat(reply.topic()).isEqualTo(TICKETS_FAILED);
        assertThat(reply.body().get("reason")).isEqualTo("OUT_OF_STOCK");

        assertThat(availableOf(show)).isEqualTo(1);
    }

    @Test
    void orderCreated_forUnknownShow_publishesShowNotFound() throws Exception {
        UUID orderId = UUID.randomUUID();

        sendOrderCreated(orderId, UUID.randomUUID(), 1);

        Reply reply = awaitReplies(Set.of(orderId)).get(orderId);
        assertThat(reply.topic()).isEqualTo(TICKETS_FAILED);
        assertThat(reply.body().get("reason")).isEqualTo("SHOW_NOT_FOUND");
    }

    @Test
    void manyOrdersForLimitedStock_neverOversell() throws Exception {
        Show show = showRepository.save(new Show("Show C", 5));
        Set<UUID> orderIds = new HashSet<>();
        for (int i = 0; i < 20; i++) {
            UUID orderId = UUID.randomUUID();
            orderIds.add(orderId);
            sendOrderCreated(orderId, show.getId(), 1);
        }

        Map<UUID, Reply> replies = awaitReplies(orderIds);

        long reserved = replies.values().stream().filter(r -> r.topic().equals(TICKETS_RESERVED)).count();
        long failed = replies.values().stream().filter(r -> r.topic().equals(TICKETS_FAILED)).count();
        assertThat(reserved).isEqualTo(5);
        assertThat(failed).isEqualTo(15);
        assertThat(availableOf(show)).isZero();
    }

    // ------------------------------------------------------------- idempotência

    @Test
    void sameMessageDeliveredTwice_reservesOnlyOnce_andRepeatsTheReply() throws Exception {
        Show show = showRepository.save(new Show("Show D", 10));
        UUID orderId = UUID.randomUUID();
        UUID messageId = UUID.randomUUID();

        // A mesma mensagem (mesmo messageId) entregue duas vezes, como numa reentrega do Kafka
        sendOrderCreated(messageId, orderId, show.getId(), 2);
        sendOrderCreated(messageId, orderId, show.getId(), 2);

        // A resposta é repetida, com o mesmo resultado da primeira
        List<Reply> replies = awaitRepliesFor(orderId, 2);
        assertThat(replies).allSatisfy(reply -> assertThat(reply.topic()).isEqualTo(TICKETS_RESERVED));

        // Mas o estoque caiu só uma vez: 10 - 2 = 8 (e não 6)
        assertThat(availableOf(show)).isEqualTo(8);
    }

    // ------------------------------------------------------- retry e dead letter topic

    @Test
    void transientFailureWhilePublishing_isRetried_andStockIsReservedOnlyOnce() throws Exception {
        // As duas primeiras tentativas de publicar a resposta falham; a terceira funciona
        doThrow(new IllegalStateException("falha simulada 1"))
                .doThrow(new IllegalStateException("falha simulada 2"))
                .doCallRealMethod()
                .when(publisher).publishReserved(any(TicketsReserved.class));

        Show show = showRepository.save(new Show("Show E", 10));
        UUID orderId = UUID.randomUUID();

        sendOrderCreated(orderId, show.getId(), 2);

        // Depois dos retries a resposta chega. Como a reserva já tinha sido gravada na primeira
        // tentativa, as seguintes encontram o messageId e só reenviam o resultado.
        Reply reply = awaitReplies(Set.of(orderId)).get(orderId);
        assertThat(reply.topic()).isEqualTo(TICKETS_RESERVED);
        assertThat(availableOf(show)).isEqualTo(8);
    }

    @Test
    void persistentFailure_exhaustsRetries_andMessageGoesToDeadLetterTopic() throws Exception {
        doThrow(new IllegalStateException("falha permanente simulada"))
                .when(publisher).publishReserved(any(TicketsReserved.class));

        Show show = showRepository.save(new Show("Show F", 10));
        UUID orderId = UUID.randomUUID();

        sendOrderCreated(orderId, show.getId(), 2);

        ConsumerRecord<String, String> dead = awaitDeadLetter(ORDERS_CREATED_DLT, orderId.toString());
        assertThat(headerValue(dead, KafkaHeaders.DLT_ORIGINAL_TOPIC)).isEqualTo(ORDERS_CREATED);
        assertThat(headerValue(dead, KafkaHeaders.DLT_EXCEPTION_MESSAGE)).contains("falha permanente simulada");

        // A reserva foi gravada na primeira tentativa. Reprocessar a mensagem da DLT é seguro,
        // porque o consumer é idempotente: ele só reenviaria a resposta.
        assertThat(availableOf(show)).isEqualTo(8);
    }

    @Test
    void invalidJson_goesStraightToDeadLetterTopic_withTheOriginalBytes() throws Exception {
        String garbage = "isto-nao-e-json-" + UUID.randomUUID();

        producer.send(new ProducerRecord<>(ORDERS_CREATED, "chave", garbage)).get();

        ConsumerRecord<String, String> dead = awaitDeadLetter(ORDERS_CREATED_DLT, garbage);
        assertThat(dead.value()).isEqualTo(garbage);
        assertThat(headerValue(dead, KafkaHeaders.DLT_ORIGINAL_TOPIC)).isEqualTo(ORDERS_CREATED);

        // O consumer continua funcionando depois da mensagem inválida
        Show show = showRepository.save(new Show("Show G", 10));
        UUID orderId = UUID.randomUUID();
        sendOrderCreated(orderId, show.getId(), 1);
        assertThat(awaitReplies(Set.of(orderId)).get(orderId).topic()).isEqualTo(TICKETS_RESERVED);
    }

    @Test
    void invalidQuantity_goesToDeadLetterTopic_andStockIsNotChanged() throws Exception {
        Show show = showRepository.save(new Show("Show H", 10));
        UUID orderId = UUID.randomUUID();

        // Quantidade negativa: sem a validação, o estoque AUMENTARIA
        sendOrderCreated(orderId, show.getId(), -3);

        ConsumerRecord<String, String> dead = awaitDeadLetter(ORDERS_CREATED_DLT, orderId.toString());
        assertThat(headerValue(dead, KafkaHeaders.DLT_ORIGINAL_TOPIC)).isEqualTo(ORDERS_CREATED);
        assertThat(availableOf(show)).isEqualTo(10);
    }

    // ------------------------------------------------------ API de shows e erros (RFC 9457)

    @Test
    void postShow_createsShow_andItCanBeRead() throws Exception {
        HttpResponse<String> created = post("/shows", "{\"name\":\"Show X\",\"capacity\":5}");

        assertThat(created.statusCode()).isEqualTo(201);
        Map<?, ?> body = json.readValue(created.body(), Map.class);
        String id = (String) body.get("id");
        assertThat(body.get("capacity")).isEqualTo(5);
        assertThat(body.get("available")).isEqualTo(5);
        assertThat(created.headers().firstValue("Location")).hasValue("/shows/" + id);

        HttpResponse<String> read = get("/shows/" + id);
        assertThat(read.statusCode()).isEqualTo(200);
        assertThat(json.readValue(read.body(), Map.class).get("available")).isEqualTo(5);
    }

    @Test
    void postShow_withInvalidBody_returns400ListingEveryInvalidField() throws Exception {
        HttpResponse<String> response = post("/shows", "{\"name\":\"  \",\"capacity\":0}");

        assertThat(response.statusCode()).isEqualTo(400);
        assertProblemJson(response);
        Map<?, ?> problem = json.readValue(response.body(), Map.class);
        assertThat(problem.get("title")).isEqualTo("Requisição inválida");
        List<?> errors = (List<?>) problem.get("errors");
        assertThat(errors.stream().map(e -> (String) ((Map<?, ?>) e).get("field")).toList())
                .containsExactlyInAnyOrder("name", "capacity");
    }

    @Test
    void getShow_unknownId_returns404ProblemDetails() throws Exception {
        UUID id = UUID.randomUUID();

        HttpResponse<String> response = get("/shows/" + id);

        assertThat(response.statusCode()).isEqualTo(404);
        assertProblemJson(response);
        Map<?, ?> problem = json.readValue(response.body(), Map.class);
        assertThat(problem.get("title")).isEqualTo("Show não encontrado");
        assertThat((String) problem.get("detail")).contains(id.toString());
    }

    @Test
    void getShow_withInvalidUuid_returns400ProblemDetails() throws Exception {
        HttpResponse<String> response = get("/shows/nao-e-um-uuid");

        assertThat(response.statusCode()).isEqualTo(400);
        assertProblemJson(response);
        assertThat(json.readValue(response.body(), Map.class).get("title")).isEqualTo("Parâmetro inválido");
    }

    private String baseUrl() {
        return "http://localhost:" + environment.getProperty("local.server.port");
    }

    private HttpResponse<String> get(String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl() + path)).GET().build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> post(String path, String body) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl() + path))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static void assertProblemJson(HttpResponse<String> response) {
        assertThat(response.headers().firstValue("Content-Type"))
                .hasValueSatisfying(value -> assertThat(value).contains("application/problem+json"));
    }

    // ---------------------------------------------------------------- helpers

    private int availableOf(Show show) {
        return showRepository.findById(show.getId()).orElseThrow().getAvailable();
    }

    private void sendOrderCreated(UUID orderId, UUID showId, int quantity) throws Exception {
        sendOrderCreated(UUID.randomUUID(), orderId, showId, quantity);
    }

    private void sendOrderCreated(UUID messageId, UUID orderId, UUID showId, int quantity) throws Exception {
        String value = """
                {"messageId":"%s","occurredAt":"%s","orderId":"%s","userId":"%s","showId":"%s","quantity":%d}
                """.formatted(messageId, Instant.now(), orderId, UUID.randomUUID(), showId, quantity);
        producer.send(new ProducerRecord<>(ORDERS_CREATED, showId.toString(), value)).get();
    }

    private static String headerValue(ConsumerRecord<?, ?> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    private Properties consumerProps() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "test-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        return props;
    }

    /** Lê a primeira resposta (reservado ou falha) de cada pedido informado, por até 30 s. */
    private Map<UUID, Reply> awaitReplies(Set<UUID> orderIds) {
        Map<UUID, Reply> replies = new HashMap<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps())) {
            consumer.subscribe(List.of(TICKETS_RESERVED, TICKETS_FAILED));
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (replies.size() < orderIds.size() && System.nanoTime() < deadline) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                    UUID orderId = UUID.fromString(record.key());
                    if (orderIds.contains(orderId)) {
                        replies.putIfAbsent(orderId, new Reply(record.topic(), json.readValue(record.value(), Map.class)));
                    }
                }
            }
        }
        assertThat(replies).as("respostas recebidas para os pedidos").hasSize(orderIds.size());
        return replies;
    }

    /** Lê todas as respostas de um mesmo pedido até juntar a quantidade esperada, por até 30 s. */
    private List<Reply> awaitRepliesFor(UUID orderId, int expected) {
        List<Reply> replies = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps())) {
            consumer.subscribe(List.of(TICKETS_RESERVED, TICKETS_FAILED));
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (replies.size() < expected && System.nanoTime() < deadline) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                    if (record.key().equals(orderId.toString())) {
                        replies.add(new Reply(record.topic(), json.readValue(record.value(), Map.class)));
                    }
                }
            }
        }
        assertThat(replies).as("respostas para o pedido " + orderId).hasSize(expected);
        return replies;
    }

    /** Espera, por até 30 s, uma mensagem da dead letter topic cujo valor contenha o texto indicado. */
    private ConsumerRecord<String, String> awaitDeadLetter(String dltTopic, String marker) {
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps())) {
            consumer.subscribe(List.of(dltTopic));
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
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
}