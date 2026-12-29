package com.ticketing.payment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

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
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import tools.jackson.databind.json.JsonMapper;

/**
 * Publica TicketsReserved direto no Kafka (como o ticket-service faria) e verifica o pagamento
 * gravado e o resultado publicado, com Postgres e Kafka reais em containers.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        // Backoff curto para os testes de retry não demorarem
        "app.kafka.retry.initial-interval=50",
        "app.kafka.retry.max-interval=200"
})
@Testcontainers
class PaymentIntegrationTest {

    private static final String TICKETS_RESERVED = "tickets.reserved";
    private static final String TICKETS_RESERVED_DLT = "tickets.reserved.DLT";
    private static final String PAYMENTS_APPROVED = "payments.approved";
    private static final String PAYMENTS_DECLINED = "payments.declined";

    @Container
    @ServiceConnection
    static PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:16");

    @Container
    @ServiceConnection
    static KafkaContainer kafka = new KafkaContainer("apache/kafka:3.8.0");

    private static KafkaProducer<String, String> producer;

    @Autowired
    PaymentRepository paymentRepository;

    @Autowired
    Environment environment;

    // Spy para contar as chamadas ao meio de pagamento
    @MockitoSpyBean
    PaymentGateway gateway;

    private final HttpClient http = HttpClient.newHttpClient();
    private final JsonMapper json = JsonMapper.builder().build();

    private record Reply(String topic, Map<?, ?> body) {
    }

    @BeforeAll
    static void setUpKafka() throws Exception {
        try (AdminClient admin = AdminClient.create(
                Map.<String, Object>of("bootstrap.servers", kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(
                    new NewTopic(TICKETS_RESERVED, 1, (short) 1),
                    new NewTopic(TICKETS_RESERVED_DLT, 1, (short) 1),
                    new NewTopic(PAYMENTS_APPROVED, 1, (short) 1),
                    new NewTopic(PAYMENTS_DECLINED, 1, (short) 1))).all().get();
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

    // ---------------------------------------------------------------- pagamento

    @Test
    void ticketsReserved_withinTheLimit_approvesThePayment() throws Exception {
        UUID orderId = UUID.randomUUID();
        UUID showId = UUID.randomUUID();

        sendTicketsReserved(UUID.randomUUID(), orderId, showId, 2);

        Reply reply = awaitReplies(orderId, 1).get(0);
        assertThat(reply.topic()).isEqualTo(PAYMENTS_APPROVED);
        assertThat(reply.body().get("orderId")).isEqualTo(orderId.toString());
        assertThat(paymentRepository.findById(orderId).orElseThrow().getStatus()).isEqualTo(PaymentStatus.APPROVED);
    }

    @Test
    void ticketsReserved_overTheLimit_declinesThePayment() throws Exception {
        UUID orderId = UUID.randomUUID();
        UUID showId = UUID.randomUUID();

        sendTicketsReserved(UUID.randomUUID(), orderId, showId, 5);

        Reply reply = awaitReplies(orderId, 1).get(0);
        assertThat(reply.topic()).isEqualTo(PAYMENTS_DECLINED);
        assertThat(reply.body().get("reason")).isEqualTo("LIMIT_EXCEEDED");
        // O evento leva o show e a quantidade, que o ticket-service usa na compensação
        assertThat(reply.body().get("showId")).isEqualTo(showId.toString());
        assertThat(reply.body().get("quantity")).isEqualTo(5);
        assertThat(paymentRepository.findById(orderId).orElseThrow().getStatus()).isEqualTo(PaymentStatus.DECLINED);
    }

    @Test
    void sameOrderReservedTwice_isChargedOnce_andTheOutcomeIsRepeated() throws Exception {
        UUID orderId = UUID.randomUUID();
        UUID showId = UUID.randomUUID();

        // Duas mensagens para o mesmo pedido, com messageIds diferentes (como numa resposta reenviada)
        sendTicketsReserved(UUID.randomUUID(), orderId, showId, 2);
        sendTicketsReserved(UUID.randomUUID(), orderId, showId, 2);

        List<Reply> replies = awaitReplies(orderId, 2);
        assertThat(replies).allSatisfy(reply -> assertThat(reply.topic()).isEqualTo(PAYMENTS_APPROVED));

        // O meio de pagamento foi chamado uma única vez para o pedido
        verify(gateway, times(1)).charge(eq(orderId), anyInt());
    }

    // ------------------------------------------------------- retry e dead letter topic

    @Test
    void invalidJson_goesToDeadLetterTopic_withTheOriginalBytes() throws Exception {
        String garbage = "isto-nao-e-json-" + UUID.randomUUID();

        producer.send(new ProducerRecord<>(TICKETS_RESERVED, "chave", garbage)).get();

        ConsumerRecord<String, String> dead = awaitDeadLetter(TICKETS_RESERVED_DLT, garbage);
        assertThat(dead.value()).isEqualTo(garbage);

        // O consumer continua funcionando depois da mensagem inválida
        UUID orderId = UUID.randomUUID();
        sendTicketsReserved(UUID.randomUUID(), orderId, UUID.randomUUID(), 1);
        assertThat(awaitReplies(orderId, 1).get(0).topic()).isEqualTo(PAYMENTS_APPROVED);
    }

    @Test
    void invalidQuantity_goesToDeadLetterTopic_andNoPaymentIsCreated() throws Exception {
        UUID orderId = UUID.randomUUID();

        sendTicketsReserved(UUID.randomUUID(), orderId, UUID.randomUUID(), 0);

        awaitDeadLetter(TICKETS_RESERVED_DLT, orderId.toString());
        assertThat(paymentRepository.existsById(orderId)).isFalse();
    }

    // ------------------------------------------------------ API e erros (RFC 9457)

    @Test
    void getPayment_returnsTheOutcome() throws Exception {
        UUID orderId = UUID.randomUUID();
        sendTicketsReserved(UUID.randomUUID(), orderId, UUID.randomUUID(), 5);
        awaitReplies(orderId, 1);

        HttpResponse<String> response = get("/payments/" + orderId);

        assertThat(response.statusCode()).isEqualTo(200);
        Map<?, ?> body = json.readValue(response.body(), Map.class);
        assertThat(body.get("status")).isEqualTo("DECLINED");
        assertThat(body.get("reason")).isEqualTo("LIMIT_EXCEEDED");
    }

    @Test
    void getPayment_unknownOrder_returns404ProblemDetails() throws Exception {
        UUID orderId = UUID.randomUUID();

        HttpResponse<String> response = get("/payments/" + orderId);

        assertThat(response.statusCode()).isEqualTo(404);
        assertProblemJson(response);
        Map<?, ?> problem = json.readValue(response.body(), Map.class);
        assertThat(problem.get("title")).isEqualTo("Pagamento não encontrado");
        assertThat((String) problem.get("detail")).contains(orderId.toString());
    }

    @Test
    void getPayment_withInvalidUuid_returns400ProblemDetails() throws Exception {
        HttpResponse<String> response = get("/payments/nao-e-um-uuid");

        assertThat(response.statusCode()).isEqualTo(400);
        assertProblemJson(response);
        assertThat(json.readValue(response.body(), Map.class).get("title")).isEqualTo("Parâmetro inválido");
    }

    // ---------------------------------------------------------------- helpers

    private void sendTicketsReserved(UUID messageId, UUID orderId, UUID showId, int quantity) throws Exception {
        String value = """
                {"messageId":"%s","occurredAt":"%s","orderId":"%s","showId":"%s","quantity":%d}
                """.formatted(messageId, Instant.now(), orderId, showId, quantity);
        producer.send(new ProducerRecord<>(TICKETS_RESERVED, orderId.toString(), value)).get();
    }

    private String baseUrl() {
        return "http://localhost:" + environment.getProperty("local.server.port");
    }

    private HttpResponse<String> get(String path) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl() + path)).GET().build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static void assertProblemJson(HttpResponse<String> response) {
        String contentType = response.headers()
                .firstValue("Content-Type")
                .orElseThrow(() -> new AssertionError("Missing Content-Type header"));

        org.assertj.core.api.Assertions.assertThat(contentType)
                .contains("application/problem+json");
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

    /** Lê as respostas do pedido (aprovado ou recusado) até juntar a quantidade esperada, por até 30 s. */
    private List<Reply> awaitReplies(UUID orderId, int expected) {
        List<Reply> replies = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps())) {
            consumer.subscribe(List.of(PAYMENTS_APPROVED, PAYMENTS_DECLINED));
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
