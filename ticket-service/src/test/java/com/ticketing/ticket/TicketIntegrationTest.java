package com.ticketing.ticket;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;

import io.micrometer.core.instrument.MeterRegistry;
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
        "app.kafka.retry.max-interval=200",
        // O job de expiração não roda sozinho durante os testes: eles o chamam direto, para o resultado ser previsível
        "app.reservation.expiry-check-interval=3600000"
})
@Testcontainers
class TicketIntegrationTest {

    private static final String ORDERS_CREATED = "orders.created";
    private static final String ORDERS_CREATED_DLT = "orders.created.DLT";
    private static final String TICKETS_RESERVED = "tickets.reserved";
    private static final String TICKETS_FAILED = "tickets.reservation-failed";
    private static final String PAYMENTS_DECLINED = "payments.declined";
    private static final String PAYMENTS_APPROVED = "payments.approved";
    private static final String TICKETS_EXPIRED = "tickets.reservation-expired";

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
    ReservationRepository reservationRepository;

    @Autowired
    ReservationExpirer reservationExpirer;

    @Autowired
    MeterRegistry meterRegistry;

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
                    new NewTopic(TICKETS_FAILED, 1, (short) 1),
                    new NewTopic(PAYMENTS_DECLINED, 1, (short) 1),
                    new NewTopic(PAYMENTS_APPROVED, 1, (short) 1),
                    new NewTopic(TICKETS_EXPIRED, 1, (short) 1))).all().get();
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

    // ------------------------------------------------- compensação (pagamento recusado)

    @Test
    void paymentDeclined_releasesTheReservedTickets() throws Exception {
        Show show = showRepository.save(new Show("Show I", 10));
        UUID orderId = UUID.randomUUID();

        sendOrderCreated(orderId, show.getId(), 3);
        assertThat(awaitReplies(Set.of(orderId)).get(orderId).topic()).isEqualTo(TICKETS_RESERVED);
        assertThat(availableOf(show)).isEqualTo(7);

        // O pagamento é recusado: os 3 ingressos voltam ao estoque
        sendPaymentDeclined(orderId, show.getId(), 3);

        awaitAvailable(show, 10);
        assertThat(reservationRepository.findById(orderId).orElseThrow().getStatus())
                .isEqualTo(ReservationStatus.RELEASED);
    }

    @Test
    void paymentDeclinedTwice_releasesOnlyOnce() throws Exception {
        Show show = showRepository.save(new Show("Show J", 10));
        UUID orderId = UUID.randomUUID();
        sendOrderCreated(orderId, show.getId(), 3);
        awaitReplies(Set.of(orderId));
        assertThat(availableOf(show)).isEqualTo(7);

        // A mesma recusa entregue duas vezes
        sendPaymentDeclined(orderId, show.getId(), 3);
        sendPaymentDeclined(orderId, show.getId(), 3);

        // O tópico tem uma partição: quando a reserva sentinela for devolvida, as duas mensagens
        // anteriores já foram processadas
        Show other = showRepository.save(new Show("Show K", 5));
        UUID sentinel = UUID.randomUUID();
        sendOrderCreated(sentinel, other.getId(), 1);
        awaitReplies(Set.of(sentinel));
        sendPaymentDeclined(sentinel, other.getId(), 1);
        awaitAvailable(other, 5);

        // Devolveu uma vez só: 10 (e não 13, que passaria da capacidade)
        assertThat(availableOf(show)).isEqualTo(10);
    }

    @Test
    void paymentDeclinedForAnOrderWithoutReservation_isIgnored_andConsumerKeepsWorking() throws Exception {
        sendPaymentDeclined(UUID.randomUUID(), UUID.randomUUID(), 2);

        // O consumer continua funcionando: uma devolução real, depois, é processada
        Show show = showRepository.save(new Show("Show L", 4));
        UUID orderId = UUID.randomUUID();
        sendOrderCreated(orderId, show.getId(), 2);
        awaitReplies(Set.of(orderId));
        sendPaymentDeclined(orderId, show.getId(), 2);

        awaitAvailable(show, 4);
    }

    // ----------------------------------------------------- expiração de reservas

    @Test
    void reservationWithoutPayment_expires_returnsTicketsAndNotifiesTheOrder() throws Exception {
        Show show = showRepository.save(new Show("Show M", 10));
        UUID orderId = UUID.randomUUID();
        sendOrderCreated(orderId, show.getId(), 3);
        awaitReplies(Set.of(orderId));
        assertThat(availableOf(show)).isEqualTo(7);

        // O pagamento nunca responde: passado o prazo, a reserva expira
        reservationExpirer.expireDueAt(afterTtl());

        assertThat(availableOf(show)).isEqualTo(10);
        assertThat(reservationRepository.findById(orderId).orElseThrow().getStatus())
                .isEqualTo(ReservationStatus.EXPIRED);

        // E o order-service é avisado, para cancelar o pedido
        Map<?, ?> message = awaitMessageFor(TICKETS_EXPIRED, orderId);
        assertThat(message.get("orderId")).isEqualTo(orderId.toString());
        assertThat(message.get("quantity")).isEqualTo(3);
    }

    @Test
    void reservationBeforeTheDeadline_doesNotExpire() throws Exception {
        Show show = showRepository.save(new Show("Show N", 10));
        UUID orderId = UUID.randomUUID();
        sendOrderCreated(orderId, show.getId(), 3);
        awaitReplies(Set.of(orderId));

        // Dentro do prazo (10 minutos), a reserva continua valendo
        reservationExpirer.expireDueAt(Instant.now());

        assertThat(availableOf(show)).isEqualTo(7);
        assertThat(reservationRepository.findById(orderId).orElseThrow().getStatus())
                .isEqualTo(ReservationStatus.RESERVED);
    }

    @Test
    void confirmedReservation_neverExpires() throws Exception {
        Show show = showRepository.save(new Show("Show O", 10));
        UUID orderId = UUID.randomUUID();
        sendOrderCreated(orderId, show.getId(), 3);
        awaitReplies(Set.of(orderId));

        // O pagamento é aprovado: a reserva é confirmada
        sendPaymentApproved(orderId, show.getId(), 3);
        awaitReservationStatus(orderId, ReservationStatus.CONFIRMED);

        // Mesmo passado o prazo, uma reserva confirmada não expira nem devolve ingressos
        reservationExpirer.expireDueAt(afterTtl());

        assertThat(availableOf(show)).isEqualTo(7);
        assertThat(reservationRepository.findById(orderId).orElseThrow().getStatus())
                .isEqualTo(ReservationStatus.CONFIRMED);
    }

    @Test
    void releasedReservation_isNotExpiredAgain() throws Exception {
        Show show = showRepository.save(new Show("Show P", 10));
        UUID orderId = UUID.randomUUID();
        sendOrderCreated(orderId, show.getId(), 3);
        awaitReplies(Set.of(orderId));
        sendPaymentDeclined(orderId, show.getId(), 3);
        awaitAvailable(show, 10);

        // Os ingressos já voltaram pela recusa do pagamento: expirar não pode devolvê-los de novo
        reservationExpirer.expireDueAt(afterTtl());

        assertThat(availableOf(show)).isEqualTo(10);
        assertThat(reservationRepository.findById(orderId).orElseThrow().getStatus())
                .isEqualTo(ReservationStatus.RELEASED);
    }

    @Test
    void paymentApprovedAfterTheExpiration_isDetectedAsLatePayment() throws Exception {
        Show show = showRepository.save(new Show("Show Q", 10));
        UUID orderId = UUID.randomUUID();
        sendOrderCreated(orderId, show.getId(), 2);
        awaitReplies(Set.of(orderId));
        reservationExpirer.expireDueAt(afterTtl());
        assertThat(availableOf(show)).isEqualTo(10);

        double before = meterRegistry.counter("reservations.late.payment").count();

        // O pagamento é aprovado só depois de a reserva ter expirado
        sendPaymentApproved(orderId, show.getId(), 2);

        awaitCounterAbove("reservations.late.payment", before);
        // A reserva segue expirada e o estoque não foi mexido (o estorno é um passo futuro)
        assertThat(reservationRepository.findById(orderId).orElseThrow().getStatus())
                .isEqualTo(ReservationStatus.EXPIRED);
        assertThat(availableOf(show)).isEqualTo(10);
    }

    @Test
    void expiryNotification_isRetriedUntilItIsPublished() throws Exception {
        Show show = showRepository.save(new Show("Show R", 10));
        UUID orderId = UUID.randomUUID();
        sendOrderCreated(orderId, show.getId(), 2);
        awaitReplies(Set.of(orderId));

        // A primeira tentativa de avisar o order-service falha; as seguintes funcionam
        doThrow(new IllegalStateException("falha simulada"))
                .doCallRealMethod()
                .when(publisher).publishReservationExpiredAndWait(any(TicketsReservationExpired.class));

        Instant afterDeadline = afterTtl();
        reservationExpirer.expireDueAt(afterDeadline);

        // Os ingressos já voltaram, mas o aviso ficou pendente
        assertThat(availableOf(show)).isEqualTo(10);
        assertThat(reservationRepository.findById(orderId).orElseThrow().getExpiryNotifiedAt()).isNull();

        // No ciclo seguinte o aviso é enviado
        reservationExpirer.expireDueAt(afterDeadline);

        Map<?, ?> message = awaitMessageFor(TICKETS_EXPIRED, orderId);
        assertThat(message.get("orderId")).isEqualTo(orderId.toString());
        assertThat(reservationRepository.findById(orderId).orElseThrow().getExpiryNotifiedAt()).isNotNull();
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
        List<String> fields = errors.stream()
                .map(e -> String.valueOf(((Map<?, ?>) e).get("field")))
                .toList();
        assertThat(fields).containsExactlyInAnyOrder("name", "capacity");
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
        String contentType = response.headers()
                .firstValue("Content-Type")
                .orElseThrow(() -> new AssertionError("Missing Content-Type header"));

        assertThat(contentType).contains("application/problem+json");
    }

    // ---------------------------------------------------------------- helpers

    /** Um instante bem depois do prazo de qualquer reserva criada agora. */
    private static Instant afterTtl() {
        return Instant.now().plus(Duration.ofHours(1));
    }

    private void sendPaymentApproved(UUID orderId, UUID showId, int quantity) throws Exception {
        String value = """
                {"messageId":"%s","occurredAt":"%s","orderId":"%s","showId":"%s","quantity":%d}
                """.formatted(UUID.randomUUID(), Instant.now(), orderId, showId, quantity);
        producer.send(new ProducerRecord<>(PAYMENTS_APPROVED, orderId.toString(), value)).get();
    }

    /** Espera, por até 20 s, a reserva do pedido chegar ao status esperado. */
    private void awaitReservationStatus(UUID orderId, ReservationStatus expected) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        ReservationStatus current = null;
        while (System.nanoTime() < deadline) {
            current = reservationRepository.findById(orderId).map(Reservation::getStatus).orElse(null);
            if (current == expected) {
                return;
            }
            Thread.sleep(200);
        }
        throw new AssertionError("A reserva do pedido " + orderId + " deveria estar " + expected + ", mas está " + current);
    }

    /** Espera, por até 20 s, o contador passar do valor informado. */
    private void awaitCounterAbove(String name, double before) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < deadline) {
            if (meterRegistry.counter(name).count() > before) {
                return;
            }
            Thread.sleep(200);
        }
        throw new AssertionError("O contador " + name + " não passou de " + before);
    }

    /** Lê, por até 30 s, a primeira mensagem do tópico cuja chave é o pedido informado. */
    private Map<?, ?> awaitMessageFor(String topic, UUID orderId) {
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps())) {
            consumer.subscribe(List.of(topic));
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (System.nanoTime() < deadline) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                    if (orderId.toString().equals(record.key())) {
                        return json.readValue(record.value(), Map.class);
                    }
                }
            }
        }
        throw new AssertionError("Nenhuma mensagem do pedido " + orderId + " chegou ao tópico " + topic);
    }


    private void sendPaymentDeclined(UUID orderId, UUID showId, int quantity) throws Exception {
        String value = """
                {"messageId":"%s","occurredAt":"%s","orderId":"%s","showId":"%s","quantity":%d,"reason":"LIMIT_EXCEEDED"}
                """.formatted(UUID.randomUUID(), Instant.now(), orderId, showId, quantity);
        producer.send(new ProducerRecord<>(PAYMENTS_DECLINED, orderId.toString(), value)).get();
    }

    /** Espera, por até 20 s, o estoque do show chegar ao valor esperado. */
    private void awaitAvailable(Show show, int expected) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        int current = -1;
        while (System.nanoTime() < deadline) {
            current = availableOf(show);
            if (current == expected) {
                return;
            }
            Thread.sleep(200);
        }
        throw new AssertionError("O estoque deveria ser " + expected + ", mas é " + current);
    }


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
