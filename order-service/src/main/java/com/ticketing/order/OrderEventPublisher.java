package com.ticketing.order;

import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/**
 * Registra os eventos do pedido no outbox. Não fala com o Kafka: quem publica é o OutboxRelay.
 * Deve ser chamado dentro da mesma transação que grava o pedido, para os dois serem gravados
 * juntos ou nenhum dos dois.
 */
@Component
public class OrderEventPublisher {

    public static final String ORDERS_CREATED_TOPIC = "orders.created";

    private final OutboxEventRepository outbox;
    private final JsonMapper jsonMapper;

    public OrderEventPublisher(OutboxEventRepository outbox, JsonMapper jsonMapper) {
        this.outbox = outbox;
        this.jsonMapper = jsonMapper;
    }

    public void publishOrderCreated(Order order) {
        OrderCreated event = OrderCreated.from(order);
        // O messageId e o occurredAt são definidos aqui e ficam no payload, então toda
        // republicação do mesmo evento leva o mesmo messageId (base da idempotência no consumer).
        String payload = jsonMapper.writeValueAsString(event);

        // A chave é o showId: todos os pedidos do mesmo show vão para a mesma partição
        outbox.save(new OutboxEvent(order.getId(), ORDERS_CREATED_TOPIC, event.showId().toString(), payload));
    }
}
