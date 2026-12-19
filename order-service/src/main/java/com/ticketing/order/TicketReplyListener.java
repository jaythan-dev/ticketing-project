package com.ticketing.order;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Consome os resultados da saga e leva o pedido de PENDING para o estado final:
 * pagamento aprovado confirma; pagamento recusado, falta de estoque ou reserva expirada cancelam.
 * (A devolução dos ingressos ao estoque é feita pelo ticket-service.)
 */
@Component
public class TicketReplyListener {

    private static final Logger log = LoggerFactory.getLogger(TicketReplyListener.class);

    private final OrderService orderService;

    public TicketReplyListener(OrderService orderService) {
        this.orderService = orderService;
    }

    // O tipo do payload é definido por listener, porque cada tópico tem um evento diferente
    @KafkaListener(
            topics = "payments.approved",
            properties = "spring.json.value.default.type=com.ticketing.order.PaymentApproved")
    public void onPaymentApproved(PaymentApproved event) {
        log.info("PaymentApproved recebido orderId={}", event.orderId());
        orderService.confirm(event.orderId());
    }

    @KafkaListener(
            topics = "payments.declined",
            properties = "spring.json.value.default.type=com.ticketing.order.PaymentDeclined")
    public void onPaymentDeclined(PaymentDeclined event) {
        log.info("PaymentDeclined recebido orderId={} reason={}", event.orderId(), event.reason());
        orderService.cancel(event.orderId());
    }

    @KafkaListener(
            topics = "tickets.reservation-failed",
            properties = "spring.json.value.default.type=com.ticketing.order.TicketsReservationFailed")
    public void onTicketsReservationFailed(TicketsReservationFailed event) {
        log.info("TicketsReservationFailed recebido orderId={} reason={}", event.orderId(), event.reason());
        orderService.cancel(event.orderId());
    }

    @KafkaListener(
            topics = "tickets.reservation-expired",
            properties = "spring.json.value.default.type=com.ticketing.order.TicketsReservationExpired")
    public void onTicketsReservationExpired(TicketsReservationExpired event) {
        log.info("TicketsReservationExpired recebido orderId={}", event.orderId());
        orderService.cancel(event.orderId());
    }
}
