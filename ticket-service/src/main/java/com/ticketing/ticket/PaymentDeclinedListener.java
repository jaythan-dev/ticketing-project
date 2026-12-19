package com.ticketing.ticket;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Compensação da saga: quando o pagamento de um pedido é recusado, devolve ao estoque os ingressos
 * que tinham sido reservados para ele.
 */
@Component
public class PaymentDeclinedListener {

    private static final Logger log = LoggerFactory.getLogger(PaymentDeclinedListener.class);

    private final ReservationService reservationService;

    public PaymentDeclinedListener(ReservationService reservationService) {
        this.reservationService = reservationService;
    }

    // O tipo do payload é definido por listener, porque o application.yaml só tem um tipo padrão
    @KafkaListener(
            topics = "payments.declined",
            properties = "spring.json.value.default.type=com.ticketing.ticket.PaymentDeclined")
    public void onPaymentDeclined(PaymentDeclined event) {
        if (event.orderId() == null) {
            throw new IllegalArgumentException("PaymentDeclined sem orderId");
        }
        log.info("PaymentDeclined recebido orderId={} reason={}", event.orderId(), event.reason());
        reservationService.release(event.orderId());
    }
}
