package com.ticketing.ticket;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Confirma a reserva quando o pagamento é aprovado, para ela deixar de poder expirar. */
@Component
public class PaymentApprovedListener {

    private static final Logger log = LoggerFactory.getLogger(PaymentApprovedListener.class);

    private final ReservationService reservationService;

    public PaymentApprovedListener(ReservationService reservationService) {
        this.reservationService = reservationService;
    }

    // O tipo do payload é definido por listener, porque o application.yaml só tem um tipo padrão
    @KafkaListener(
            topics = "payments.approved",
            properties = "spring.json.value.default.type=com.ticketing.ticket.PaymentApproved")
    public void onPaymentApproved(PaymentApproved event) {
        if (event.orderId() == null) {
            throw new IllegalArgumentException("PaymentApproved sem orderId");
        }
        log.info("PaymentApproved recebido orderId={}", event.orderId());
        reservationService.confirm(event.orderId());
    }
}
