package com.ticketing.payment;

import java.time.Instant;
import java.util.UUID;

/** Evento publicado em "payments.declined". Dispara a compensação: a devolução dos ingressos. */
public record PaymentDeclined(
        UUID messageId,
        Instant occurredAt,
        UUID orderId,
        UUID showId,
        int quantity,
        String reason) {

    public static PaymentDeclined from(Payment payment) {
        return new PaymentDeclined(UUID.randomUUID(), Instant.now(),
                payment.getOrderId(), payment.getShowId(), payment.getQuantity(), payment.getReason());
    }
}
