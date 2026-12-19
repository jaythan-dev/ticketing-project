package com.ticketing.payment;

import java.time.Instant;
import java.util.UUID;

/** Evento publicado em "payments.approved". */
public record PaymentApproved(
        UUID messageId,
        Instant occurredAt,
        UUID orderId,
        UUID showId,
        int quantity) {

    public static PaymentApproved from(Payment payment) {
        return new PaymentApproved(UUID.randomUUID(), Instant.now(),
                payment.getOrderId(), payment.getShowId(), payment.getQuantity());
    }
}
