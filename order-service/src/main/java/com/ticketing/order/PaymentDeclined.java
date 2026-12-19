package com.ticketing.order;

import java.time.Instant;
import java.util.UUID;

/** Cópia local do contrato do evento publicado pelo payment-service em "payments.declined". */
public record PaymentDeclined(
        UUID messageId,
        Instant occurredAt,
        UUID orderId,
        UUID showId,
        int quantity,
        String reason) {
}
