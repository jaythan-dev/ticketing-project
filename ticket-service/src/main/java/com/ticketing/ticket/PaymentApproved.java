package com.ticketing.ticket;

import java.time.Instant;
import java.util.UUID;

/**
 * Cópia local do contrato do evento publicado pelo payment-service em "payments.approved".
 * Os serviços não compartilham classes: o contrato é o JSON.
 */
public record PaymentApproved(
        UUID messageId,
        Instant occurredAt,
        UUID orderId,
        UUID showId,
        int quantity) {
}
