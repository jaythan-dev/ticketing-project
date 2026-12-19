package com.ticketing.order;

import java.time.Instant;
import java.util.UUID;

/** Cópia local do contrato do evento publicado pelo ticket-service em "tickets.reservation-expired". */
public record TicketsReservationExpired(
        UUID messageId,
        Instant occurredAt,
        UUID orderId,
        UUID showId,
        int quantity) {
}
