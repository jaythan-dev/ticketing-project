package com.ticketing.ticket;

import java.time.Instant;
import java.util.UUID;

/** Evento publicado em "tickets.reservation-expired": o pagamento não respondeu a tempo. */
public record TicketsReservationExpired(
        UUID messageId,
        Instant occurredAt,
        UUID orderId,
        UUID showId,
        int quantity) {

    public static TicketsReservationExpired from(Reservation reservation) {
        return new TicketsReservationExpired(UUID.randomUUID(), Instant.now(),
                reservation.getOrderId(), reservation.getShowId(), reservation.getQuantity());
    }
}
