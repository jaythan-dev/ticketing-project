package com.ticketing.ticket;

/**
 * RESERVED: ingressos separados, esperando o pagamento.
 * CONFIRMED: pagamento aprovado; a reserva não expira mais.
 * RELEASED: pagamento recusado; ingressos devolvidos.
 * EXPIRED: o pagamento não respondeu a tempo; ingressos devolvidos.
 */
public enum ReservationStatus {
    RESERVED,
    CONFIRMED,
    RELEASED,
    EXPIRED
}
