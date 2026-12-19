package com.ticketing.ticket;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

/** Ingressos reservados para um pedido. O id é o próprio orderId: uma reserva por pedido. */
@Entity
@Table(name = "reservations")
public class Reservation {

    @Id
    @Column(name = "order_id")
    private UUID orderId;

    @Column(name = "show_id", nullable = false)
    private UUID showId;

    @Column(nullable = false)
    private int quantity;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20)
    private ReservationStatus status;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "expires_at", nullable = false)
    private Instant expiresAt;

    /** Momento em que os ingressos voltaram ao estoque (recusa ou expiração). */
    @Column(name = "released_at")
    private Instant releasedAt;

    /** Momento em que o order-service foi avisado da expiração. */
    @Column(name = "expiry_notified_at")
    private Instant expiryNotifiedAt;

    protected Reservation() {
        // exigido pelo JPA
    }

    public Reservation(UUID orderId, UUID showId, int quantity, Instant expiresAt) {
        this.orderId = orderId;
        this.showId = showId;
        this.quantity = quantity;
        this.status = ReservationStatus.RESERVED;
        this.createdAt = Instant.now();
        this.expiresAt = expiresAt;
    }

    public void markConfirmed() {
        this.status = ReservationStatus.CONFIRMED;
    }

    public void markReleased() {
        this.status = ReservationStatus.RELEASED;
        this.releasedAt = Instant.now();
    }

    public void markExpired() {
        this.status = ReservationStatus.EXPIRED;
        this.releasedAt = Instant.now();
    }

    public void markExpiryNotified() {
        this.expiryNotifiedAt = Instant.now();
    }

    public UUID getOrderId() { return orderId; }
    public UUID getShowId() { return showId; }
    public int getQuantity() { return quantity; }
    public ReservationStatus getStatus() { return status; }
    public Instant getCreatedAt() { return createdAt; }
    public Instant getExpiresAt() { return expiresAt; }
    public Instant getReleasedAt() { return releasedAt; }
    public Instant getExpiryNotifiedAt() { return expiryNotifiedAt; }
}
