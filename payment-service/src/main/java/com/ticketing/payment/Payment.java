package com.ticketing.payment;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

/** Resultado do pagamento de um pedido. O id é o próprio orderId: um pagamento por pedido. */
@Entity
@Table(name = "payments")
public class Payment {

    @Id
    @Column(name = "order_id")
    private UUID orderId;

    @Column(name = "show_id", nullable = false)
    private UUID showId;

    @Column(nullable = false)
    private int quantity;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20)
    private PaymentStatus status;

    @Column(length = 100)
    private String reason;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    protected Payment() {
        // exigido pelo JPA
    }

    public Payment(UUID orderId, UUID showId, int quantity, PaymentStatus status, String reason) {
        this.orderId = orderId;
        this.showId = showId;
        this.quantity = quantity;
        this.status = status;
        this.reason = reason;
        this.createdAt = Instant.now();
    }

    public UUID getOrderId() { return orderId; }
    public UUID getShowId() { return showId; }
    public int getQuantity() { return quantity; }
    public PaymentStatus getStatus() { return status; }
    public String getReason() { return reason; }
    public Instant getCreatedAt() { return createdAt; }
}
