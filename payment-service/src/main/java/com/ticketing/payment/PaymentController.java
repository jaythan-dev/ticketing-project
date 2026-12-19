package com.ticketing.payment;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.UUID;

@RestController
@RequestMapping("/payments")
public class PaymentController {

    public record PaymentResponse(
            UUID orderId,
            UUID showId,
            int quantity,
            PaymentStatus status,
            String reason,
            Instant createdAt) {

        static PaymentResponse from(Payment payment) {
            return new PaymentResponse(
                    payment.getOrderId(),
                    payment.getShowId(),
                    payment.getQuantity(),
                    payment.getStatus(),
                    payment.getReason(),
                    payment.getCreatedAt());
        }
    }

    private final PaymentRepository repository;

    public PaymentController(PaymentRepository repository) {
        this.repository = repository;
    }

    @GetMapping("/{orderId}")
    public ResponseEntity<PaymentResponse> get(@PathVariable UUID orderId) {
        Payment payment = repository.findById(orderId).orElseThrow(() -> new PaymentNotFoundException(orderId));
        return ResponseEntity.ok(PaymentResponse.from(payment));
    }
}
