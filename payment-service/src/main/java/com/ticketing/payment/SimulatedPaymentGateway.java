package com.ticketing.payment;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.UUID;

/**
 * Simulação determinística de um meio de pagamento, para a saga poder ser demonstrada e testada:
 * pedidos com mais ingressos do que o limite configurado (como um limite de crédito) são recusados.
 */
@Component
public class SimulatedPaymentGateway implements PaymentGateway {

    private final int maxQuantity;

    public SimulatedPaymentGateway(@Value("${app.payment.max-quantity:4}") int maxQuantity) {
        this.maxQuantity = maxQuantity;
    }

    @Override
    public Decision charge(UUID orderId, int quantity) {
        if (quantity > maxQuantity) {
            return Decision.decline("LIMIT_EXCEEDED");
        }
        return Decision.approve();
    }
}
