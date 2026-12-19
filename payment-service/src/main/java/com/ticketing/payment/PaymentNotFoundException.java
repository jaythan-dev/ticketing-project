package com.ticketing.payment;

import java.util.UUID;

public class PaymentNotFoundException extends RuntimeException {

    public PaymentNotFoundException(UUID orderId) {
        super("Não existe pagamento para o pedido " + orderId);
    }
}
