package com.ticketing.payment;

import java.util.UUID;

/** Porta de saída para o meio de pagamento. Aqui só existe uma simulação. */
public interface PaymentGateway {

    Decision charge(UUID orderId, int quantity);

    record Decision(boolean approved, String reason) {

        public static Decision approve() {
            return new Decision(true, null);
        }

        public static Decision decline(String reason) {
            return new Decision(false, reason);
        }
    }
}
