package com.ticketing.order;

import java.util.UUID;

public class OrderNotFoundException extends RuntimeException {

    public OrderNotFoundException(UUID orderId) {
        super("Não existe pedido com o id " + orderId);
    }
}
