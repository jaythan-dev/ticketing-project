package com.ticketing.ticket;

import java.util.UUID;

public class ShowNotFoundException extends RuntimeException {

    public ShowNotFoundException(UUID showId) {
        super("Não existe show com o id " + showId);
    }
}
