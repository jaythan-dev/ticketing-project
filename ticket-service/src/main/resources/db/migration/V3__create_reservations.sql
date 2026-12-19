-- Uma linha por pedido que teve ingressos reservados. Permite devolver ao estoque exatamente o que
-- foi reservado (compensação da saga) e de forma idempotente: só uma reserva RESERVED é devolvida.
CREATE TABLE reservations (
    order_id     UUID         PRIMARY KEY,
    show_id      UUID         NOT NULL REFERENCES shows (id),
    quantity     INTEGER      NOT NULL CHECK (quantity > 0),
    status       VARCHAR(20)  NOT NULL CHECK (status IN ('RESERVED', 'RELEASED')),
    created_at   TIMESTAMPTZ  NOT NULL,
    released_at  TIMESTAMPTZ
);

CREATE INDEX idx_reservations_show ON reservations (show_id);
