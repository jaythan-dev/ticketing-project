-- Um pagamento por pedido: o order_id é a chave primária, o que garante que um mesmo pedido nunca
-- seja cobrado duas vezes, mesmo que a mensagem tickets.reserved chegue repetida.
CREATE TABLE payments (
    order_id    UUID          PRIMARY KEY,
    show_id     UUID          NOT NULL,
    quantity    INTEGER       NOT NULL CHECK (quantity > 0),
    status      VARCHAR(20)   NOT NULL CHECK (status IN ('APPROVED', 'DECLINED')),
    reason      VARCHAR(100),
    created_at  TIMESTAMPTZ   NOT NULL
);
