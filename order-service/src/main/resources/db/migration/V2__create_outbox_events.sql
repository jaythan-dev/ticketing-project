-- Outbox: os eventos a publicar no Kafka são gravados aqui, na mesma transação da mudança de
-- estado, e um relay os publica depois. Assim, gravar o pedido e "publicar" é uma operação só.
CREATE TABLE outbox_events (
                               id            UUID          PRIMARY KEY,
                               aggregate_id  UUID          NOT NULL,
                               topic         VARCHAR(200)  NOT NULL,
                               message_key   VARCHAR(200)  NOT NULL,
                               payload       TEXT          NOT NULL,
                               created_at    TIMESTAMPTZ   NOT NULL,
                               published_at  TIMESTAMPTZ
);

-- O relay só olha os eventos ainda não publicados
CREATE INDEX idx_outbox_events_pending ON outbox_events (created_at) WHERE published_at IS NULL;
CREATE INDEX idx_outbox_events_aggregate ON outbox_events (aggregate_id);