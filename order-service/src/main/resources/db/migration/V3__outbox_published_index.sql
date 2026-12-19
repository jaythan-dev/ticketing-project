-- Apoia a limpeza periódica dos eventos já publicados
CREATE INDEX idx_outbox_events_published ON outbox_events (published_at) WHERE published_at IS NOT NULL;
