-- Expiração de reservas: cada reserva ganha um prazo (expires_at). Se o pagamento não responder a
-- tempo, a reserva expira, os ingressos voltam ao estoque e o order-service é avisado.
ALTER TABLE reservations ADD COLUMN expires_at TIMESTAMPTZ;
UPDATE reservations SET expires_at = created_at + INTERVAL '10 minutes';
ALTER TABLE reservations ALTER COLUMN expires_at SET NOT NULL;

-- Preenchido quando o order-service foi avisado da expiração (entrega pelo menos uma vez)
ALTER TABLE reservations ADD COLUMN expiry_notified_at TIMESTAMPTZ;

-- Novos estados: CONFIRMED (pagamento aprovado) e EXPIRED (prazo vencido)
ALTER TABLE reservations DROP CONSTRAINT reservations_status_check;
ALTER TABLE reservations ADD CONSTRAINT reservations_status_check
    CHECK (status IN ('RESERVED', 'CONFIRMED', 'RELEASED', 'EXPIRED'));

-- Apoiam as duas varreduras do job de expiração
CREATE INDEX idx_reservations_due ON reservations (expires_at) WHERE status = 'RESERVED';
CREATE INDEX idx_reservations_unnotified ON reservations (released_at)
    WHERE status = 'EXPIRED' AND expiry_notified_at IS NULL;
