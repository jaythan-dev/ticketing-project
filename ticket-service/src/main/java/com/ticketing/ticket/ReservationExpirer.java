package com.ticketing.ticket;

import java.time.Instant;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.PageRequest;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Timeout da saga. Periodicamente: (1) expira as reservas cujo pagamento não respondeu a tempo,
 * devolvendo os ingressos ao estoque, e (2) avisa o order-service das expirações, para ele cancelar
 * o pedido.
 *
 * O aviso é confiável sem outbox: a expiração e a necessidade de avisar ficam gravadas na própria
 * reserva (status EXPIRED e expiry_notified_at vazio), e o aviso só é marcado como feito depois que o
 * Kafka confirma o recebimento. Uma falha, ou uma queda, só faz o aviso ser tentado de novo.
 */
@Component
public class ReservationExpirer {

    private static final Logger log = LoggerFactory.getLogger(ReservationExpirer.class);

    private static final int BATCH_SIZE = 100;

    private final ReservationRepository repository;
    private final ReservationService reservationService;
    private final TicketEventPublisher publisher;

    public ReservationExpirer(ReservationRepository repository,
                              ReservationService reservationService,
                              TicketEventPublisher publisher) {
        this.repository = repository;
        this.reservationService = reservationService;
        this.publisher = publisher;
    }

    @Scheduled(fixedDelayString = "${app.reservation.expiry-check-interval:30000}")
    public void run() {
        expireDueAt(Instant.now());
    }

    /** Expira o que venceu até o instante informado e avisa o order-service. Público para os testes. */
    public void expireDueAt(Instant now) {
        expireDue(now);
        notifyExpired();
    }

    private void expireDue(Instant now) {
        List<Reservation> due;
        do {
            due = repository.findByStatusAndExpiresAtBeforeOrderByExpiresAt(
                    ReservationStatus.RESERVED, now, PageRequest.of(0, BATCH_SIZE));

            int expired = 0;
            for (Reservation reservation : due) {
                try {
                    if (reservationService.expire(reservation.getOrderId(), now).isPresent()) {
                        expired++;
                    }
                } catch (Exception e) {
                    log.error("Falha ao expirar a reserva do pedido {}", reservation.getOrderId(), e);
                }
            }
            if (expired == 0) {
                break; // nada avançou: evita repetir o mesmo lote sem fim
            }
        } while (due.size() == BATCH_SIZE);
    }

    private void notifyExpired() {
        List<Reservation> pending = repository.findByStatusAndExpiryNotifiedAtIsNullOrderByReleasedAt(
                ReservationStatus.EXPIRED, PageRequest.of(0, BATCH_SIZE));

        for (Reservation reservation : pending) {
            try {
                publisher.publishReservationExpiredAndWait(TicketsReservationExpired.from(reservation));
                reservationService.markExpiryNotified(reservation.getOrderId());
            } catch (Exception e) {
                // Kafka indisponível ou lento: para aqui e tenta de novo no próximo ciclo
                log.warn("Falha ao avisar a expiração da reserva do pedido {}: {}", reservation.getOrderId(), e.toString());
                break;
            }
        }
    }
}
