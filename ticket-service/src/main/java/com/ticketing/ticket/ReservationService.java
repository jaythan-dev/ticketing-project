package com.ticketing.ticket;

import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

@Service
public class ReservationService {

    public enum Result {
        RESERVED,
        OUT_OF_STOCK,
        SHOW_NOT_FOUND
    }

    private static final Logger log = LoggerFactory.getLogger(ReservationService.class);

    private final ShowRepository showRepository;
    private final ProcessedMessageRepository processedMessageRepository;
    private final ReservationRepository reservationRepository;
    private final MeterRegistry meterRegistry;
    private final long ttlSeconds;

    public ReservationService(ShowRepository showRepository,
                              ProcessedMessageRepository processedMessageRepository,
                              ReservationRepository reservationRepository,
                              MeterRegistry meterRegistry,
                              @Value("${app.reservation.ttl-seconds:600}") long ttlSeconds) {
        this.showRepository = showRepository;
        this.processedMessageRepository = processedMessageRepository;
        this.reservationRepository = reservationRepository;
        this.meterRegistry = meterRegistry;
        this.ttlSeconds = ttlSeconds;
    }

    /**
     * Reserva os ingressos de forma idempotente. A reserva, o registro dela (por pedido, com o prazo
     * de expiração) e o registro do messageId acontecem na mesma transação: ou tudo é gravado, ou nada.
     *
     * Se a mesma mensagem chegar de novo, o estoque não muda e o resultado original é devolvido,
     * para que a resposta possa ser reenviada. Se duas entregas da mesma mensagem disputarem ao
     * mesmo tempo, a chave primária de processed_messages faz a segunda transação falhar e desfazer
     * a reserva; na nova tentativa, ela encontra o registro da primeira.
     */
    @Transactional
    public Result reserve(UUID messageId, UUID orderId, UUID showId, int quantity) {
        // Dados inválidos são erro do produtor da mensagem: não adianta tentar de novo.
        // Sem a checagem da quantidade, um valor negativo AUMENTARIA o estoque.
        if (quantity <= 0) {
            throw new IllegalArgumentException("quantity deve ser positiva, mas veio " + quantity);
        }
        if (orderId == null) {
            throw new IllegalArgumentException("orderId é obrigatório");
        }

        Optional<ProcessedMessage> previous = processedMessageRepository.findById(messageId);
        if (previous.isPresent()) {
            log.info("Mensagem {} já processada ({}); estoque não alterado", messageId, previous.get().getResult());
            return Result.valueOf(previous.get().getResult());
        }

        Result result = doReserve(showId, quantity);
        if (result == Result.RESERVED) {
            reservationRepository.save(
                    new Reservation(orderId, showId, quantity, Instant.now().plusSeconds(ttlSeconds)));
        }
        processedMessageRepository.saveAndFlush(new ProcessedMessage(messageId, result.name()));
        return result;
    }

    /**
     * Pagamento aprovado: a reserva passa a CONFIRMED e deixa de poder expirar. Se a reserva já tinha
     * expirado, o pagamento chegou tarde demais: os ingressos já voltaram ao estoque, e o pagamento
     * precisaria ser estornado (o fluxo de estorno ainda não existe). O caso é registrado em log e
     * em métrica.
     */
    @Transactional
    public void confirm(UUID orderId) {
        Optional<Reservation> found = reservationRepository.findByIdForUpdate(orderId);
        if (found.isEmpty()) {
            log.warn("Pagamento aprovado para o pedido {}, que não tem reserva", orderId);
            return;
        }

        Reservation reservation = found.get();
        switch (reservation.getStatus()) {
            case RESERVED -> {
                reservation.markConfirmed();
                log.info("Reserva do pedido {} confirmada", orderId);
            }
            case CONFIRMED -> log.info("Reserva do pedido {} já estava confirmada", orderId);
            case EXPIRED -> {
                log.error("Pagamento aprovado DEPOIS da expiração da reserva do pedido {}: os ingressos já "
                        + "foram devolvidos ao estoque e o pagamento precisa ser estornado", orderId);
                meterRegistry.counter("reservations.late.payment").increment();
            }
            case RELEASED -> log.warn("Pagamento aprovado para o pedido {}, cuja reserva já foi devolvida", orderId);
        }
    }

    /**
     * Compensação da saga: devolve ao estoque os ingressos reservados para o pedido, quando o
     * pagamento é recusado. É idempotente: só uma reserva ainda RESERVED é devolvida, então uma
     * mensagem repetida não devolve duas vezes, e um pedido sem reserva (ou já confirmado, expirado
     * ou devolvido) é ignorado.
     *
     * @return true se devolveu ingressos agora; false se não havia nada a devolver
     */
    @Transactional
    public boolean release(UUID orderId) {
        Optional<Reservation> found = reservationRepository.findByIdForUpdate(orderId);
        if (found.isEmpty()) {
            log.warn("Sem reserva para o pedido {}; nada a devolver", orderId);
            return false;
        }

        Reservation reservation = found.get();
        if (reservation.getStatus() != ReservationStatus.RESERVED) {
            log.info("Reserva do pedido {} está {}; recusa de pagamento ignorada", orderId, reservation.getStatus());
            return false;
        }

        returnToStock(reservation);
        reservation.markReleased();
        log.info("Devolvidos {} ingresso(s) do show {} (pedido {})",
                reservation.getQuantity(), reservation.getShowId(), orderId);
        return true;
    }

    /**
     * Expira a reserva se ela ainda estiver à espera do pagamento e o prazo tiver vencido: devolve os
     * ingressos ao estoque. A linha é travada, então uma confirmação concorrente ou vence (e a reserva
     * não expira) ou perde (e vê a reserva já expirada).
     */
    @Transactional
    public Optional<Reservation> expire(UUID orderId, Instant now) {
        Optional<Reservation> found = reservationRepository.findByIdForUpdate(orderId);
        if (found.isEmpty()) {
            return Optional.empty();
        }

        Reservation reservation = found.get();
        if (reservation.getStatus() != ReservationStatus.RESERVED || !reservation.getExpiresAt().isBefore(now)) {
            return Optional.empty();
        }

        returnToStock(reservation);
        reservation.markExpired();
        log.warn("Reserva do pedido {} expirou; {} ingresso(s) do show {} voltaram ao estoque",
                orderId, reservation.getQuantity(), reservation.getShowId());
        return Optional.of(reservation);
    }

    /** Registra que o order-service foi avisado da expiração. */
    @Transactional
    public void markExpiryNotified(UUID orderId) {
        reservationRepository.findByIdForUpdate(orderId).ifPresent(Reservation::markExpiryNotified);
    }

    private void returnToStock(Reservation reservation) {
        if (showRepository.release(reservation.getShowId(), reservation.getQuantity()) != 1) {
            throw new IllegalStateException(
                    "Não foi possível devolver ao estoque os ingressos do pedido " + reservation.getOrderId());
        }
    }

    private Result doReserve(UUID showId, int quantity) {
        if (showRepository.reserve(showId, quantity) == 1) {
            return Result.RESERVED;
        }
        return showRepository.existsById(showId) ? Result.OUT_OF_STOCK : Result.SHOW_NOT_FOUND;
    }
}
