package com.ticketing.ticket;

import jakarta.persistence.LockModeType;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface ReservationRepository extends JpaRepository<Reservation, UUID> {

    /**
     * Lê a reserva travando a linha (SELECT ... FOR UPDATE) até o fim da transação. Toda mudança de
     * estado (confirmar, devolver, expirar) usa esta consulta, então duas mudanças concorrentes da
     * mesma reserva são serializadas: a segunda enxerga o estado já alterado pela primeira.
     */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("select r from Reservation r where r.orderId = :orderId")
    Optional<Reservation> findByIdForUpdate(@Param("orderId") UUID orderId);

    /** Reservas ainda à espera do pagamento cujo prazo já venceu. */
    List<Reservation> findByStatusAndExpiresAtBeforeOrderByExpiresAt(
            ReservationStatus status, Instant cutoff, Pageable pageable);

    /** Reservas expiradas cujo order-service ainda não foi avisado. */
    List<Reservation> findByStatusAndExpiryNotifiedAtIsNullOrderByReleasedAt(
            ReservationStatus status, Pageable pageable);
}
