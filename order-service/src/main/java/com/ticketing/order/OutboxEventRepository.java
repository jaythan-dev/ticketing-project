package com.ticketing.order;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, UUID> {

    /**
     * Pega os eventos ainda não publicados, do mais antigo para o mais novo, e trava as linhas
     * até o fim da transação. O SKIP LOCKED faz uma segunda instância do relay pular as linhas
     * que a primeira já está processando, em vez de esperar por elas. Precisa de transação.
     */
    @Query(value = """
            SELECT * FROM outbox_events
             WHERE published_at IS NULL
             ORDER BY created_at
             LIMIT :limit
               FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxEvent> lockPending(@Param("limit") int limit);

    /**
     * Remove, em lotes, eventos já publicados antes da data de corte. Eventos pendentes
     * (published_at nulo) nunca são removidos. Precisa de transação.
     */
    @Modifying
    @Query(value = """
            DELETE FROM outbox_events
             WHERE id IN (SELECT id FROM outbox_events
                           WHERE published_at IS NOT NULL
                             AND published_at < :cutoff
                           ORDER BY published_at
                           LIMIT :limit)
            """, nativeQuery = true)
    int deletePublishedBefore(@Param("cutoff") Instant cutoff, @Param("limit") int limit);

    long countByPublishedAtIsNull();

    List<OutboxEvent> findByAggregateId(UUID aggregateId);
}
