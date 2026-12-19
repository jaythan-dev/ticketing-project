package com.ticketing.order;

import java.time.Duration;
import java.time.Instant;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Remove do outbox os eventos já publicados e antigos, para a tabela não crescer sem limite.
 * Eventos pendentes nunca são removidos.
 */
@Component
public class OutboxCleaner {

    private static final Logger log = LoggerFactory.getLogger(OutboxCleaner.class);

    private static final int BATCH_SIZE = 500;

    private final OutboxEventRepository repository;
    private final TransactionTemplate transactionTemplate;
    private final long retentionDays;

    public OutboxCleaner(OutboxEventRepository repository,
                         TransactionTemplate transactionTemplate,
                         @Value("${app.outbox.retention-days:7}") long retentionDays) {
        this.repository = repository;
        this.transactionTemplate = transactionTemplate;
        this.retentionDays = retentionDays;
    }

    @Scheduled(
            initialDelayString = "${app.outbox.cleanup-initial-delay:60000}",
            fixedDelayString = "${app.outbox.cleanup-interval:3600000}")
    public void clean() {
        int removed = deleteOlderThan(Instant.now().minus(Duration.ofDays(retentionDays)));
        if (removed > 0) {
            log.info("Outbox: {} evento(s) publicado(s) há mais de {} dia(s) removido(s)", removed, retentionDays);
        }
    }

    /** Remove, em lotes pequenos (para não manter transações longas), os publicados antes do corte. */
    public int deleteOlderThan(Instant cutoff) {
        int total = 0;
        int deleted;
        do {
            Integer result = transactionTemplate.execute(status -> repository.deletePublishedBefore(cutoff, BATCH_SIZE));
            deleted = result == null ? 0 : result;
            total += deleted;
        } while (deleted == BATCH_SIZE);
        return total;
    }
}
