package com.ticketing.order;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

/**
 * Expõe o backlog do outbox como métrica ("outbox.pending"). Um número que cresce e não volta a
 * zero indica que o relay não está conseguindo publicar (Kafka fora do ar ou evento problemático).
 */
@Component
public class OutboxMetrics {

    public OutboxMetrics(MeterRegistry registry, OutboxEventRepository repository) {
        Gauge.builder("outbox.pending", repository, repo -> (double) repo.countByPublishedAtIsNull())
                .description("Eventos do outbox ainda não publicados")
                .register(registry);
    }
}
