package com.ticketing.order;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Lê periodicamente os eventos pendentes do outbox e os publica no Kafka.
 *
 * A entrega é "pelo menos uma vez": se o serviço cair depois de publicar e antes de marcar o
 * evento como publicado, ele será publicado de novo. Os consumers são idempotentes (messageId),
 * então isso é seguro.
 */
@Component
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private static final int BATCH_SIZE = 50;
    private static final long SEND_TIMEOUT_SECONDS = 10;

    private final OutboxEventRepository repository;
    private final TransactionTemplate transactionTemplate;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    public OutboxRelay(OutboxEventRepository repository,
                       TransactionTemplate transactionTemplate,
                       KafkaTemplate<String, Object> jsonTemplate) {
        this.repository = repository;
        this.transactionTemplate = transactionTemplate;
        this.kafkaTemplate = stringTemplate(jsonTemplate);
    }

    @Scheduled(fixedDelayString = "${app.outbox.poll-interval:500}")
    public void relay() {
        Integer sent;
        do {
            sent = transactionTemplate.execute(status -> publishBatch());
            // Lote cheio: pode haver mais pendentes, então segue sem esperar o próximo ciclo
        } while (sent != null && sent == BATCH_SIZE);
    }

    private int publishBatch() {
        List<OutboxEvent> batch = repository.lockPending(BATCH_SIZE);
        int sent = 0;

        for (OutboxEvent event : batch) {
            try {
                kafkaTemplate.send(event.getTopic(), event.getMessageKey(), event.getPayload())
                        .get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                event.markPublished();
                sent++;
                log.info("Outbox publicado topic={} key={} aggregateId={}",
                        event.getTopic(), event.getMessageKey(), event.getAggregateId());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                // O Kafka está indisponível ou lento. Para o lote aqui: o que já foi publicado é
                // marcado ao fim da transação e o resto fica pendente para o próximo ciclo.
                log.warn("Falha ao publicar evento do outbox (id={}): {}", event.getId(), e.toString());
                break;
            }
        }
        return sent;
    }

    // O relay envia o payload que já está em JSON no outbox, então usa um template com serializador
    // de String. O max.block.ms curto evita travar a thread do relay se o Kafka estiver fora do ar.
    @SuppressWarnings("unchecked")
    private static KafkaTemplate<String, Object> stringTemplate(KafkaTemplate<String, Object> jsonTemplate) {
        DefaultKafkaProducerFactory<String, Object> base =
                (DefaultKafkaProducerFactory<String, Object>) jsonTemplate.getProducerFactory();
        return new KafkaTemplate<>(base.copyWithConfigurationOverride(Map.<String, Object>of(
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.MAX_BLOCK_MS_CONFIG, 5000)));
    }
}
