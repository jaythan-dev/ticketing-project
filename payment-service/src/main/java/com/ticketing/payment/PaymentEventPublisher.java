package com.ticketing.payment;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class PaymentEventPublisher {

    public static final String PAYMENTS_APPROVED_TOPIC = "payments.approved";
    public static final String PAYMENTS_DECLINED_TOPIC = "payments.declined";

    private static final Logger log = LoggerFactory.getLogger(PaymentEventPublisher.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public PaymentEventPublisher(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void publishApproved(PaymentApproved event) {
        send(PAYMENTS_APPROVED_TOPIC, event.orderId().toString(), event);
    }

    public void publishDeclined(PaymentDeclined event) {
        send(PAYMENTS_DECLINED_TOPIC, event.orderId().toString(), event);
    }

    // A chave é o orderId: as respostas de um mesmo pedido ficam na mesma partição.
    private void send(String topic, String key, Object event) {
        kafkaTemplate.send(topic, key, event).whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Falha ao publicar em {} (orderId={})", topic, key, ex);
            } else {
                log.info("Publicado em {} orderId={} partition={} offset={}",
                        topic, key,
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });
    }
}
