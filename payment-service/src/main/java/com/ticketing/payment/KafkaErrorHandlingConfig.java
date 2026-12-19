package com.ticketing.payment;

import java.util.LinkedHashMap;
import java.util.Map;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

/**
 * Tratamento de falhas dos consumers: retry com backoff exponencial e, esgotadas as tentativas,
 * envio da mensagem para o dead letter topic "<tópico>.DLT". O Spring Boot associa este bean
 * automaticamente aos listeners.
 */
@Configuration
public class KafkaErrorHandlingConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaErrorHandlingConfig.class);

    @Bean
    CommonErrorHandler kafkaErrorHandler(
            KafkaTemplate<String, Object> jsonTemplate,
            @Value("${app.kafka.retry.max-retries:4}") int maxRetries,
            @Value("${app.kafka.retry.initial-interval:1000}") long initialInterval,
            @Value("${app.kafka.retry.multiplier:2.0}") double multiplier,
            @Value("${app.kafka.retry.max-interval:10000}") long maxInterval) {

        // Uma mensagem que falhou na desserialização chega ao recoverer como bytes crus (com o erro
        // nos cabeçalhos), e esses bytes precisam ser publicados sem passar pelo serializador JSON.
        // Por isso há dois templates, escolhidos pelo tipo do valor.
        Map<Class<?>, KafkaOperations<?, ?>> templates = new LinkedHashMap<>();
        templates.put(byte[].class, bytesTemplate(jsonTemplate));
        templates.put(Object.class, jsonTemplate);

        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(templates,
                (record, ex) -> {
                    log.error("Enviando para a DLT: topic={} partition={} offset={} causa={}",
                            record.topic(), record.partition(), record.offset(), rootMessage(ex));
                    // partição negativa: o producer escolhe, então a DLT não precisa ter o mesmo
                    // número de partições do tópico de origem
                    return new TopicPartition(record.topic() + ".DLT", -1);
                });

        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(maxRetries);
        backOff.setInitialInterval(initialInterval);
        backOff.setMultiplier(multiplier);
        backOff.setMaxInterval(maxInterval);

        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);
        // Mensagem inválida não melhora com nova tentativa: vai direto para a DLT.
        // (Falhas de desserialização já são tratadas assim por padrão.)
        handler.addNotRetryableExceptions(IllegalArgumentException.class);
        return handler;
    }

    @SuppressWarnings("unchecked")
    private static KafkaTemplate<String, Object> bytesTemplate(KafkaTemplate<String, Object> jsonTemplate) {
        DefaultKafkaProducerFactory<String, Object> base =
                (DefaultKafkaProducerFactory<String, Object>) jsonTemplate.getProducerFactory();
        DefaultKafkaProducerFactory<String, Object> bytesFactory = (DefaultKafkaProducerFactory<String, Object>) base.copyWithConfigurationOverride(
                Map.<String, Object>of(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class));
        return new KafkaTemplate<>(bytesFactory);
    }

    private static String rootMessage(Throwable ex) {
        Throwable root = ex;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        return root.getClass().getSimpleName() + ": " + root.getMessage();
    }
}
