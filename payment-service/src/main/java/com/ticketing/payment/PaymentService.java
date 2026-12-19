package com.ticketing.payment;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Optional;
import java.util.UUID;

@Service
public class PaymentService {

    private static final Logger log = LoggerFactory.getLogger(PaymentService.class);

    private final PaymentRepository repository;
    private final PaymentGateway gateway;

    public PaymentService(PaymentRepository repository, PaymentGateway gateway) {
        this.repository = repository;
        this.gateway = gateway;
    }

    /**
     * Cobra o pedido de forma idempotente: há um pagamento por pedido. Se a mensagem chegar de novo
     * (ou com outro messageId), o meio de pagamento não é chamado outra vez e o resultado original
     * é devolvido, para a resposta poder ser reenviada. Se duas entregas disputarem ao mesmo tempo,
     * a chave primária faz a segunda falhar, e na nova tentativa ela encontra o pagamento da primeira.
     */
    @Transactional
    public Payment process(UUID orderId, UUID showId, int quantity) {
        // Dados inválidos são erro do produtor da mensagem: não adianta tentar de novo
        if (orderId == null || showId == null) {
            throw new IllegalArgumentException("orderId e showId são obrigatórios");
        }
        if (quantity <= 0) {
            throw new IllegalArgumentException("quantity deve ser positiva, mas veio " + quantity);
        }

        Optional<Payment> existing = repository.findById(orderId);
        if (existing.isPresent()) {
            log.info("Pedido {} já tem pagamento ({}); meio de pagamento não chamado de novo",
                    orderId, existing.get().getStatus());
            return existing.get();
        }

        PaymentGateway.Decision decision = gateway.charge(orderId, quantity);
        PaymentStatus status = decision.approved() ? PaymentStatus.APPROVED : PaymentStatus.DECLINED;
        log.info("Pagamento do pedido {}: {} {}", orderId, status, decision.reason() == null ? "" : decision.reason());

        return repository.saveAndFlush(new Payment(orderId, showId, quantity, status, decision.reason()));
    }
}
