package com.ticketing.payment;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Cobra os pedidos que tiveram os ingressos reservados e publica o resultado do pagamento. */
@Component
public class TicketsReservedListener {

    private static final Logger log = LoggerFactory.getLogger(TicketsReservedListener.class);

    private final PaymentService paymentService;
    private final PaymentEventPublisher publisher;

    public TicketsReservedListener(PaymentService paymentService, PaymentEventPublisher publisher) {
        this.paymentService = paymentService;
        this.publisher = publisher;
    }

    @KafkaListener(topics = "tickets.reserved")
    public void onTicketsReserved(TicketsReserved event) {
        log.info("TicketsReserved recebido orderId={} showId={} quantity={}",
                event.orderId(), event.showId(), event.quantity());

        Payment payment = paymentService.process(event.orderId(), event.showId(), event.quantity());

        // Numa entrega repetida o resultado é publicado de novo, igual ao primeiro. Isso é inofensivo
        // (order-service e ticket-service tratam repetições) e cobre a queda entre gravar o pagamento
        // e publicar a resposta.
        if (payment.getStatus() == PaymentStatus.APPROVED) {
            publisher.publishApproved(PaymentApproved.from(payment));
        } else {
            publisher.publishDeclined(PaymentDeclined.from(payment));
        }
    }
}
