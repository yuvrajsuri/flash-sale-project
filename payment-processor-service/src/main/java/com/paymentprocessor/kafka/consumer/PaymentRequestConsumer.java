package com.paymentprocessor.kafka.consumer;

import com.paymentprocessor.kafka.event.PaymentRequestedEvent;
import com.paymentprocessor.service.PaymentSimulatorService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class PaymentRequestConsumer {

    private final PaymentSimulatorService paymentSimulatorService;

    @KafkaListener(
            topics = "${app.kafka.topics.payment-requested}",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consume(PaymentRequestedEvent event) {
        log.info("Received payment.requested for orderId={}", event.getOrderId());
        paymentSimulatorService.processPayment(event);
    }
}
