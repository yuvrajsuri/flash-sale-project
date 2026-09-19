package com.paymentprocessor.kafka.consumer;

import com.paymentprocessor.kafka.event.RefundRequestedEvent;
import com.paymentprocessor.service.PaymentSimulatorService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class RefundRequestConsumer {

    private final PaymentSimulatorService paymentSimulatorService;

    @KafkaListener(
            topics = "${app.kafka.topics.refund-requested}",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "refundKafkaListenerContainerFactory"
    )
    public void consume(RefundRequestedEvent event) {
        log.info("Received refund.requested for orderId={}", event.getOrderId());
        paymentSimulatorService.processRefund(event);
    }
}
