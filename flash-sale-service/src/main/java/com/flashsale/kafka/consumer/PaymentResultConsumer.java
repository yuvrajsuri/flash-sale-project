package com.flashsale.kafka.consumer;

import com.flashsale.entity.PaymentStatus;
import com.flashsale.kafka.event.PaymentResultEvent;
import com.flashsale.service.OrderService;
import com.flashsale.service.PaymentService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

// This consumer listens to results published by payment-processor-service.
// Kafka delivers messages at-least-once, so both OrderService and PaymentService
// have idempotency guards inside (they check current status before updating).
@Slf4j
@Component
@RequiredArgsConstructor
public class PaymentResultConsumer {

    private final OrderService orderService;
    private final PaymentService paymentService;

    @KafkaListener(topics = "${app.kafka.topics.payment-success}",
                   groupId = "${spring.kafka.consumer.group-id}")
    public void handlePaymentSuccess(PaymentResultEvent event) {
        log.info("Received payment.success for orderId={}, paymentId={}",
                event.getOrderId(), event.getPaymentId());
        orderService.handlePaymentSuccess(event.getOrderId());
        paymentService.updatePaymentStatus(event.getPaymentId(), PaymentStatus.SUCCESS);
    }

    @KafkaListener(topics = "${app.kafka.topics.payment-failed}",
                   groupId = "${spring.kafka.consumer.group-id}")
    public void handlePaymentFailed(PaymentResultEvent event) {
        log.info("Received payment.failed for orderId={}, reason={}",
                event.getOrderId(), event.getReason());
        orderService.handlePaymentFailed(event.getOrderId());
        paymentService.updatePaymentStatus(event.getPaymentId(), PaymentStatus.FAILED);
    }

    // Anything that failed 3 retries lands here for ops investigation
    @KafkaListener(topics = "${app.kafka.topics.payment-result-dlq}",
                   groupId = "${spring.kafka.consumer.group-id}-dlq")
    public void handleDlq(Object message) {
        log.error("Message in payment result DLQ — requires manual investigation: {}", message);
    }
}
