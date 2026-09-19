package com.paymentprocessor.kafka.producer;

import com.paymentprocessor.kafka.event.PaymentResultEvent;
import com.paymentprocessor.kafka.event.RefundResultEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class PaymentResultProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${app.kafka.topics.payment-success}") private String successTopic;
    @Value("${app.kafka.topics.payment-failed}") private String failedTopic;
    @Value("${app.kafka.topics.refund-success}") private String refundSuccessTopic;
    @Value("${app.kafka.topics.refund-failed}") private String refundFailedTopic;

    public void publishSuccess(PaymentResultEvent event) {
        log.info("Publishing payment.success for orderId: {}", event.getOrderId());
        kafkaTemplate.send(successTopic, event.getOrderId(), event);
    }

    public void publishFailed(PaymentResultEvent event) {
        log.info("Publishing payment.failed for orderId: {}", event.getOrderId());
        kafkaTemplate.send(failedTopic, event.getOrderId(), event);
    }

    // functions for refund
    public void publishRefundSuccess(RefundResultEvent event) {
        log.info("Publishing refund.success for orderId: {}", event.getOrderId());
        kafkaTemplate.send(refundSuccessTopic, event.getOrderId(), event);
    }

    public void publishRefundFailed(RefundResultEvent event) {
        log.info("Publishing refund.failed for orderId: {}", event.getOrderId());
        kafkaTemplate.send(refundFailedTopic, event.getOrderId(), event);
    }
}
