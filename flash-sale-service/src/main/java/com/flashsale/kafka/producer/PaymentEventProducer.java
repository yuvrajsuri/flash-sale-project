package com.flashsale.kafka.producer;

import com.flashsale.kafka.event.PaymentRequestedEvent;
import com.flashsale.kafka.event.RefundRequestedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

// KafkaTemplate is Spring's wrapper around the Kafka producer API.
// .send(topic, key, value) sends the message. The key determines which partition it goes to
// (same key = same partition = guaranteed ordering for that key).
@Slf4j
@Component
@RequiredArgsConstructor
public class PaymentEventProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${app.kafka.topics.payment-requested}")
    private String paymentRequestedTopic;

    @Value("${app.kafka.topics.refund-requested}")
    private String refundRequestedTopic;

    public void publishRefundRequested(RefundRequestedEvent event) {
        log.info("Publishing refund.requested for orderId: {}", event.getOrderId());
        kafkaTemplate.send(refundRequestedTopic, event.getOrderId(), event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to publish refund.requested for orderId: {}",
                                event.getOrderId(), ex);
                    } else {
                        log.info("Published refund.requested for orderId={} partition={}",
                                event.getOrderId(),
                                result.getRecordMetadata().partition());
                    }
                });
    }

    public void publishPaymentRequested(PaymentRequestedEvent event) {
        log.info("Publishing payment.requested for orderId: {}", event.getOrderId());
        kafkaTemplate.send(paymentRequestedTopic, event.getOrderId(), event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to publish payment.requested for orderId: {}",
                                event.getOrderId(), ex);
                    } else {
                        log.info("Published payment.requested for orderId={} partition={}",
                                event.getOrderId(),
                                result.getRecordMetadata().partition());
                    }
                });
    }
}
