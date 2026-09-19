package com.flashsale.kafka.consumer;

import com.flashsale.kafka.event.RefundResultEvent;
import com.flashsale.service.OrderService;
import com.flashsale.service.PaymentService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class RefundResultConsumer {

    private final OrderService orderService;
    private final PaymentService paymentService;

    @KafkaListener(topics = "${app.kafka.topics.refund-success}",
                   groupId = "${spring.kafka.consumer.group-id}")
    public void handleRefundSuccess(RefundResultEvent event) {
        log.info("Received refund.success for orderId={}, paymentId={}",
                event.getOrderId(), event.getPaymentId());
        orderService.handleRefundSuccess(event.getOrderId());
        paymentService.refundPayment(event.getPaymentId());
    }

    @KafkaListener(topics = "${app.kafka.topics.refund-failed}",
                   groupId = "${spring.kafka.consumer.group-id}")
    public void handleRefundFailed(RefundResultEvent event) {
        log.warn("Received refund.failed for orderId={}, reason={}",
                event.getOrderId(), event.getReason());
        orderService.handleRefundFailed(event.getOrderId());
    }

    @KafkaListener(topics = "${app.kafka.topics.refund-result-dlq}",
                   groupId = "${spring.kafka.consumer.group-id}-dlq")
    public void handleDlq(Object message) {
        log.error("Message in refund result DLQ — requires manual investigation: {}", message);
    }
}
