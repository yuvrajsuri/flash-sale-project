package com.flashsale.kafka.event;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

// This event is published by flash-sale-service and consumed by payment-processor-service
// It travels through Kafka as JSON
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PaymentRequestedEvent {
    private String orderId;       // e.g. "ORD-1001"
    private String paymentId;     // e.g. "PAY-001"
    private Long amount;
    private String paymentMethod; // e.g. "UPI"
    private String forceStatus;   // null = random; "SUCCESS"/"FAILED" = forced (for testing)
}
