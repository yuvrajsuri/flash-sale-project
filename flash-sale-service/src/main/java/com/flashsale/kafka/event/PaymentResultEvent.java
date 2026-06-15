package com.flashsale.kafka.event;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

// This event is published by payment-processor-service and consumed by flash-sale-service
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PaymentResultEvent {
    private String orderId;
    private String paymentId;
    private String status;   // "SUCCESS" or "FAILED"
    private String reason;
}
