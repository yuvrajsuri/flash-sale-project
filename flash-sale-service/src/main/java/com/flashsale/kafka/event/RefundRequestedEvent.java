package com.flashsale.kafka.event;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class RefundRequestedEvent {
    private String orderId;      // orderNumber e.g. "ORD-17815..."
    private String paymentId;    // paymentNumber e.g. "PAY-17815..."
    private Long amount;
    private String forceStatus;  // null = random, "SUCCESS"/"FAILED" = forced (for testing)
}
