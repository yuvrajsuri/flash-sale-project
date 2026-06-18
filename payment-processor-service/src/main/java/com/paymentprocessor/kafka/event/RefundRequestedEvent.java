package com.paymentprocessor.kafka.event;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class RefundRequestedEvent {
    private String orderId;
    private String paymentId;
    private Long amount;
    private String forceStatus;  // null = random, "SUCCESS"/"FAILED" = forced
}
