package com.paymentprocessor.kafka.event;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class PaymentRequestedEvent {
    private String orderId;
    private String paymentId;
    private Long amount;
    private String paymentMethod;
    private String forceStatus;
}
