package com.flashsale.dto.response;

import com.flashsale.entity.Payment;
import com.flashsale.entity.PaymentStatus;
import lombok.Builder;
import lombok.Getter;

import java.time.LocalDateTime;

@Getter
@Builder
public class PaymentResponse {
    private Long id;
    private String paymentNumber;
    private String orderNumber;
    private Long amount;
    private String paymentMethod;
    private PaymentStatus status;
    private LocalDateTime createdAt;

    public static PaymentResponse from(Payment p) {
        return PaymentResponse.builder()
                .id(p.getId())
                .paymentNumber(p.getPaymentNumber())
                .orderNumber(p.getOrder().getOrderNumber())
                .amount(p.getAmount())
                .paymentMethod(p.getPaymentMethod())
                .status(p.getStatus())
                .createdAt(p.getCreatedAt())
                .build();
    }
}
