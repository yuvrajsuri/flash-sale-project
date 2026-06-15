package com.paymentprocessor.dto.response;

import com.paymentprocessor.entity.ProcessorPayment;
import com.paymentprocessor.entity.ProcessorPaymentStatus;
import lombok.Builder;
import lombok.Getter;

import java.time.LocalDateTime;

@Getter
@Builder
public class ProcessorPaymentResponse {
    private Long id;
    private String orderId;
    private String paymentId;
    private Long amount;
    private String paymentMethod;
    private ProcessorPaymentStatus status;
    private String forceStatus;
    private LocalDateTime processedAt;

    public static ProcessorPaymentResponse from(ProcessorPayment p) {
        return ProcessorPaymentResponse.builder()
                .id(p.getId())
                .orderId(p.getOrderId())
                .paymentId(p.getPaymentId())
                .amount(p.getAmount())
                .paymentMethod(p.getPaymentMethod())
                .status(p.getStatus())
                .forceStatus(p.getForceStatus())
                .processedAt(p.getProcessedAt())
                .build();
    }
}
