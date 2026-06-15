package com.paymentprocessor.entity;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.LocalDateTime;

@Entity
@Table(name = "processor_payments")
@Getter
@Setter
@NoArgsConstructor
public class ProcessorPayment {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    // orderId is the idempotency key — if we see the same orderId twice, skip it
    @Column(unique = true, nullable = false)
    private String orderId;

    @Column(nullable = false)
    private String paymentId;

    @Column(nullable = false)
    private Long amount;

    @Column(nullable = false)
    private String paymentMethod;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private ProcessorPaymentStatus status;

    // null = random mode, "SUCCESS"/"FAILED" = forced mode
    private String forceStatus;

    private LocalDateTime processedAt;

    @Column(nullable = false, updatable = false)
    private LocalDateTime createdAt = LocalDateTime.now();
}
