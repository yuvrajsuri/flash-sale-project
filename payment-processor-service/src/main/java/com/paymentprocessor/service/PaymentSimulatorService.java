package com.paymentprocessor.service;

import com.paymentprocessor.entity.ProcessorPayment;
import com.paymentprocessor.entity.ProcessorPaymentStatus;
import com.paymentprocessor.kafka.event.PaymentRequestedEvent;
import com.paymentprocessor.kafka.event.PaymentResultEvent;
import com.paymentprocessor.kafka.event.RefundRequestedEvent;
import com.paymentprocessor.kafka.event.RefundResultEvent;
import com.paymentprocessor.kafka.producer.PaymentResultProducer;
import com.paymentprocessor.repository.ProcessorPaymentRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.Random;

// This service simulates a real payment gateway (like Razorpay, Stripe).
// In reality you'd call their HTTP API. Here we randomly approve/reject.
@Slf4j
@Service
@RequiredArgsConstructor
public class PaymentSimulatorService {

    private final ProcessorPaymentRepository processorPaymentRepository;
    private final PaymentResultProducer paymentResultProducer;
    private final Random random = new Random();

    @Value("${app.payment.success-rate:0.8}")
    private double successRate;

    @Transactional
    public void processPayment(PaymentRequestedEvent event) {
        // Idempotency guard: if we already processed this orderId, skip
        // This handles Kafka at-least-once delivery (duplicate messages)
        if (processorPaymentRepository.findByOrderId(event.getOrderId()).isPresent()) {
            log.warn("Duplicate payment.requested received for orderId: {} — skipping",
                    event.getOrderId());
            return;
        }

        boolean isSuccess = determineOutcome(event.getForceStatus());
        ProcessorPaymentStatus status = isSuccess
                ? ProcessorPaymentStatus.SUCCESS
                : ProcessorPaymentStatus.FAILED;

        // Persist processing record before publishing (prevents losing outcome on crash)
        ProcessorPayment record = new ProcessorPayment();
        record.setOrderId(event.getOrderId());
        record.setPaymentId(event.getPaymentId());
        record.setAmount(event.getAmount());
        record.setPaymentMethod(event.getPaymentMethod());
        record.setStatus(status);
        record.setForceStatus(event.getForceStatus());
        record.setProcessedAt(LocalDateTime.now());
        processorPaymentRepository.save(record);

        // Publish result back to flash-sale-service via Kafka
        PaymentResultEvent result = PaymentResultEvent.builder()
                .orderId(event.getOrderId())
                .paymentId(event.getPaymentId())
                .status(status.name())
                .reason(isSuccess ? "Payment approved by gateway" : "Payment declined by gateway")
                .build();

        if (isSuccess) {
            paymentResultProducer.publishSuccess(result);
        } else {
            paymentResultProducer.publishFailed(result);
        }

        log.info("Processed payment for orderId={} result={}", event.getOrderId(), status);
    }

    // Refunds succeed 95% of the time (banks rarely reject refunds)
    @Transactional
    public void processRefund(RefundRequestedEvent event) {
        // Idempotency: if we already processed a refund for this orderId, skip
        processorPaymentRepository.findByOrderId(event.getOrderId()).ifPresent(existingPayment -> {
            if (existingPayment.getStatus() == ProcessorPaymentStatus.REFUNDED) {
                log.warn("Duplicate refund.requested for orderId: {} — already refunded, skipping",
                        event.getOrderId());
                return;
            }
            // Mark the original payment record as REFUNDED
            existingPayment.setStatus(ProcessorPaymentStatus.REFUNDED);
            processorPaymentRepository.save(existingPayment);
        });

        boolean isSuccess = determineOutcome(event.getForceStatus(), 0.95);

        RefundResultEvent result = RefundResultEvent.builder()
                .orderId(event.getOrderId())
                .paymentId(event.getPaymentId())
                .status(isSuccess ? "SUCCESS" : "FAILED")
                .reason(isSuccess ? "Refund approved by gateway" : "Refund rejected by gateway")
                .build();

        if (isSuccess) {
            paymentResultProducer.publishRefundSuccess(result);
        } else {
            paymentResultProducer.publishRefundFailed(result);
        }

        log.info("Processed refund for orderId={} result={}", event.getOrderId(), result.getStatus());
    }

    // Mode 1: random with configurable rate, Mode 2: forced via forceStatus field
    private boolean determineOutcome(String forceStatus) {
        return determineOutcome(forceStatus, successRate);
    }

    private boolean determineOutcome(String forceStatus, double rate) {
        if ("SUCCESS".equalsIgnoreCase(forceStatus)) return true;
        if ("FAILED".equalsIgnoreCase(forceStatus)) return false;
        return random.nextDouble() < rate;
    }
}
