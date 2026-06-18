package com.flashsale.service;

import com.flashsale.dto.request.InitiatePaymentRequest;
import com.flashsale.dto.response.PaymentResponse;
import com.flashsale.entity.*;
import com.flashsale.exception.BusinessException;
import com.flashsale.exception.ErrorCode;
import com.flashsale.kafka.event.PaymentRequestedEvent;
import com.flashsale.kafka.producer.PaymentEventProducer;
import com.flashsale.repository.OrderRepository;
import com.flashsale.repository.PaymentRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Optional;

@Slf4j
@Service
@RequiredArgsConstructor
public class PaymentService {

    private final PaymentRepository paymentRepository;
    private final OrderRepository orderRepository;
    private final IdempotencyService idempotencyService;
    private final PaymentEventProducer paymentEventProducer;

    private static final String IDEMPOTENCY_PREFIX = "idempotency:payment:";

    @Transactional
    public PaymentResponse initiatePayment(String idempotencyKey, InitiatePaymentRequest request) {
        String redisKey = IDEMPOTENCY_PREFIX + idempotencyKey;

        // Idempotency: reject same key with different payload, return cached on replay
        idempotencyService.validatePayloadHash(redisKey, request);
        Optional<PaymentResponse> existing = idempotencyService.getExistingResponse(redisKey, PaymentResponse.class);
        if (existing.isPresent()) {
            log.info("Returning cached idempotent payment response for key: {}", idempotencyKey);
            return existing.get();
        }

        Order order = orderRepository.findByOrderNumber(request.getOrderId())
                .orElseThrow(() -> new BusinessException(ErrorCode.ORDER_NOT_FOUND));

        // Only PENDING orders can be paid
        if (order.getStatus() != OrderStatus.PENDING) {
            throw new BusinessException(ErrorCode.INVALID_ORDER_STATUS,
                    "Only PENDING orders can be paid. Current status: " + order.getStatus());
        }

        // Security: verify client isn't sending a wrong amount
        if (!order.getTotalAmount().equals(request.getAmount())) {
            throw new BusinessException(ErrorCode.PAYMENT_AMOUNT_MISMATCH);
        }

        // Guard against duplicate payments at DB level
        if (paymentRepository.findByOrderId(order.getId()).isPresent()) {
            throw new BusinessException(ErrorCode.DUPLICATE_PAYMENT);
        }

        // Create payment record
        Payment payment = new Payment();
        payment.setPaymentNumber("PAY-" + System.currentTimeMillis());
        payment.setOrder(order);
        payment.setAmount(request.getAmount());
        payment.setPaymentMethod(request.getPaymentMethod());
        payment.setStatus(PaymentStatus.PENDING);
        payment.setIdempotencyKey(idempotencyKey);
        payment = paymentRepository.save(payment);

        // Transition order state
        order.setStatus(OrderStatus.PAYMENT_PENDING);
        orderRepository.save(order);

        // Hand off to payment-processor asynchronously via Kafka
        // flash-sale-service returns 202 Accepted immediately — doesn't wait for payment result
        paymentEventProducer.publishPaymentRequested(PaymentRequestedEvent.builder()
                .orderId(order.getOrderNumber())
                .paymentId(payment.getPaymentNumber())
                .amount(request.getAmount())
                .paymentMethod(request.getPaymentMethod())
                .build());

        PaymentResponse response = PaymentResponse.from(payment);
        idempotencyService.saveResponse(redisKey, request, response);
        return response;
    }

    @Transactional(readOnly = true)
    public PaymentResponse getPayment(Long id) {
        return paymentRepository.findById(id)
                .map(PaymentResponse::from)
                .orElseThrow(() -> new BusinessException(ErrorCode.PAYMENT_NOT_FOUND));
    }

    @Transactional
    public void updatePaymentStatus(String paymentNumber, PaymentStatus status) {
        paymentRepository.findByPaymentNumber(paymentNumber).ifPresent(payment -> {
            if (payment.getStatus() == PaymentStatus.PENDING) { // idempotency: only update once
                payment.setStatus(status);
                paymentRepository.save(payment);
                log.info("Payment {} updated to {}", paymentNumber, status);
            }
        });
    }

    // Called when refund.success arrives — marks the payment as REFUNDED
    @Transactional
    public void refundPayment(String paymentNumber) {
        paymentRepository.findByPaymentNumber(paymentNumber).ifPresent(payment -> {
            if (payment.getStatus() == PaymentStatus.REFUNDED) return; // idempotency guard
            payment.setStatus(PaymentStatus.REFUNDED);
            paymentRepository.save(payment);
            log.info("Payment {} marked as REFUNDED", paymentNumber);
        });
    }
}
