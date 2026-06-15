package com.flashsale.service;

import com.flashsale.dto.request.InitiatePaymentRequest;
import com.flashsale.entity.*;
import com.flashsale.exception.BusinessException;
import com.flashsale.exception.ErrorCode;
import com.flashsale.kafka.producer.PaymentEventProducer;
import com.flashsale.repository.OrderRepository;
import com.flashsale.repository.PaymentRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Optional;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class PaymentServiceTest {

    @Mock private PaymentRepository paymentRepository;
    @Mock private OrderRepository orderRepository;
    @Mock private IdempotencyService idempotencyService;
    @Mock private PaymentEventProducer paymentEventProducer;

    private PaymentService paymentService;

    @BeforeEach
    void setUp() {
        paymentService = new PaymentService(paymentRepository, orderRepository,
                idempotencyService, paymentEventProducer);
        when(idempotencyService.getExistingResponse(anyString(), any())).thenReturn(Optional.empty());
    }

    private Order pendingOrder() {
        Product p = new Product();
        p.setId(1L);
        p.setPrice(100000L);

        Order o = new Order();
        o.setId(1L);
        o.setOrderNumber("ORD-001");
        o.setProduct(p);
        o.setQuantity(2);
        o.setTotalAmount(200000L);
        o.setStatus(OrderStatus.PENDING);
        return o;
    }

    private InitiatePaymentRequest paymentRequest() {
        InitiatePaymentRequest req = new InitiatePaymentRequest();
        req.setOrderId("ORD-001");
        req.setAmount(200000L);
        req.setPaymentMethod("UPI");
        return req;
    }

    @Test
    void initiatePayment_throwsInvalidStatus_whenOrderAlreadyConfirmed() {
        Order o = pendingOrder();
        o.setStatus(OrderStatus.CONFIRMED);
        when(orderRepository.findByOrderNumber("ORD-001")).thenReturn(Optional.of(o));

        assertThatThrownBy(() -> paymentService.initiatePayment("KEY-1", paymentRequest()))
                .isInstanceOf(BusinessException.class)
                .extracting(ex -> ((BusinessException) ex).getErrorCode())
                .isEqualTo(ErrorCode.INVALID_ORDER_STATUS);
    }

    @Test
    void initiatePayment_throwsAmountMismatch_whenWrongAmount() {
        when(orderRepository.findByOrderNumber("ORD-001")).thenReturn(Optional.of(pendingOrder()));

        InitiatePaymentRequest req = paymentRequest();
        req.setAmount(99999L); // wrong amount

        assertThatThrownBy(() -> paymentService.initiatePayment("KEY-1", req))
                .isInstanceOf(BusinessException.class)
                .extracting(ex -> ((BusinessException) ex).getErrorCode())
                .isEqualTo(ErrorCode.PAYMENT_AMOUNT_MISMATCH);
    }

    @Test
    void initiatePayment_throwsDuplicatePayment_whenPaymentAlreadyExists() {
        when(orderRepository.findByOrderNumber("ORD-001")).thenReturn(Optional.of(pendingOrder()));
        when(paymentRepository.findByOrderId(1L)).thenReturn(Optional.of(new Payment()));

        assertThatThrownBy(() -> paymentService.initiatePayment("KEY-1", paymentRequest()))
                .isInstanceOf(BusinessException.class)
                .extracting(ex -> ((BusinessException) ex).getErrorCode())
                .isEqualTo(ErrorCode.DUPLICATE_PAYMENT);
    }

    @Test
    void initiatePayment_publishesKafkaEvent_onSuccess() {
        Order order = pendingOrder();
        when(orderRepository.findByOrderNumber("ORD-001")).thenReturn(Optional.of(order));
        when(paymentRepository.findByOrderId(1L)).thenReturn(Optional.empty());
        when(orderRepository.save(any())).thenReturn(order);

        Payment savedPayment = new Payment();
        savedPayment.setId(1L);
        savedPayment.setPaymentNumber("PAY-001");
        savedPayment.setAmount(200000L);
        savedPayment.setPaymentMethod("UPI");
        savedPayment.setStatus(PaymentStatus.PENDING);
        savedPayment.setOrder(order);
        when(paymentRepository.save(any())).thenReturn(savedPayment);

        paymentService.initiatePayment("KEY-1", paymentRequest());

        verify(paymentEventProducer).publishPaymentRequested(any());
        assertThat(order.getStatus()).isEqualTo(OrderStatus.PAYMENT_PENDING);
    }
}
