package com.flashsale.service;

import com.flashsale.dto.request.CreateOrderRequest;
import com.flashsale.entity.*;
import com.flashsale.exception.BusinessException;
import com.flashsale.exception.ErrorCode;
import com.flashsale.kafka.producer.PaymentEventProducer;
import com.flashsale.repository.OrderRepository;
import com.flashsale.repository.PaymentRepository;
import com.flashsale.repository.ProductRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.redisson.api.RedissonClient;

import java.time.LocalDateTime;
import java.util.Optional;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class OrderServiceTest {

    @Mock private OrderRepository orderRepository;
    @Mock private ProductRepository productRepository;
    @Mock private PaymentRepository paymentRepository;
    @Mock private IdempotencyService idempotencyService;
    @Mock private RedissonClient redissonClient;
    @Mock private PaymentEventProducer paymentEventProducer;

    private OrderService orderService;

    @BeforeEach
    void setUp() {
        orderService = new OrderService(orderRepository, productRepository, paymentRepository,
                idempotencyService, redissonClient, paymentEventProducer);
    }

    private Product activeProduct() {
        Product p = new Product();
        p.setId(1L);
        p.setName("iPhone 17");
        p.setPrice(100000L);
        p.setStock(10);
        p.setReservedStock(0);
        p.setSaleStartTime(LocalDateTime.now().minusHours(1));
        p.setSaleEndTime(LocalDateTime.now().plusHours(1));
        return p;
    }

    private CreateOrderRequest orderRequest() {
        CreateOrderRequest req = new CreateOrderRequest();
        req.setUserId(1L);
        req.setProductId(1L);
        req.setQuantity(1);
        return req;
    }

    @Test
    void createOrder_returnsIdempotentResponse_whenKeyAlreadyExists() {
        var cachedResponse = com.flashsale.dto.response.OrderResponse.builder()
                .orderNumber("ORD-CACHED").build();
        when(idempotencyService.getExistingResponse(anyString(), eq(com.flashsale.dto.response.OrderResponse.class)))
                .thenReturn(Optional.of(cachedResponse));

        var result = orderService.createOrder("KEY-1", orderRequest());

        assertThat(result.getOrderNumber()).isEqualTo("ORD-CACHED");
        // Should NOT acquire a lock or touch the DB
        verify(redissonClient, never()).getLock(anyString());
        verify(productRepository, never()).findById(anyLong());
    }

    @Test
    void createOrderWithinLock_throwsSaleNotActive_whenBeforeSaleStart() {
        Product p = activeProduct();
        p.setSaleStartTime(LocalDateTime.now().plusHours(1)); // sale hasn't started
        when(productRepository.findById(1L)).thenReturn(Optional.of(p));

        assertThatThrownBy(() -> orderService.createOrderWithinLock("KEY-1", orderRequest()))
                .isInstanceOf(BusinessException.class)
                .extracting(ex -> ((BusinessException) ex).getErrorCode())
                .isEqualTo(ErrorCode.SALE_NOT_ACTIVE);
    }

    @Test
    void createOrderWithinLock_throwsAlreadyPurchased_whenUserBoughtBefore() {
        when(productRepository.findById(1L)).thenReturn(Optional.of(activeProduct()));
        when(orderRepository.existsByUserIdAndProductId(1L, 1L)).thenReturn(true);

        assertThatThrownBy(() -> orderService.createOrderWithinLock("KEY-1", orderRequest()))
                .isInstanceOf(BusinessException.class)
                .extracting(ex -> ((BusinessException) ex).getErrorCode())
                .isEqualTo(ErrorCode.ALREADY_PURCHASED);
    }

    @Test
    void createOrderWithinLock_throwsOutOfStock_whenReservationFails() {
        when(productRepository.findById(1L)).thenReturn(Optional.of(activeProduct()));
        when(orderRepository.existsByUserIdAndProductId(anyLong(), anyLong())).thenReturn(false);
        when(productRepository.reserveStock(anyLong(), anyInt())).thenReturn(0); // 0 rows = out of stock

        assertThatThrownBy(() -> orderService.createOrderWithinLock("KEY-1", orderRequest()))
                .isInstanceOf(BusinessException.class)
                .extracting(ex -> ((BusinessException) ex).getErrorCode())
                .isEqualTo(ErrorCode.OUT_OF_STOCK);
    }

    @Test
    void createOrderWithinLock_createsOrder_whenAllValidationsPasses() {
        when(productRepository.findById(1L)).thenReturn(Optional.of(activeProduct()));
        when(orderRepository.existsByUserIdAndProductId(anyLong(), anyLong())).thenReturn(false);
        when(productRepository.reserveStock(anyLong(), anyInt())).thenReturn(1);

        Order saved = new Order();
        saved.setId(1L);
        saved.setOrderNumber("ORD-001");
        saved.setUserId(1L);
        saved.setProduct(activeProduct());
        saved.setQuantity(1);
        saved.setTotalAmount(100000L);
        saved.setStatus(OrderStatus.PENDING);
        saved.setCreatedAt(LocalDateTime.now());
        saved.setExpiresAt(LocalDateTime.now().plusMinutes(2));
        when(orderRepository.save(any())).thenReturn(saved);

        var result = orderService.createOrderWithinLock("KEY-1", orderRequest());

        assertThat(result.getOrderNumber()).isEqualTo("ORD-001");
        assertThat(result.getStatus()).isEqualTo(OrderStatus.PENDING);
    }

    @Test
    void handlePaymentSuccess_marksOrderConfirmed() {
        Product p = activeProduct();
        Order o = new Order();
        o.setOrderNumber("ORD-001");
        o.setProduct(p);
        o.setQuantity(2);
        o.setStatus(OrderStatus.PAYMENT_PENDING);

        when(orderRepository.findByOrderNumber("ORD-001")).thenReturn(Optional.of(o));
        when(orderRepository.save(any())).thenReturn(o);

        orderService.handlePaymentSuccess("ORD-001");

        assertThat(o.getStatus()).isEqualTo(OrderStatus.CONFIRMED);
        verify(productRepository).confirmSale(1L, 2);
    }

    @Test
    void handlePaymentFailed_releasesStock() {
        Product p = activeProduct();
        Order o = new Order();
        o.setOrderNumber("ORD-001");
        o.setProduct(p);
        o.setQuantity(1);
        o.setStatus(OrderStatus.PAYMENT_PENDING);

        when(orderRepository.findByOrderNumber("ORD-001")).thenReturn(Optional.of(o));
        when(orderRepository.save(any())).thenReturn(o);

        orderService.handlePaymentFailed("ORD-001");

        assertThat(o.getStatus()).isEqualTo(OrderStatus.PAYMENT_FAILED);
        verify(productRepository).releaseStock(1L, 1);
    }
}
