package com.flashsale.service;

import com.flashsale.dto.request.CreateOrderRequest;
import com.flashsale.dto.response.OrderResponse;
import com.flashsale.entity.Order;
import com.flashsale.entity.OrderStatus;
import com.flashsale.entity.Product;
import com.flashsale.exception.BusinessException;
import com.flashsale.exception.ErrorCode;
import com.flashsale.kafka.event.RefundRequestedEvent;
import com.flashsale.kafka.producer.PaymentEventProducer;
import com.flashsale.repository.OrderRepository;
import com.flashsale.repository.PaymentRepository;
import com.flashsale.repository.ProductRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.EnumSet;
import java.util.Set;

import java.time.LocalDateTime;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderRepository orderRepository;
    private final ProductRepository productRepository;
    private final PaymentRepository paymentRepository;
    private final IdempotencyService idempotencyService;
    private final RedissonClient redissonClient;
    private final PaymentEventProducer paymentEventProducer;

    // Only these statuses are cancellable
    private static final Set<OrderStatus> CANCELLABLE_STATUSES = EnumSet.of(
            OrderStatus.PENDING,
            OrderStatus.PAYMENT_PENDING,
            OrderStatus.CONFIRMED
    );

    @Value("${app.order.expiry-minutes:2}")
    private int expiryMinutes;

    private static final String LOCK_PREFIX = "lock:product:";
    private static final String IDEMPOTENCY_PREFIX = "idempotency:order:";

    // Entry point: handles idempotency BEFORE acquiring the lock
    // @Transactional here (not on createOrderWithinLock) because Spring's proxy cannot
    // intercept internal this.createOrderWithinLock() calls (self-invocation limitation).
    @Transactional
    public OrderResponse createOrder(String idempotencyKey, CreateOrderRequest request) {
        String redisKey = IDEMPOTENCY_PREFIX + idempotencyKey;

        // 1. Check if same key with different payload → reject
        idempotencyService.validatePayloadHash(redisKey, request);

        // 2. Check if already processed → return cached response
        Optional<OrderResponse> existing = idempotencyService.getExistingResponse(redisKey, OrderResponse.class);
        if (existing.isPresent()) {
            log.info("Returning cached idempotent response for key: {}", idempotencyKey);
            return existing.get();
        }

        // 3. Acquire distributed lock on the specific product
        // WHY: Without this, 50 threads all see "stock=10" and all try to reserve
        // The lock ensures only ONE thread at a time does the check-and-reserve
        RLock lock = redissonClient.getLock(LOCK_PREFIX + request.getProductId());
        try {
            boolean acquired = lock.tryLock(3, 5, TimeUnit.SECONDS);
            if (!acquired) {
                throw new BusinessException(ErrorCode.STOCK_RESERVATION_FAILED);
            }

            OrderResponse response = createOrderWithinLock(idempotencyKey, request);
            idempotencyService.saveResponse(redisKey, request, response);
            return response;

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new BusinessException(ErrorCode.STOCK_RESERVATION_FAILED);
        } finally {
            // Always release the lock, even if an exception was thrown
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    // All critical business logic runs inside the lock (participates in the outer @Transactional)
    public OrderResponse createOrderWithinLock(String idempotencyKey, CreateOrderRequest request) {
        Product product = productRepository.findById(request.getProductId())
                .orElseThrow(() -> new BusinessException(ErrorCode.PRODUCT_NOT_FOUND));

        // Validate sale window
        LocalDateTime now = LocalDateTime.now();
        if (now.isBefore(product.getSaleStartTime()) || now.isAfter(product.getSaleEndTime())) {
            throw new BusinessException(ErrorCode.SALE_NOT_ACTIVE);
        }

        // One purchase per user per product
        if (orderRepository.existsByUserIdAndProductId(request.getUserId(), request.getProductId())) {
            throw new BusinessException(ErrorCode.ALREADY_PURCHASED);
        }

        // Reserve stock atomically — returns 0 if out of stock (DB-level guard)
        int updated = productRepository.reserveStock(request.getProductId(), request.getQuantity());
        if (updated == 0) {
            throw new BusinessException(ErrorCode.OUT_OF_STOCK);
        }

        Order order = new Order();
        order.setOrderNumber("ORD-" + System.currentTimeMillis());
        order.setUserId(request.getUserId());
        order.setProduct(product);
        order.setQuantity(request.getQuantity());
        order.setTotalAmount(product.getPrice() * request.getQuantity());
        order.setStatus(OrderStatus.PENDING);
        order.setIdempotencyKey(idempotencyKey);
        order.setExpiresAt(LocalDateTime.now().plusMinutes(expiryMinutes));

        return OrderResponse.from(orderRepository.save(order));
    }

    @Transactional(readOnly = true)
    public OrderResponse getOrder(Long id) {
        return orderRepository.findById(id)
                .map(OrderResponse::from)
                .orElseThrow(() -> new BusinessException(ErrorCode.ORDER_NOT_FOUND));
    }

    // Called by the expiry scheduler
    @Transactional
    public void expireOrder(Order order) {
        order.setStatus(OrderStatus.EXPIRED);
        orderRepository.save(order);
        productRepository.releaseStock(order.getProduct().getId(), order.getQuantity());
        log.info("Expired order {} and released {} units of product {}",
                order.getOrderNumber(), order.getQuantity(), order.getProduct().getId());
    }

    // Called when Kafka delivers payment.success
    @Transactional
    public void handlePaymentSuccess(String orderNumber) {
        orderRepository.findByOrderNumber(orderNumber).ifPresent(order -> {
            if (order.getStatus() != OrderStatus.PAYMENT_PENDING) return; // idempotency guard
            order.setStatus(OrderStatus.CONFIRMED);
            orderRepository.save(order);
            // confirmSale: permanently reduces stock AND releases reservedStock
            // This is different from releaseStock which only releases the reservation
            productRepository.confirmSale(order.getProduct().getId(), order.getQuantity());
            log.info("Order {} confirmed, stock permanently sold", orderNumber);
        });
    }

    // Called when Kafka delivers payment.failed
    @Transactional
    public void handlePaymentFailed(String orderNumber) {
        orderRepository.findByOrderNumber(orderNumber).ifPresent(order -> {
            if (order.getStatus() != OrderStatus.PAYMENT_PENDING) return; // idempotency guard
            order.setStatus(OrderStatus.PAYMENT_FAILED);
            orderRepository.save(order);
            productRepository.releaseStock(order.getProduct().getId(), order.getQuantity());
            log.info("Order {} marked PAYMENT_FAILED, stock released", orderNumber);
        });
    }

    // Cancel endpoint entry point — handles all three cancellable states
    @Transactional
    public OrderResponse cancelOrder(String orderNumber) {
        Order order = orderRepository.findByOrderNumber(orderNumber)
                .orElseThrow(() -> new BusinessException(ErrorCode.ORDER_NOT_FOUND));

        if (!CANCELLABLE_STATUSES.contains(order.getStatus())) {
            throw new BusinessException(ErrorCode.CANCEL_NOT_ALLOWED,
                    "Cannot cancel order in status: " + order.getStatus());
        }

        if (order.getStatus() == OrderStatus.CONFIRMED) {
            // Payment was already taken — must refund via payment-processor
            return initiateRefund(order);
        } else {
            // PENDING or PAYMENT_PENDING — no money moved yet, cancel immediately
            return cancelImmediately(order);
        }
    }

    // For PENDING / PAYMENT_PENDING — no payment to refund, just free the stock
    private OrderResponse cancelImmediately(Order order) {
        order.setStatus(OrderStatus.CANCELLED);
        orderRepository.save(order);
        productRepository.releaseStock(order.getProduct().getId(), order.getQuantity());
        log.info("Order {} cancelled immediately (no payment taken)", order.getOrderNumber());
        return OrderResponse.from(order);
    }

    // For CONFIRMED — payment was taken, publish refund.requested to Kafka
    private OrderResponse initiateRefund(Order order) {
        order.setStatus(OrderStatus.REFUND_PENDING);
        orderRepository.save(order);

        // Look up the payment record to get paymentNumber for the event
        String paymentId = paymentRepository.findByOrderId(order.getId())
                .map(p -> p.getPaymentNumber())
                .orElseThrow(() -> new BusinessException(ErrorCode.REFUND_NOT_FOUND));

        paymentEventProducer.publishRefundRequested(RefundRequestedEvent.builder()
                .orderId(order.getOrderNumber())
                .paymentId(paymentId)
                .amount(order.getTotalAmount())
                .build());

        log.info("Order {} moved to REFUND_PENDING, refund.requested published", order.getOrderNumber());
        return OrderResponse.from(order);
    }

    // Called when Kafka delivers refund.success from payment-processor
    @Transactional
    public void handleRefundSuccess(String orderNumber) {
        orderRepository.findByOrderNumber(orderNumber).ifPresent(order -> {
            if (order.getStatus() != OrderStatus.REFUND_PENDING) return; // idempotency guard
            order.setStatus(OrderStatus.REFUNDED);
            orderRepository.save(order);
            // Restore the stock that was permanently sold — the item is back in inventory
            productRepository.restoreStock(order.getProduct().getId(), order.getQuantity());
            log.info("Order {} refunded, stock restored", orderNumber);
        });
    }

    // Called when Kafka delivers refund.failed from payment-processor
    @Transactional
    public void handleRefundFailed(String orderNumber) {
        orderRepository.findByOrderNumber(orderNumber).ifPresent(order -> {
            if (order.getStatus() != OrderStatus.REFUND_PENDING) return; // idempotency guard
            // Revert back to CONFIRMED — refund failed, order is still valid
            order.setStatus(OrderStatus.CONFIRMED);
            orderRepository.save(order);
            log.warn("Refund FAILED for order {} — reverted to CONFIRMED, ops investigation needed",
                    orderNumber);
        });
    }
}
