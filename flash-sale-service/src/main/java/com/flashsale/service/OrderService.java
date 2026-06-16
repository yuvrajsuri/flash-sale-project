package com.flashsale.service;

import com.flashsale.dto.request.CreateOrderRequest;
import com.flashsale.dto.response.OrderResponse;
import com.flashsale.entity.Order;
import com.flashsale.entity.OrderStatus;
import com.flashsale.entity.Product;
import com.flashsale.exception.BusinessException;
import com.flashsale.exception.ErrorCode;
import com.flashsale.repository.OrderRepository;
import com.flashsale.repository.ProductRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderRepository orderRepository;
    private final ProductRepository productRepository;
    private final IdempotencyService idempotencyService;
    private final RedissonClient redissonClient;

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
            // Release reserved_stock — sale is now final, stock is "sold"
            productRepository.releaseStock(order.getProduct().getId(), order.getQuantity());
            log.info("Order {} confirmed", orderNumber);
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
}
