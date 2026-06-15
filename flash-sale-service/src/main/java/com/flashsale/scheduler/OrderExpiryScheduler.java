package com.flashsale.scheduler;

import com.flashsale.entity.Order;
import com.flashsale.entity.OrderStatus;
import com.flashsale.repository.OrderRepository;
import com.flashsale.service.OrderService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;
import java.util.List;

// This job answers: "what if a user initiated payment but never completed it?"
// Every 30 seconds we find orders stuck in PAYMENT_PENDING past their expiresAt,
// mark them EXPIRED, and release their reserved stock back to available.
@Slf4j
@Component
@RequiredArgsConstructor
public class OrderExpiryScheduler {

    private final OrderRepository orderRepository;
    private final OrderService orderService;

    @Scheduled(fixedDelay = 30_000) // runs 30 seconds after the previous run completes
    public void expireStaleOrders() {
        List<Order> expiredOrders = orderRepository.findExpiredOrders(
                OrderStatus.PAYMENT_PENDING, LocalDateTime.now());

        if (!expiredOrders.isEmpty()) {
            log.info("Expiry job: found {} orders to expire", expiredOrders.size());
            expiredOrders.forEach(orderService::expireOrder);
        }
    }
}
