package com.flashsale.scheduler;

import com.flashsale.entity.Order;
import com.flashsale.entity.OrderStatus;
import com.flashsale.entity.Product;
import com.flashsale.repository.OrderRepository;
import com.flashsale.service.OrderService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.LocalDateTime;
import java.util.List;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class OrderExpirySchedulerTest {

    @Mock private OrderRepository orderRepository;
    @Mock private OrderService orderService;
    @InjectMocks private OrderExpiryScheduler scheduler;

    @Test
    void expireStaleOrders_callsExpireOrder_forEachExpiredOrder() {
        Product p = new Product(); p.setId(1L);
        Order o1 = new Order(); o1.setId(1L); o1.setProduct(p);
        Order o2 = new Order(); o2.setId(2L); o2.setProduct(p);

        when(orderRepository.findExpiredOrders(
                eq(OrderStatus.PAYMENT_PENDING), any(LocalDateTime.class)))
                .thenReturn(List.of(o1, o2));

        scheduler.expireStaleOrders();

        verify(orderService).expireOrder(o1);
        verify(orderService).expireOrder(o2);
    }

    @Test
    void expireStaleOrders_doesNothing_whenNoExpiredOrders() {
        when(orderRepository.findExpiredOrders(any(), any())).thenReturn(List.of());

        scheduler.expireStaleOrders();

        verify(orderService, never()).expireOrder(any());
    }
}
