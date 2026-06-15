package com.flashsale.repository;

import com.flashsale.entity.Order;
import com.flashsale.entity.OrderStatus;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

public interface OrderRepository extends JpaRepository<Order, Long> {

    Optional<Order> findByOrderNumber(String orderNumber);

    Optional<Order> findByIdempotencyKey(String idempotencyKey);

    boolean existsByUserIdAndProductId(Long userId, Long productId);

    // Used by the expiry scheduler every 30 seconds
    @Query("SELECT o FROM Order o JOIN FETCH o.product " +
           "WHERE o.status = :status AND o.expiresAt < :now")
    List<Order> findExpiredOrders(@Param("status") OrderStatus status,
                                   @Param("now") LocalDateTime now);
}
