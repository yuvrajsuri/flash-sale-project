package com.flashsale.dto.response;

import com.flashsale.entity.Order;
import com.flashsale.entity.OrderStatus;
import lombok.Builder;
import lombok.Getter;

import java.time.LocalDateTime;

@Getter
@Builder
public class OrderResponse {
    private Long id;
    private String orderNumber;
    private Long userId;
    private Long productId;
    private Integer quantity;
    private Long totalAmount;
    private OrderStatus status;
    private LocalDateTime createdAt;
    private LocalDateTime expiresAt;

    public static OrderResponse from(Order o) {
        return OrderResponse.builder()
                .id(o.getId())
                .orderNumber(o.getOrderNumber())
                .userId(o.getUserId())
                .productId(o.getProduct().getId())
                .quantity(o.getQuantity())
                .totalAmount(o.getTotalAmount())
                .status(o.getStatus())
                .createdAt(o.getCreatedAt())
                .expiresAt(o.getExpiresAt())
                .build();
    }
}
