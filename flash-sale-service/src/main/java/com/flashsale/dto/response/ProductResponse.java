package com.flashsale.dto.response;

import com.flashsale.entity.Product;
import lombok.Builder;
import lombok.Getter;

import java.time.LocalDateTime;

@Getter
@Builder
public class ProductResponse {
    private Long id;
    private String name;
    private Long price;
    private Integer stock;
    private Integer availableStock;
    private LocalDateTime saleStartTime;
    private LocalDateTime saleEndTime;

    public static ProductResponse from(Product p) {
        return ProductResponse.builder()
                .id(p.getId())
                .name(p.getName())
                .price(p.getPrice())
                .stock(p.getStock())
                .availableStock(p.getStock() - p.getReservedStock())
                .saleStartTime(p.getSaleStartTime())
                .saleEndTime(p.getSaleEndTime())
                .build();
    }
}
