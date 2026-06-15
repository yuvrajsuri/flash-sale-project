package com.flashsale.entity;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.LocalDateTime;

@Entity
@Table(name = "products")
@Getter
@Setter
@NoArgsConstructor
public class Product {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false)
    private String name;

    // Stored in smallest currency unit (e.g. paise). Avoids floating point issues.
    @Column(nullable = false)
    private Long price;

    @Column(nullable = false)
    private Integer stock;

    // Tracks how many units are currently reserved (payment in progress)
    @Column(nullable = false)
    private Integer reservedStock = 0;

    @Column(nullable = false)
    private LocalDateTime saleStartTime;

    @Column(nullable = false)
    private LocalDateTime saleEndTime;

    @Column(nullable = false, updatable = false)
    private LocalDateTime createdAt = LocalDateTime.now();
}
