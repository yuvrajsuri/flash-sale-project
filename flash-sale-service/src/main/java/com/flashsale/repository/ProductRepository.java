package com.flashsale.repository;

import com.flashsale.entity.Product;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface ProductRepository extends JpaRepository<Product, Long> {

    // Atomically increment reservedStock only if enough stock is available.
    // Returns 1 if updated (success), 0 if not (out of stock). This is our DB-level safety net.
    @Modifying
    @Query("UPDATE Product p SET p.reservedStock = p.reservedStock + :qty " +
           "WHERE p.id = :id AND (p.stock - p.reservedStock) >= :qty")
    int reserveStock(@Param("id") Long id, @Param("qty") int qty);

    // Release reserved stock back to available pool (on payment failure/expiry/cancel of unpaid order)
    @Modifying
    @Query("UPDATE Product p SET p.reservedStock = p.reservedStock - :qty " +
           "WHERE p.id = :id AND p.reservedStock >= :qty")
    int releaseStock(@Param("id") Long id, @Param("qty") int qty);


    // for cancel and refund feature
    @Modifying
    @Query("UPDATE Product p SET p.stock = p.stock - :qty, p.reservedStock = p.reservedStock - :qty " +
           "WHERE p.id = :id AND p.reservedStock >= :qty")
    int confirmSale(@Param("id") Long id, @Param("qty") int qty);

    @Modifying
    @Query("UPDATE Product p SET p.stock = p.stock + :qty WHERE p.id = :id")
    int restoreStock(@Param("id") Long id, @Param("qty") int qty);
}
