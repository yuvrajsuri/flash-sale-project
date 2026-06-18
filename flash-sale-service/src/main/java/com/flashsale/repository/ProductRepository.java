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

    // On payment confirmed: permanently sell the units (stock-- and reservedStock--)
    // After this, availableStock = stock - reservedStock reflects true remaining inventory
    @Modifying
    @Query("UPDATE Product p SET p.stock = p.stock - :qty, p.reservedStock = p.reservedStock - :qty " +
           "WHERE p.id = :id AND p.reservedStock >= :qty")
    int confirmSale(@Param("id") Long id, @Param("qty") int qty);

    // On refund success: restore the sold units back to available inventory
    @Modifying
    @Query("UPDATE Product p SET p.stock = p.stock + :qty WHERE p.id = :id")
    int restoreStock(@Param("id") Long id, @Param("qty") int qty);
}
