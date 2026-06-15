package com.paymentprocessor.repository;

import com.paymentprocessor.entity.ProcessorPayment;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;

public interface ProcessorPaymentRepository extends JpaRepository<ProcessorPayment, Long> {
    Optional<ProcessorPayment> findByOrderId(String orderId);
}
