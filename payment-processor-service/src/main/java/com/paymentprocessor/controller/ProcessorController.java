package com.paymentprocessor.controller;

import com.paymentprocessor.dto.request.ForceStatusRequest;
import com.paymentprocessor.dto.response.ProcessorPaymentResponse;
import com.paymentprocessor.kafka.event.PaymentRequestedEvent;
import com.paymentprocessor.repository.ProcessorPaymentRepository;
import com.paymentprocessor.service.PaymentSimulatorService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Profile;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@Profile("!prod")  // force endpoint must never run in production
@RestController
@RequestMapping("/api/processor")
@RequiredArgsConstructor
@Tag(name = "Processor", description = "Payment processor control — for testing only (disabled in prod profile)")
public class ProcessorController {

    private final PaymentSimulatorService paymentSimulatorService;
    private final ProcessorPaymentRepository processorPaymentRepository;

    @PostMapping("/force")
    @Operation(summary = "Force a specific payment outcome (bypasses Kafka, for integration testing)")
    public ResponseEntity<String> forcePayment(@Valid @RequestBody ForceStatusRequest request) {
        paymentSimulatorService.processPayment(new PaymentRequestedEvent(
                request.getOrderId(),
                "PAY-FORCED-" + System.currentTimeMillis(),
                request.getAmount(),
                request.getPaymentMethod(),
                request.getForceStatus()
        ));
        return ResponseEntity.ok("Payment forced with status: " + request.getForceStatus());
    }

    @GetMapping("/payments/{orderId}")
    @Operation(summary = "Get processor's payment record by order ID")
    public ResponseEntity<ProcessorPaymentResponse> getPayment(@PathVariable String orderId) {
        return processorPaymentRepository.findByOrderId(orderId)
                .map(ProcessorPaymentResponse::from)
                .map(ResponseEntity::ok)
                .orElse(ResponseEntity.notFound().build());
    }
}
