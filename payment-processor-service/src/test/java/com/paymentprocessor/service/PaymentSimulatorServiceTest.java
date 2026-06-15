package com.paymentprocessor.service;

import com.paymentprocessor.entity.ProcessorPayment;
import com.paymentprocessor.entity.ProcessorPaymentStatus;
import com.paymentprocessor.kafka.event.PaymentRequestedEvent;
import com.paymentprocessor.kafka.producer.PaymentResultProducer;
import com.paymentprocessor.repository.ProcessorPaymentRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class PaymentSimulatorServiceTest {

    @Mock private ProcessorPaymentRepository processorPaymentRepository;
    @Mock private PaymentResultProducer paymentResultProducer;

    private PaymentSimulatorService service;

    @BeforeEach
    void setUp() {
        service = new PaymentSimulatorService(processorPaymentRepository, paymentResultProducer);
    }

    @Test
    void processPayment_skips_whenDuplicateOrderId() {
        // Simulate orderId already exists in DB
        when(processorPaymentRepository.findByOrderId("ORD-001"))
                .thenReturn(Optional.of(new ProcessorPayment()));

        service.processPayment(new PaymentRequestedEvent("ORD-001", "PAY-001", 100L, "UPI", null));

        verify(processorPaymentRepository, never()).save(any());
        verify(paymentResultProducer, never()).publishSuccess(any());
        verify(paymentResultProducer, never()).publishFailed(any());
    }

    @Test
    void processPayment_forceSuccess_publishesSuccess() {
        when(processorPaymentRepository.findByOrderId(anyString())).thenReturn(Optional.empty());
        when(processorPaymentRepository.save(any())).thenAnswer(i -> i.getArgument(0));

        service.processPayment(new PaymentRequestedEvent("ORD-001", "PAY-001", 100L, "UPI", "SUCCESS"));

        ArgumentCaptor<ProcessorPayment> captor = ArgumentCaptor.forClass(ProcessorPayment.class);
        verify(processorPaymentRepository).save(captor.capture());
        assertThat(captor.getValue().getStatus()).isEqualTo(ProcessorPaymentStatus.SUCCESS);
        verify(paymentResultProducer).publishSuccess(any());
        verify(paymentResultProducer, never()).publishFailed(any());
    }

    @Test
    void processPayment_forceFailed_publishesFailed() {
        when(processorPaymentRepository.findByOrderId(anyString())).thenReturn(Optional.empty());
        when(processorPaymentRepository.save(any())).thenAnswer(i -> i.getArgument(0));

        service.processPayment(new PaymentRequestedEvent("ORD-001", "PAY-001", 100L, "UPI", "FAILED"));

        ArgumentCaptor<ProcessorPayment> captor = ArgumentCaptor.forClass(ProcessorPayment.class);
        verify(processorPaymentRepository).save(captor.capture());
        assertThat(captor.getValue().getStatus()).isEqualTo(ProcessorPaymentStatus.FAILED);
        verify(paymentResultProducer).publishFailed(any());
        verify(paymentResultProducer, never()).publishSuccess(any());
    }
}
