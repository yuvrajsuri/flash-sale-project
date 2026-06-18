package com.flashsale.entity;

public enum OrderStatus {
    PENDING,
    PAYMENT_PENDING,
    PAYMENT_SUCCESS,
    CONFIRMED,
    PAYMENT_FAILED,
    FAILED,
    EXPIRED,
    CANCELLED,        // cancelled before payment was confirmed
    REFUND_PENDING,   // cancellation of a confirmed order — awaiting refund from processor
    REFUNDED          // refund successfully processed
}
