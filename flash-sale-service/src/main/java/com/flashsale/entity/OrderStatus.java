package com.flashsale.entity;

public enum OrderStatus {
    PENDING,
    PAYMENT_PENDING,
    PAYMENT_SUCCESS,
    CONFIRMED,
    PAYMENT_FAILED,
    FAILED,
    EXPIRED,
    CANCELLED,        
    REFUND_PENDING,   
    REFUNDED          
}
