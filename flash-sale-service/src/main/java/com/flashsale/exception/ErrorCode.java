package com.flashsale.exception;

import lombok.Getter;
import org.springframework.http.HttpStatus;

@Getter
public enum ErrorCode {
    PRODUCT_NOT_FOUND("PRODUCT_NOT_FOUND", "Product not found", HttpStatus.NOT_FOUND),
    ORDER_NOT_FOUND("ORDER_NOT_FOUND", "Order not found", HttpStatus.NOT_FOUND),
    PAYMENT_NOT_FOUND("PAYMENT_NOT_FOUND", "Payment not found", HttpStatus.NOT_FOUND),
    SALE_NOT_ACTIVE("SALE_NOT_ACTIVE", "Sale is not currently active", HttpStatus.BAD_REQUEST),
    OUT_OF_STOCK("OUT_OF_STOCK", "Product is out of stock", HttpStatus.CONFLICT),
    ALREADY_PURCHASED("ALREADY_PURCHASED", "User has already purchased this product", HttpStatus.CONFLICT),
    IDEMPOTENCY_CONFLICT("IDEMPOTENCY_CONFLICT", "Same idempotency key submitted with different payload", HttpStatus.CONFLICT),
    INVALID_ORDER_STATUS("INVALID_ORDER_STATUS", "Order is not in a valid state for this operation", HttpStatus.BAD_REQUEST),
    PAYMENT_AMOUNT_MISMATCH("PAYMENT_AMOUNT_MISMATCH", "Payment amount does not match order amount", HttpStatus.BAD_REQUEST),
    DUPLICATE_PAYMENT("DUPLICATE_PAYMENT", "Payment already exists for this order", HttpStatus.CONFLICT),
    STOCK_RESERVATION_FAILED("STOCK_RESERVATION_FAILED", "Failed to reserve stock, please retry", HttpStatus.CONFLICT),
    CANCEL_NOT_ALLOWED("CANCEL_NOT_ALLOWED", "Order cannot be cancelled in its current status", HttpStatus.BAD_REQUEST),
    REFUND_NOT_FOUND("REFUND_NOT_FOUND", "No refundable payment found for this order", HttpStatus.NOT_FOUND);

    private final String code;
    private final String message;
    private final HttpStatus httpStatus;

    ErrorCode(String code, String message, HttpStatus httpStatus) {
        this.code = code;
        this.message = message;
        this.httpStatus = httpStatus;
    }
}
