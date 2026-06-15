package com.paymentprocessor.dto.request;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;
import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
public class ForceStatusRequest {

    @NotBlank(message = "orderId is required")
    private String orderId;

    @NotNull(message = "amount is required")
    @Positive(message = "amount must be positive")
    private Long amount;

    @NotBlank(message = "paymentMethod is required")
    private String paymentMethod;

    @NotBlank
    @Pattern(regexp = "SUCCESS|FAILED", message = "forceStatus must be SUCCESS or FAILED")
    private String forceStatus;
}
