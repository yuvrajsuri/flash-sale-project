package com.flashsale.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.flashsale.dto.request.CreateOrderRequest;
import com.flashsale.exception.BusinessException;
import com.flashsale.exception.ErrorCode;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.util.Optional;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class IdempotencyServiceTest {

    @Mock private RedisTemplate<String, Object> redisTemplate;
    @Mock private ValueOperations<String, Object> valueOps;

    private IdempotencyService service;

    @BeforeEach
    void setUp() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());
        mapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        service = new IdempotencyService(redisTemplate, mapper);
        when(redisTemplate.opsForValue()).thenReturn(valueOps);
    }

    @Test
    void getExistingResponse_returnsEmpty_whenKeyNotFound() {
        when(valueOps.get(anyString())).thenReturn(null);

        Optional<CreateOrderRequest> result = service.getExistingResponse("key123", CreateOrderRequest.class);

        assertThat(result).isEmpty();
    }

    @Test
    void validatePayloadHash_throwsConflict_whenSameKeyDifferentPayload() {
        // First request has userId=1
        CreateOrderRequest req1 = new CreateOrderRequest();
        req1.setUserId(1L); req1.setProductId(1L); req1.setQuantity(1);

        // Second request has userId=2 — different payload, same key
        CreateOrderRequest req2 = new CreateOrderRequest();
        req2.setUserId(2L); req2.setProductId(1L); req2.setQuantity(1);

        // Compute and store hash for req1
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());
        String hash1;
        try { hash1 = String.valueOf(mapper.writeValueAsString(req1).hashCode()); }
        catch (Exception e) { throw new RuntimeException(e); }

        when(valueOps.get(contains(":hash"))).thenReturn(hash1);

        // Validate req2 against the stored hash — should throw
        assertThatThrownBy(() -> service.validatePayloadHash("key123", req2))
                .isInstanceOf(BusinessException.class)
                .extracting(ex -> ((BusinessException) ex).getErrorCode())
                .isEqualTo(ErrorCode.IDEMPOTENCY_CONFLICT);
    }

    @Test
    void validatePayloadHash_doesNotThrow_whenSameKeyAndSamePayload() {
        CreateOrderRequest req = new CreateOrderRequest();
        req.setUserId(1L); req.setProductId(1L); req.setQuantity(1);

        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());
        String hash;
        try { hash = String.valueOf(mapper.writeValueAsString(req).hashCode()); }
        catch (Exception e) { throw new RuntimeException(e); }

        when(valueOps.get(contains(":hash"))).thenReturn(hash);

        assertThatNoException().isThrownBy(() -> service.validatePayloadHash("key123", req));
    }

    @Test
    void saveResponse_storesResponseAndHash() {
        CreateOrderRequest req = new CreateOrderRequest();
        req.setUserId(1L); req.setProductId(1L); req.setQuantity(1);

        service.saveResponse("key123", req, "response-object");

        verify(valueOps, times(2)).set(anyString(), any(), any());
    }
}
