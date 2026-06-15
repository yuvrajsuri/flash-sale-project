package com.flashsale.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.flashsale.exception.BusinessException;
import com.flashsale.exception.ErrorCode;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.Optional;

// How idempotency works:
// Key: "idempotency:order:ABC123"
// We store two Redis entries per key:
//   :response -> the full response JSON (returned on duplicate requests)
//   :hash     -> hash of the original request payload (used to detect key-reuse with different payload)
@Slf4j
@Service
@RequiredArgsConstructor
public class IdempotencyService {

    private final RedisTemplate<String, Object> redisTemplate;
    private final ObjectMapper objectMapper;

    @Value("${app.idempotency.ttl-hours:24}")
    private long ttlHours;

    private static final String RESPONSE_SUFFIX = ":response";
    private static final String HASH_SUFFIX = ":hash";

    public <T> Optional<T> getExistingResponse(String key, Class<T> responseType) {
        Object cached = redisTemplate.opsForValue().get(key + RESPONSE_SUFFIX);
        if (cached == null) return Optional.empty();
        return Optional.of(objectMapper.convertValue(cached, responseType));
    }

    // Throws IDEMPOTENCY_CONFLICT if the same key is reused with a different request body
    public void validatePayloadHash(String key, Object request) {
        String newHash = computeHash(request);
        String existingHash = (String) redisTemplate.opsForValue().get(key + HASH_SUFFIX);
        if (existingHash != null && !existingHash.equals(newHash)) {
            log.warn("Idempotency key reused with different payload: {}", key);
            throw new BusinessException(ErrorCode.IDEMPOTENCY_CONFLICT);
        }
    }

    public void saveResponse(String key, Object request, Object response) {
        Duration ttl = Duration.ofHours(ttlHours);
        redisTemplate.opsForValue().set(key + RESPONSE_SUFFIX, response, ttl);
        redisTemplate.opsForValue().set(key + HASH_SUFFIX, computeHash(request), ttl);
        log.debug("Saved idempotency response for key: {}", key);
    }

    private String computeHash(Object obj) {
        try {
            return String.valueOf(objectMapper.writeValueAsString(obj).hashCode());
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Failed to serialize request for hashing", e);
        }
    }
}
