package com.flashsale.config;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

// Kafka concepts explained:
// - Topic: a named queue/channel (like a Slack channel for messages)
// - Partition: a topic can be split into partitions for parallelism (3 partitions = 3 consumers can read in parallel)
// - DLQ (Dead Letter Queue): a special topic where messages go after failing all retries
// - DefaultErrorHandler: Spring's built-in retry + DLQ router
@Slf4j
@Configuration
public class KafkaConfig {

    @Value("${app.kafka.topics.payment-requested}") private String paymentRequested;
    @Value("${app.kafka.topics.payment-success}") private String paymentSuccess;
    @Value("${app.kafka.topics.payment-failed}") private String paymentFailed;
    @Value("${app.kafka.topics.payment-requested-dlq}") private String paymentRequestedDlq;
    @Value("${app.kafka.topics.payment-result-dlq}") private String paymentResultDlq;

        // Topics for refund Beans
    @Value("${app.kafka.topics.refund-requested}") private String refundRequested;
    @Value("${app.kafka.topics.refund-success}") private String refundSuccess;
    @Value("${app.kafka.topics.refund-failed}") private String refundFailed;
    @Value("${app.kafka.topics.refund-result-dlq}") private String refundResultDlq;

    @Bean public NewTopic paymentRequestedTopic() {
        return TopicBuilder.name(paymentRequested).partitions(3).replicas(1).build();
    }
    @Bean public NewTopic paymentSuccessTopic() {
        return TopicBuilder.name(paymentSuccess).partitions(3).replicas(1).build();
    }
    @Bean public NewTopic paymentFailedTopic() {
        return TopicBuilder.name(paymentFailed).partitions(3).replicas(1).build();
    }
    @Bean public NewTopic paymentRequestedDlqTopic() {
        return TopicBuilder.name(paymentRequestedDlq).partitions(1).replicas(1).build();
    }
    @Bean public NewTopic paymentResultDlqTopic() {
        return TopicBuilder.name(paymentResultDlq).partitions(1).replicas(1).build();
    }

    // Topics for refund 
    @Bean public NewTopic refundRequestedTopic() {
        return TopicBuilder.name(refundRequested).partitions(3).replicas(1).build();
    }
    @Bean public NewTopic refundSuccessTopic() {
        return TopicBuilder.name(refundSuccess).partitions(3).replicas(1).build();
    }
    @Bean public NewTopic refundFailedTopic() {
        return TopicBuilder.name(refundFailed).partitions(3).replicas(1).build();
    }
    @Bean public NewTopic refundResultDlqTopic() {
        return TopicBuilder.name(refundResultDlq).partitions(1).replicas(1).build();
    }

    // Retry 3 times (1 second apart), then route to DLQ
    @Bean
    public DefaultErrorHandler errorHandler(KafkaTemplate<String, Object> kafkaTemplate) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate,
                (record, ex) -> {
                    log.error("Routing failed message to DLQ. Topic: {}, Key: {}, Error: {}",
                            record.topic(), record.key(), ex.getMessage());
                    return new TopicPartition(record.topic() + ".DLQ", 0);
                });
        return new DefaultErrorHandler(recoverer, new FixedBackOff(1000L, 3L));
    }
}
