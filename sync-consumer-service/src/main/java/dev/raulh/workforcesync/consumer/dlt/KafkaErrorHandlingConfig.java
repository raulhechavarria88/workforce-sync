package dev.raulh.workforcesync.consumer.dlt;

import dev.raulh.workforcesync.consumer.employee.UnsupportedEventException;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;
import tools.jackson.core.JacksonException;

/**
 * Transient failures (database blip) are retried with backoff. Poison messages and anything that
 * still fails after the retries go to {@code <topic>.DLT} on the same partition, so the main
 * partition keeps flowing instead of blocking every employee behind one bad record.
 */
@Configuration
public class KafkaErrorHandlingConfig {

    public static final String DLT_SUFFIX = ".DLT";

    @Bean
    DefaultErrorHandler kafkaErrorHandler(KafkaOperations<Object, Object> template,
                                          @Value("${workforce-sync.retry.max-elapsed:30s}") java.time.Duration maxElapsed) {
        var recoverer = new DeadLetterPublishingRecoverer(template,
                (record, ex) -> new TopicPartition(record.topic() + DLT_SUFFIX, record.partition()));

        var backOff = new ExponentialBackOff(500, 2.0);
        backOff.setMaxElapsedTime(maxElapsed.toMillis());

        var handler = new DefaultErrorHandler(recoverer, backOff);
        handler.addNotRetryableExceptions(UnsupportedEventException.class, JacksonException.class,
                IllegalArgumentException.class);
        return handler;
    }
}
