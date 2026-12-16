package dev.raulh.workforcesync.consumer.dlt;

import dev.raulh.workforcesync.consumer.config.ConsumerProperties;
import dev.raulh.workforcesync.consumer.listener.PoisonEventException;
import dev.raulh.workforcesync.contract.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;

/**
 * Transient failures (a database blip) are retried with exponential backoff. Poison records and
 * anything still failing after the retries go to {@code <topic>.DLT} on the same partition, so the
 * main partition keeps flowing instead of blocking every employee behind one bad record.
 */
@Configuration
public class KafkaErrorHandlingConfig {

    public static final String DLT_SUFFIX = ".DLT";

    public static String deadLetterTopicFor(String topic) {
        return topic + DLT_SUFFIX;
    }

    @Bean
    DefaultErrorHandler kafkaErrorHandler(KafkaOperations<Object, Object> template, ConsumerProperties properties) {
        var recoverer = new DeadLetterPublishingRecoverer(template,
                (record, ex) -> new TopicPartition(deadLetterTopicFor(record.topic()), record.partition()));

        var retry = properties.retry();
        var backOff = new ExponentialBackOff(retry.initialInterval().toMillis(), retry.multiplier());
        backOff.setMaxElapsedTime(retry.maxElapsed().toMillis());

        var handler = new DefaultErrorHandler(recoverer, backOff);
        handler.addNotRetryableExceptions(PoisonEventException.class);
        return handler;
    }

    @Bean
    KafkaAdmin.NewTopics deadLetterTopics(ConsumerProperties properties) {
        var topic = properties.topics();
        return new KafkaAdmin.NewTopics(Topics.ALL.stream()
                .map(name -> TopicBuilder.name(deadLetterTopicFor(name))
                        .partitions(topic.partitions())
                        .replicas(topic.replicationFactor())
                        .build())
                .toArray(NewTopic[]::new));
    }
}
