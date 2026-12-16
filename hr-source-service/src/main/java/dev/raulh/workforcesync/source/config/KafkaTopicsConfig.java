package dev.raulh.workforcesync.source.config;

import dev.raulh.workforcesync.contract.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

/** The source owns its topics. Created on startup if missing; existing topics are left as they are. */
@Configuration
public class KafkaTopicsConfig {

    @Bean
    KafkaAdmin.NewTopics workforceTopics(SourceProperties properties) {
        var topic = properties.topics();
        return new KafkaAdmin.NewTopics(Topics.ALL.stream()
                .map(name -> TopicBuilder.name(name)
                        .partitions(topic.partitions())
                        .replicas(topic.replicationFactor())
                        .build())
                .toArray(NewTopic[]::new));
    }
}
