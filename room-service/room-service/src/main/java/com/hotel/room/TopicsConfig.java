package com.hotel.room;

import com.hotel.room.messaging.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class TopicsConfig {

    @Bean
    public NewTopic roomEventsTopic() {
        return TopicBuilder.name(Topics.ROOM).partitions(3).replicas(3)
                .config("min.insync.replicas", "2").build();
    }
}
