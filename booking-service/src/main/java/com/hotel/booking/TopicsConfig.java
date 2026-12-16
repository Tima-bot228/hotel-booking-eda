package com.hotel.booking;

import com.hotel.booking.messaging.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/** booking-service owns the topic it produces to. */
@Configuration
public class TopicsConfig {

    @Bean
    public NewTopic bookingEventsTopic() {
        return TopicBuilder.name(Topics.BOOKING)
                .partitions(3)                       // partitioning: key = bookingId -> hash -> partition
                .replicas(3)                         // replication: leader + 2 followers on other brokers
                .config("min.insync.replicas", "2")  // with acks=all a write needs 2 brokers to confirm
                .build();
    }
}
