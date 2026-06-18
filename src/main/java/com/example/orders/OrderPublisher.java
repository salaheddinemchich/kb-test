package com.example.orders;

import com.google.cloud.spring.pubsub.core.PubSubTemplate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * Publishes orders to a Pub/Sub topic via {@link PubSubTemplate} — the
 * idiomatic Spring Cloud GCP publish path.
 */
@Service
public class OrderPublisher {

    private static final Logger log = LoggerFactory.getLogger(OrderPublisher.class);

    private final PubSubTemplate pubSubTemplate;

    public OrderPublisher(PubSubTemplate pubSubTemplate) {
        this.pubSubTemplate = pubSubTemplate;
    }

    public void publish(Order order) {
        log.info("Publishing order {} to topic {}", order.id(), PubSubConfig.ORDERS_TOPIC);
        pubSubTemplate.publish(PubSubConfig.ORDERS_TOPIC, order.toMessage());
    }
}
