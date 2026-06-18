package com.example.orders;

import com.google.cloud.spring.pubsub.core.PubSubTemplate;
import com.google.cloud.spring.pubsub.support.BasicAcknowledgeablePubsubMessage;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * Subscribes to the orders subscription and processes each message, acking
 * on success — the idiomatic Spring Cloud GCP pull subscriber.
 */
@Service
public class OrderSubscriber {

    private static final Logger log = LoggerFactory.getLogger(OrderSubscriber.class);

    private final PubSubTemplate pubSubTemplate;

    public OrderSubscriber(PubSubTemplate pubSubTemplate) {
        this.pubSubTemplate = pubSubTemplate;
    }

    @PostConstruct
    public void start() {
        pubSubTemplate.subscribe(PubSubConfig.ORDERS_SUBSCRIPTION, this::handle);
        log.info("Subscribed to {}", PubSubConfig.ORDERS_SUBSCRIPTION);
    }

    private void handle(BasicAcknowledgeablePubsubMessage message) {
        String payload = message.getPubsubMessage().getData().toStringUtf8();
        Order order = Order.fromMessage(payload);
        log.info("Processing order {} ({} x{})", order.id(), order.product(), order.quantity());
        message.ack();
    }
}
