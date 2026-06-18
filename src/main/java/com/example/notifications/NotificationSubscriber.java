package com.example.notifications;

import com.google.cloud.spring.pubsub.core.PubSubTemplate;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * A minimal external-client stand-in: it only consumes, never publishes,
 * representing a notification service (email/SMS) reacting to payment
 * events from its own consumer groups.
 */
@Service
public class NotificationSubscriber {

    private static final Logger log = LoggerFactory.getLogger(NotificationSubscriber.class);

    private final PubSubTemplate pubSubTemplate;

    public NotificationSubscriber(PubSubTemplate pubSubTemplate) {
        this.pubSubTemplate = pubSubTemplate;
    }

    @PostConstruct
    public void start() {
        pubSubTemplate.subscribe(PubSubConfig.PAYMENTS_COMPLETED_SUBSCRIPTION, message -> {
            log.info("Notifying customer: payment completed — {}",
                    message.getPubsubMessage().getData().toStringUtf8());
            message.ack();
        });
        pubSubTemplate.subscribe(PubSubConfig.PAYMENTS_REFUNDED_SUBSCRIPTION, message -> {
            log.info("Notifying customer: payment refunded — {}",
                    message.getPubsubMessage().getData().toStringUtf8());
            message.ack();
        });
        log.info("Subscribed to {} and {}",
                PubSubConfig.PAYMENTS_COMPLETED_SUBSCRIPTION, PubSubConfig.PAYMENTS_REFUNDED_SUBSCRIPTION);
    }
}
