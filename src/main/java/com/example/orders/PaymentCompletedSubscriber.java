package com.example.orders;

import com.google.cloud.spring.pubsub.core.PubSubTemplate;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * Reacts to payment completion by marking the order PAID — orders' own
 * consumer group on the payments.completed topic, alongside payments
 * domain's {@code NotificationSubscriber}.
 */
@Service
public class PaymentCompletedSubscriber {

    private static final Logger log = LoggerFactory.getLogger(PaymentCompletedSubscriber.class);

    private final PubSubTemplate pubSubTemplate;
    private final OrderStore orderStore;

    public PaymentCompletedSubscriber(PubSubTemplate pubSubTemplate, OrderStore orderStore) {
        this.pubSubTemplate = pubSubTemplate;
        this.orderStore = orderStore;
    }

    @PostConstruct
    public void start() {
        pubSubTemplate.subscribe(PubSubConfig.PAYMENTS_COMPLETED_SUBSCRIPTION, message -> {
            String payload = message.getPubsubMessage().getData().toStringUtf8();
            PaymentCompletedEvent event = PaymentCompletedEvent.fromMessage(payload);
            orderStore.markPaid(event.orderId());
            log.info("Order {} marked PAID (payment {})", event.orderId(), event.paymentId());
            message.ack();
        });
        log.info("Subscribed to {}", PubSubConfig.PAYMENTS_COMPLETED_SUBSCRIPTION);
    }
}
