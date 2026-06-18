package com.example.payments;

import com.google.cloud.spring.pubsub.core.PubSubTemplate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * Publishes payment lifecycle events via {@link PubSubTemplate} — the same
 * idiomatic publish path {@code com.example.orders.OrderPublisher} uses.
 */
@Service
public class PaymentPublisher {

    private static final Logger log = LoggerFactory.getLogger(PaymentPublisher.class);

    private final PubSubTemplate pubSubTemplate;

    public PaymentPublisher(PubSubTemplate pubSubTemplate) {
        this.pubSubTemplate = pubSubTemplate;
    }

    public void publishCompleted(Payment payment) {
        log.info("Publishing payment {} to topic {}", payment.id(), PubSubConfig.PAYMENTS_COMPLETED_TOPIC);
        pubSubTemplate.publish(PubSubConfig.PAYMENTS_COMPLETED_TOPIC, payment.toMessage());
    }

    public void publishRefunded(Payment payment) {
        log.info("Publishing refund {} to topic {}", payment.id(), PubSubConfig.PAYMENTS_REFUNDED_TOPIC);
        pubSubTemplate.publish(PubSubConfig.PAYMENTS_REFUNDED_TOPIC, payment.toMessage());
    }
}
