package com.example.payments;

import com.google.cloud.spring.pubsub.core.PubSubTemplate;
import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.UUID;

/**
 * Payments' own consumer group on the orders.created topic — takes payment
 * for every order placed and publishes the result. Pulls via
 * {@link PubSubTemplate#subscribe}, the same idiomatic path
 * {@code com.example.orders.OrderSubscriber} uses.
 */
@Service
public class PaymentRequestSubscriber {

    private static final Logger log = LoggerFactory.getLogger(PaymentRequestSubscriber.class);
    private static final double UNIT_PRICE = 9.99;

    private final PubSubTemplate pubSubTemplate;
    private final PaymentStore paymentStore;
    private final PaymentPublisher paymentPublisher;

    public PaymentRequestSubscriber(PubSubTemplate pubSubTemplate, PaymentStore paymentStore,
                                     PaymentPublisher paymentPublisher) {
        this.pubSubTemplate = pubSubTemplate;
        this.paymentStore = paymentStore;
        this.paymentPublisher = paymentPublisher;
    }

    @PostConstruct
    public void start() {
        pubSubTemplate.subscribe(PubSubConfig.ORDERS_CREATED_SUBSCRIPTION, message -> {
            String payload = message.getPubsubMessage().getData().toStringUtf8();
            OrderCreatedEvent order = OrderCreatedEvent.fromMessage(payload);
            Payment payment = new Payment(UUID.randomUUID().toString(), order.id(),
                    order.quantity() * UNIT_PRICE, "COMPLETED");
            paymentStore.save(payment);
            paymentPublisher.publishCompleted(payment);
            log.info("Took payment {} for order {}", payment.id(), order.id());
            message.ack();
        });
        log.info("Subscribed to {}", PubSubConfig.ORDERS_CREATED_SUBSCRIPTION);
    }
}
