# pubsub-orders — Altrix migration validation fixture

A **moderately-sized, idiomatic** Spring Cloud GCP Pub/Sub app. Unlike
`test-altrix` (a hand-rolled Pub/Sub *framework* — the hardest possible
input), this is the *normal* case the migrator is designed for: direct,
conventional Pub/Sub usage, just spread across a few cooperating domains
instead of one.

Use it to validate the Altrix pipeline end-to-end on a realistic, multi-topic
project that's still a single deployable.

## Domains (one Spring Boot app, three bounded contexts)

- **`com.example.orders`** — places an order, then reacts when it's paid.
- **`com.example.payments`** — takes payment for every order, and handles refunds.
- **`com.example.notifications`** — consumer-only "client": notifies on payment events, never publishes.

Each domain owns its own message DTOs (`Order`, `OrderCreatedEvent`,
`Payment`, `PaymentCompletedEvent`) even where they describe the same wire
message — intentional duplication, matching how independently-deployed
services would actually share a Pub/Sub contract.

## Choreography

```
POST /orders                 OrderController → OrderPublisher
                                   │
                                   ▼
                         topic: orders.created
                  ┌────────────────┴────────────────┐
                  ▼                                  ▼
   orders.created.processor              orders.created.payments
   (OrderSubscriber, orders)              (PaymentRequestSubscriber, payments)
                                                      │
                                                      ▼
                                       topic: payments.completed
                          ┌───────────────────────────┴───────────────────────────┐
                          ▼                                                       ▼
            payments.completed.orders                              payments.completed.notifications
            (PaymentCompletedSubscriber, orders)                    (NotificationSubscriber, notifications)
            → marks the order PAID                                  → "send" a notification

POST /payments/{orderId}/refund   PaymentController → PaymentPublisher
                                          │
                                          ▼
                              topic: payments.refunded
                                          │
                                          ▼
                          payments.refunded.notifications
                          (NotificationSubscriber, notifications)
```

3 topics, 5 subscriptions, 2 topics with **fan-out to two independent
consumer groups** — a realistic case for the topic→Kafka-topic and
subscription→consumer-group mapping the migration has to get right.

## REST endpoints
- `POST /orders` — place an order (publishes `orders.created`)
- `GET /orders/{id}/status` — `CREATED` or `PAID`
- `GET /payments/{orderId}` — look up the payment taken for an order
- `POST /payments/{orderId}/refund` — refund it (publishes `payments.refunded`)

## What a correct Kafka migration looks like
| Pub/Sub | Kafka |
|---|---|
| `PubSubTemplate` | `KafkaTemplate<String,String>` |
| `pubSubTemplate.publish(topic, payload)` | `kafkaTemplate.send(topic, payload)` |
| `pubSubTemplate.subscribe(sub, handler)` + `ack()` | `@KafkaListener(topics=..., groupId=...)` method |
| `spring-cloud-gcp-starter-pubsub` | `spring-kafka` |
| `spring.cloud.gcp.pubsub.*` | `spring.kafka.*` (bootstrap-servers, consumer.group-id) |
| one subscription per topic per consumer | one `groupId` per topic per consumer — same fan-out shape |

This is the migrator's "style A" (modern Spring Cloud GCP). Expect a near-1:1
file mapping (no framework to delete), so success here = "does the core
transformation hold up across multiple cooperating domains, not just one."

## Run through Altrix
Upload / point Altrix at this project, run the migration, then compare the
output against the table above (and `mvn compile` it).
