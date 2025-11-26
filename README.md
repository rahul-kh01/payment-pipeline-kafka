

# 🚀 Real-Time Payment Processing Pipeline (Kafka + Spring Boot)

This project implements a **real-time, event-driven payment pipeline** inspired by Stripe, Razorpay, and PayPal.
It demonstrates how modern payment systems process transactions at scale using **Kafka-based workflows**, resilient event choreography, and asynchronous microservice-style processing.

The pipeline models the full lifecycle of a payment:
**Initiation → Validation → Fraud Check → Authorization/Decline → Notifications → DLQ Recovery**

---

## 🔧 **Tech Stack**

* **Spring Boot (Java 17)**
* **Apache Kafka (KRaft mode)**
* Kafka Producers & Consumers
* Kafka JSON Serializer / Deserializer
* Spring Web, Lombok
* DLQ (Dead Letter Queue) Handling

---

## 🧩 **Key Features Implemented**

✔ Event-driven payment workflow
✔ Multi-topic pipeline with 7 Kafka topics
✔ Producers/consumers using JSON events
✔ Validation logic
✔ Fraud detection scoring
✔ Authorization simulation (bank approve/decline)
✔ Notification service for final status
✔ DLQ handling for invalid or failed events
✔ Partitioned topics for horizontal scalability
✔ Idempotent processing across pipeline stages

---

## 🏗️ **Architecture Overview**

Each step in the pipeline is powered by a dedicated Kafka topic:

```
payment-initiated
payment-validated
payment-fraud-check
payment-authorized
payment-declined
payment-notifications
payment-dlq
```

* All primary topics use **3 partitions** → supports high throughput and parallel consumption
* DLQ uses **1 partition** → ensures deterministic error handling

---

## ⚙️ **How It Works (Event Flow)**

1️⃣ **Payment Initiated**
A user triggers a payment → published to `payment-initiated`.

2️⃣ **Validation Service**
Validates fields, amount, and payload integrity.

* Valid → `payment-validated`
* Invalid → `payment-dlq`

3️⃣ **Fraud Detection Service**
Assigns a risk score and forwards the event to `payment-fraud-check`.

4️⃣ **Payment Processor**
Simulates bank authorization/decline logic.

* Approved → `payment-authorized`
* Declined → `payment-declined`

5️⃣ **Notification Service**
Sends a final status message (success or failure) to `payment-notifications`.

6️⃣ **DLQ Handler**
Captures malformed, rejected, or failed events for offline analysis or replay.

This design ensures **loose coupling**, **horizontal scalability**, and **resilient payment flow**.

---

## ⚡ **Why Kafka?**

Kafka provides the foundation for building financial-grade payment pipelines:

* High throughput for millions of transactions
* Guaranteed ordering through partition keys
* At-least-once + exactly-once semantics
* Consumer groups for parallel processing
* Topic-based workflow orchestration
* Durable, fault-tolerant event storage
* Built-in retry and DLQ patterns

These properties make Kafka an ideal fit for mission-critical systems like payments.

---

## 🧠 **What I Learned**

This project strengthened my knowledge of:

* Kafka topic modeling and partition strategy
* Producer/consumer lifecycle
* Event-driven microservice patterns
* Idempotent state transitions
* DLQ routing and recovery
* Designing resilient, fault-tolerant pipelines
* How real payment gateways orchestrate multi-step workflows asynchronously

---

## 📌 **Why This Project Matters**

Modern payment systems must be:

* **Reliable** — events should never be lost
* **Fast** — parallel processing across partitions
* **Safe** — fraud detection + controlled state changes
* **Scalable** — handle spikes in transactions instantly

This project demonstrates these concepts in a clean, production-inspired architecture.

---
