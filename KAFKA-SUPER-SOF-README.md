# Apache Kafka in Super SOF — Complete Technical Guide

> **Audience:** Supervisor / Technical Lead / Architecture Review Board  
> **Project:** Super SOF Microservices (Fawry SOF Refactor)  
> **Platform:** Red Hat AMQ Streams 2.7 (Strimzi 0.40.x) on OpenShift 4.12–4.16  
> **Stack:** Spring Boot 3.x, Java 21, Oracle 19c, gRPC, Kafka (via shared-kernel)  
> **Last Updated:** May 2026

---

## Table of Contents

1. [What is Apache Kafka?](#1-what-is-apache-kafka)
2. [Why Kafka for Super SOF?](#2-why-kafka-for-super-sof)
3. [Architecture Overview](#3-architecture-overview)
4. [Red Hat AMQ Streams on OpenShift](#4-red-hat-amq-streams-on-openshift)
5. [KRaft vs ZooKeeper — Cluster Metadata Mode](#5-kraft-vs-zookeeper--cluster-metadata-mode)
6. [Kafka Node Pools](#6-kafka-node-pools)
7. [Super SOF Kafka Topic Catalogue](#7-super-sof-kafka-topic-catalogue)
8. [How Services Use Kafka (shared-kernel)](#8-how-services-use-kafka-shared-kernel)
9. [Real Service Example: Debit Transaction Flow](#9-real-service-example-debit-transaction-flow)
10. [Implementation Plan (Step-by-Step)](#10-implementation-plan-step-by-step)
11. [Security & Authentication](#11-security--authentication)
12. [Best Practices](#12-best-practices)
13. [Monitoring, Metrics & Observability](#13-monitoring-metrics--observability)
14. [Kafka Connect & Bridge (Optional Components)](#14-kafka-connect--bridge-optional-components)
15. [Cruise Control — Cluster Rebalancing](#15-cruise-control--cluster-rebalancing)
16. [Disaster Recovery & MirrorMaker 2](#16-disaster-recovery--mirrormaker-2)
17. [FAQ — Common Questions & Answers](#17-faq--common-questions--answers)
18. [Glossary](#18-glossary)

---

## 1. What is Apache Kafka?

### 1.1 Simple Definition

Apache Kafka is a **distributed event streaming platform**. Think of it as a high-speed, fault-tolerant message highway between services.

```
┌──────────────┐         ┌─────────────────────┐         ┌──────────────┐
│   Producer   │ ──────► │   Kafka Cluster     │ ──────► │   Consumer   │
│  (Service A) │         │  (Broker 1,2,3...)  │         │  (Service B) │
└──────────────┘         └─────────────────────┘         └──────────────┘
```

### 1.2 Core Concepts

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                          KAFKA CLUSTER                                       │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     TOPIC: "ledger.double-entry"                     │   │
│  │                                                                     │   │
│  │  Partition 0: [ msg0 | msg3 | msg6 | msg9  | ... ]                  │   │
│  │  Partition 1: [ msg1 | msg4 | msg7 | msg10 | ... ]                  │   │
│  │  Partition 2: [ msg2 | msg5 | msg8 | msg11 | ... ]                  │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                     TOPIC: "debit.completed"                         │   │
│  │                                                                     │   │
│  │  Partition 0: [ msg0 | msg2 | msg4 | ... ]                          │   │
│  │  Partition 1: [ msg1 | msg3 | msg5 | ... ]                          │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

| Concept | What It Is | Super SOF Example |
|---------|-----------|-------------------|
| **Broker** | A single Kafka server in the cluster | We run 3 brokers for high availability |
| **Topic** | A named channel/category for messages | `ledger.double-entry`, `debit.completed` |
| **Partition** | A topic split into ordered segments for parallelism | 6 partitions per core topic |
| **Producer** | Service that sends messages to a topic | Debit Service produces to `debit.completed` |
| **Consumer** | Service that reads messages from a topic | BFR consumes from `debit.completed` |
| **Consumer Group** | A set of consumers that share the load | All replicas of Ledger Service form one group |
| **Offset** | The position of a message within a partition | Used for exactly-once tracking |
| **Replication Factor** | How many broker copies hold each partition | 3 (data survives 2 broker failures) |

### 1.3 Kafka vs Traditional Messaging (Why Not Just REST?)

```
┌────────────────────────────────────────────────────────────────────────────┐
│                    SYNCHRONOUS (REST/gRPC)                                  │
│                                                                            │
│  Service A ──────────────────────────────► Service B                       │
│             "I WAIT until you respond"                                     │
│                                                                            │
│  Problems:                                                                 │
│  • If Service B is DOWN → Service A FAILS                                 │
│  • If Service B is SLOW → Service A is SLOW                               │
│  • If 10 services need the data → 10 separate calls                       │
│                                                                            │
├────────────────────────────────────────────────────────────────────────────┤
│                    ASYNCHRONOUS (Kafka)                                     │
│                                                                            │
│  Service A ──► KAFKA ──► Service B                                         │
│                      ──► Service C                                          │
│                      ──► Service D                                          │
│             "I fire and forget; Kafka guarantees delivery"                  │
│                                                                            │
│  Benefits:                                                                 │
│  • If Service B is DOWN → messages WAIT in Kafka (no data loss)            │
│  • If Service B is SLOW → doesn't slow down Service A                      │
│  • Fan-out to many consumers → ONE publish, MANY subscribers               │
│                                                                            │
└────────────────────────────────────────────────────────────────────────────┘
```

---

## 2. Why Kafka for Super SOF?

### 2.1 The Problem We're Solving

The legacy SOF monolith handled everything in a single transaction. In microservices, a **single business operation** (like a debit) touches **multiple services**:

```
┌────────────────────────────────────────────────────────────────────────────┐
│                   DEBIT TRANSACTION FLOW                                    │
│                                                                            │
│  ┌────────┐    gRPC     ┌──────────┐   gRPC    ┌────────────┐            │
│  │ Debit  │ ──────────► │ Account  │ ────────► │  Merchant  │            │
│  │Service │             │  Mgmt    │           │   Config   │            │
│  └───┬────┘             └──────────┘           └────────────┘            │
│      │                                                                    │
│      │ Kafka (async, after commit)                                        │
│      │                                                                    │
│      ├──────────► ledger.double-entry ─────────► Ledger Service           │
│      ├──────────► audit.action-log ────────────► Audit Trail              │
│      ├──────────► debit.completed ─────────────► Balance & Reporting      │
│      └──────────► notification.sms ────────────► Notification Service     │
│                                                                            │
└────────────────────────────────────────────────────────────────────────────┘
```

### 2.2 Key Reasons for Choosing Kafka

| Reason | Explanation | Super SOF Impact |
|--------|-------------|------------------|
| **Decoupling** | Services don't need to know about each other | Debit doesn't know/care if Audit is running |
| **Reliability** | Messages persist even if consumers are down | No lost journal entries or notifications |
| **Scalability** | Partitions distribute load across consumers | Handle 10x transaction volume without code changes |
| **Event Sourcing** | Full history of what happened | Replay capability for audit, debugging, reconciliation |
| **Transactional Outbox** | Atomic DB write + Kafka publish | No "wrote to DB but message lost" scenarios |
| **Fan-out** | One event → many subscribers | `debit.completed` triggers reporting, notifications, audit |

### 2.3 Super SOF Communication Pattern

```
┌─────────────────────────────────────────────────────────────────────────┐
│                                                                         │
│                SUPER SOF COMMUNICATION STRATEGY                          │
│                                                                         │
│  ┌───────────────────────────────────────────────────────────────────┐ │
│  │  EXTERNAL (clients/channels)                                      │ │
│  │                                                                   │ │
│  │     Mobile / POS / Web  ─────► API Gateway ──── REST ────►        │ │
│  │                                                                   │ │
│  └───────────────────────────────────────────────────────────────────┘ │
│                                      │                                  │
│  ┌───────────────────────────────────▼───────────────────────────────┐ │
│  │  INTERNAL (service-to-service)                                    │ │
│  │                                                                   │ │
│  │     ┌─────────────────────────────────────────────────────┐      │ │
│  │     │  SYNCHRONOUS path (gRPC)                            │      │ │
│  │     │  • Request-Response queries                         │      │ │
│  │     │  • Real-time validations                            │      │ │
│  │     │  • "I need an answer NOW"                           │      │ │
│  │     │                                                     │      │ │
│  │     │  Examples:                                          │      │ │
│  │     │  • Debit → Account: "get balance"                   │      │ │
│  │     │  • Debit → Velocity: "check fraud rules"            │      │ │
│  │     │  • Debit → Merchant: "get config"                   │      │ │
│  │     └─────────────────────────────────────────────────────┘      │ │
│  │                                                                   │ │
│  │     ┌─────────────────────────────────────────────────────┐      │ │
│  │     │  ASYNCHRONOUS path (Kafka)                          │      │ │
│  │     │  • Fire-and-forget commands                         │      │ │
│  │     │  • Event notifications                              │      │ │
│  │     │  • "Do this when you can, but DON'T lose it"        │      │ │
│  │     │                                                     │      │ │
│  │     │  Examples:                                          │      │ │
│  │     │  • Debit → Ledger: "post journal entry"             │      │ │
│  │     │  • Debit → Audit: "log this action"                 │      │ │
│  │     │  • Config → All: "invalidate your cache"            │      │ │
│  │     └─────────────────────────────────────────────────────┘      │ │
│  │                                                                   │ │
│  └───────────────────────────────────────────────────────────────────┘ │
│                                                                         │
└─────────────────────────────────────────────────────────────────────────┘
```

---

## 3. Architecture Overview

### 3.1 High-Level System Architecture

```
┌─────────────────────────────────────────────────────────────────────────────────┐
│                           OPENSHIFT CLUSTER                                      │
│                                                                                 │
│  ┌──────────────────────────────────────────────────────────────────────────┐  │
│  │  Namespace: super-sof-test                                               │  │
│  │                                                                          │  │
│  │  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────┐ │  │
│  │  │  Debit   │  │ Payment  │  │ Reversal │  │  Ledger  │  │ Account  │ │  │
│  │  │ Service  │  │  Notify  │  │ Service  │  │ Service  │  │   Mgmt   │ │  │
│  │  └────┬─────┘  └────┬─────┘  └────┬─────┘  └────┬─────┘  └──────────┘ │  │
│  │       │              │              │              │                      │  │
│  │       │              │              │              │                      │  │
│  │  ═════╪══════════════╪══════════════╪══════════════╪══════════════════    │  │
│  │       │         Kafka Bootstrap (internal TLS)     │                      │  │
│  │  ═════╪══════════════╪══════════════╪══════════════╪══════════════════    │  │
│  │       ▼              ▼              ▼              ▼                      │  │
│  └──────────────────────────────────────────────────────────────────────────┘  │
│                                                                                 │
│  ┌──────────────────────────────────────────────────────────────────────────┐  │
│  │  Namespace: kafka-super-sof-test (or shared kafka namespace)             │  │
│  │                                                                          │  │
│  │  ┌─────────────────────────────────────────────────────────────────────┐│  │
│  │  │              AMQ Streams Kafka Cluster                              ││  │
│  │  │                                                                     ││  │
│  │  │  ┌──────────┐    ┌──────────┐    ┌──────────┐                     ││  │
│  │  │  │ Broker 0 │    │ Broker 1 │    │ Broker 2 │                     ││  │
│  │  │  │ (Leader) │    │(Follower)│    │(Follower)│                     ││  │
│  │  │  └──────────┘    └──────────┘    └──────────┘                     ││  │
│  │  │                                                                     ││  │
│  │  │  ┌──────────────────────────────────────────┐                      ││  │
│  │  │  │  ZooKeeper (or KRaft in newer versions)  │                      ││  │
│  │  │  │  ┌─────┐    ┌─────┐    ┌─────┐          │                      ││  │
│  │  │  │  │ ZK1 │    │ ZK2 │    │ ZK3 │          │                      ││  │
│  │  │  │  └─────┘    └─────┘    └─────┘          │                      ││  │
│  │  │  └──────────────────────────────────────────┘                      ││  │
│  │  │                                                                     ││  │
│  │  │  ┌────────────────────────────────────────┐                        ││  │
│  │  │  │  Entity Operator                       │                        ││  │
│  │  │  │  • Topic Operator (manages KafkaTopic) │                        ││  │
│  │  │  │  • User Operator (manages KafkaUser)   │                        ││  │
│  │  │  └────────────────────────────────────────┘                        ││  │
│  │  │                                                                     ││  │
│  │  └─────────────────────────────────────────────────────────────────────┘│  │
│  └──────────────────────────────────────────────────────────────────────────┘  │
│                                                                                 │
│  ┌──────────────────────────────────────────────────────────────────────────┐  │
│  │  AMQ Streams Operator (Cluster Operator)                                 │  │
│  │  • Watches Kafka CRs                                                     │  │
│  │  • Reconciles StatefulSets, Services, Secrets                            │  │
│  │  • Manages rolling upgrades                                              │  │
│  └──────────────────────────────────────────────────────────────────────────┘  │
│                                                                                 │
└─────────────────────────────────────────────────────────────────────────────────┘
```

### 3.2 Message Flow Through Transactional Outbox

This is the **most important pattern** in Super SOF's Kafka usage:

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                     TRANSACTIONAL OUTBOX PATTERN                             │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  Service (e.g., Debit Transaction Service)                          │   │
│  │                                                                     │   │
│  │  1. BEGIN TRANSACTION                                               │   │
│  │     ├── INSERT INTO debit_transactions (...)                        │   │
│  │     ├── INSERT INTO OUTBOX_EVENTS (topic, payload, status=PENDING)  │   │
│  │     └── COMMIT                                                      │   │
│  │                                                                     │   │
│  │  Result: DB write + outbox row are ATOMIC (same transaction)        │   │
│  │                                                                     │   │
│  └──────────────────────────────────────────┬──────────────────────────┘   │
│                                             │                               │
│  ┌──────────────────────────────────────────▼──────────────────────────┐   │
│  │  Outbox Relay (shared-kernel, runs every 5 seconds)                 │   │
│  │                                                                     │   │
│  │  2. SELECT * FROM OUTBOX_EVENTS WHERE status = 'PENDING'            │   │
│  │     │                                                               │   │
│  │     ├── Publish to Kafka topic                                      │   │
│  │     │   ├── SUCCESS → UPDATE status = 'SENT'                        │   │
│  │     │   └── FAILURE → INCREMENT retry_count                         │   │
│  │     │       └── IF retry_count > max → MOVE TO OUTBOX_EVENTS_DLQ   │   │
│  │     │                                                               │   │
│  └─────┼───────────────────────────────────────────────────────────────┘   │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  Kafka Broker                                                       │   │
│  │  Topic: ledger.double-entry                                         │   │
│  │  ┌──────────────────────────────────────────────────────────────┐  │   │
│  │  │  [msg1] [msg2] [msg3] [msg4] ...                             │  │   │
│  │  └──────────────────────────────────────────────────────────────┘  │   │
│  └──────────────────────────────────────────┬──────────────────────────┘   │
│                                             │                               │
│                                             ▼                               │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  Consumer (e.g., Ledger Service)                                    │   │
│  │                                                                     │   │
│  │  3. POLL messages from topic                                        │   │
│  │     ├── Deserialize (SafeJsonDeserializer)                          │   │
│  │     ├── Process (create journal entry)                              │   │
│  │     ├── Commit offset                                               │   │
│  │     └── If poisoned message → skip (poison-pill safe consumer)      │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### 3.3 Why Transactional Outbox? (The Dual-Write Problem)

```
┌──────────────────────────────────────────────────────────────────────┐
│  WITHOUT OUTBOX (DANGEROUS - "Dual Write Problem")                   │
│                                                                      │
│  1. Write to Database     ✓ SUCCESS                                  │
│  2. Publish to Kafka      ✗ FAILURE (network issue)                  │
│                                                                      │
│  Result: DB has the record, but Kafka (and downstream) never knows!  │
│          → DATA INCONSISTENCY                                        │
│                                                                      │
├──────────────────────────────────────────────────────────────────────┤
│  WITH OUTBOX (SAFE - Super SOF approach)                             │
│                                                                      │
│  1. Write to Database + Outbox  ✓ ATOMIC COMMIT                      │
│  2. Relay picks up outbox row   ✓ Retries until success              │
│  3. Publish to Kafka            ✓ GUARANTEED (at-least-once)         │
│                                                                      │
│  Result: If DB committed, Kafka WILL eventually get the message.     │
│          → EVENTUAL CONSISTENCY GUARANTEED                           │
│                                                                      │
└──────────────────────────────────────────────────────────────────────┘
```

---

## 4. Red Hat AMQ Streams on OpenShift

### 4.1 What is AMQ Streams?

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                                                                             │
│  Red Hat AMQ Streams = Apache Kafka + Strimzi Operator + Red Hat Support    │
│                                                                             │
│  ┌─────────────────────┐   ┌─────────────────┐   ┌─────────────────────┐  │
│  │   Apache Kafka      │   │    Strimzi       │   │   Red Hat Support   │  │
│  │   (Open Source)     │ + │   (Operator)     │ + │   + Patches         │  │
│  │                     │   │                  │   │   + SLA              │  │
│  └─────────────────────┘   └─────────────────┘   └─────────────────────┘  │
│                                                                             │
│  AMQ Streams provides:                                                      │
│  • Operator-managed Kafka lifecycle (deploy, upgrade, scale)                │
│  • Custom Resources (CRDs) for GitOps-friendly declarative management      │
│  • Automatic TLS certificate generation and rotation                        │
│  • Topic and User operators for self-service governance                     │
│  • Tested and certified for OpenShift                                       │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### 4.2 Key Custom Resources (CRDs)

These are the YAML resources you manage via GitOps:

| CRD | Purpose | Who Creates It |
|-----|---------|----------------|
| `Kafka` | Defines the entire cluster (brokers, ZK/KRaft, listeners, storage) | Platform team |
| `KafkaTopic` | Declares a topic (partitions, replication, retention) | Service/platform team |
| `KafkaUser` | Creates credentials + ACLs for a service identity | Platform team |
| `KafkaConnect` | Deploys Kafka Connect cluster (for connectors) | If needed |
| `KafkaMirrorMaker2` | Cross-cluster replication | For DR scenarios |
| `KafkaBridge` | HTTP bridge for non-Java clients | If needed |

### 4.3 Installation Steps on OpenShift

```
┌─────────────────────────────────────────────────────────────────────────────┐
│  STEP 1: Install AMQ Streams Operator (OperatorHub)                         │
│                                                                             │
│  OpenShift Web Console → Operators → OperatorHub                            │
│  → Search "Streams for Apache Kafka"                                        │
│  → Install (choose namespace + update channel)                              │
│                                                                             │
│  ┌───────────────────────────────────────────────────────────────────────┐ │
│  │  ┌─────────────────────────────────────────────────────────────────┐ │ │
│  │  │                   OperatorHub                                    │ │ │
│  │  │                                                                 │ │ │
│  │  │   ┌─────────────────────────────────────┐                      │ │ │
│  │  │   │  Streams for Apache Kafka           │                      │ │ │
│  │  │   │  ┌───┐                              │                      │ │ │
│  │  │   │  │ K │  Red Hat                     │                      │ │ │
│  │  │   │  └───┘  Streaming & Messaging       │                      │ │ │
│  │  │   │                                     │                      │ │ │
│  │  │   │  [Install]                          │                      │ │ │
│  │  │   └─────────────────────────────────────┘                      │ │ │
│  │  │                                                                 │ │ │
│  │  └─────────────────────────────────────────────────────────────────┘ │ │
│  └───────────────────────────────────────────────────────────────────────┘ │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│  STEP 2: Create Kafka Cluster (apply Kafka CR)                              │
│                                                                             │
│  Operators → Installed Operators → Streams for Apache Kafka                 │
│  → Kafka → Create Instance                                                  │
│                                                                             │
│  ┌───────────────────────────────────────────────────────────────────────┐ │
│  │  ┌─────────────────────────────────────────────────────────────────┐ │ │
│  │  │  Create Kafka                                                   │ │ │
│  │  │                                                                 │ │ │
│  │  │  Name: super-sof-kafka                                          │ │ │
│  │  │  Namespace: kafka-super-sof-test                                │ │ │
│  │  │  Kafka Replicas: 3                                              │ │ │
│  │  │  ZooKeeper Replicas: 3                                          │ │ │
│  │  │  Storage: persistent-claim (100Gi)                              │ │ │
│  │  │                                                                 │ │ │
│  │  │  [Create]                                                       │ │ │
│  │  └─────────────────────────────────────────────────────────────────┘ │ │
│  └───────────────────────────────────────────────────────────────────────┘ │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│  STEP 3: Wait for "Ready" Status                                            │
│                                                                             │
│  ┌───────────────────────────────────────────────────────────────────────┐ │
│  │  Kafka Clusters                                                       │ │
│  │                                                                       │ │
│  │  NAME              REPLICAS   STATUS                                  │ │
│  │  super-sof-kafka   3          ✓ Ready                                 │ │
│  │                                                                       │ │
│  └───────────────────────────────────────────────────────────────────────┘ │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│  STEP 4: Create Topics (KafkaTopic CRs)                                    │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│  STEP 5: Create Users + ACLs (KafkaUser CRs)                               │
│                                                                             │
├─────────────────────────────────────────────────────────────────────────────┤
│  STEP 6: Configure Applications with Bootstrap Address + Credentials        │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### 4.4 Kafka Cluster YAML (Production-Like)

```yaml
apiVersion: kafka.strimzi.io/v1beta2
kind: Kafka
metadata:
  name: super-sof-kafka
  namespace: kafka-super-sof-test
spec:
  kafka:
    version: "3.7.0"    # Match your AMQ Streams operator version
    replicas: 3
    listeners:
      - name: tls
        port: 9093
        type: internal
        tls: true
        authentication:
          type: scram-sha-512
    storage:
      type: persistent-claim
      size: 100Gi
      deleteClaim: false
    config:
      offsets.topic.replication.factor: 3
      transaction.state.log.replication.factor: 3
      transaction.state.log.min.isr: 2
      default.replication.factor: 3
      min.insync.replicas: 2
      log.retention.hours: 168          # 7 days
      log.segment.bytes: 1073741824     # 1 GB
      num.partitions: 6                 # default for auto-created topics
    resources:
      requests:
        memory: 4Gi
        cpu: "2"
      limits:
        memory: 8Gi
        cpu: "4"
  zookeeper:
    replicas: 3
    storage:
      type: persistent-claim
      size: 10Gi
      deleteClaim: false
    resources:
      requests:
        memory: 1Gi
        cpu: "500m"
      limits:
        memory: 2Gi
        cpu: "1"
  entityOperator:
    topicOperator:
      resources:
        requests:
          memory: 256Mi
          cpu: "100m"
    userOperator:
      resources:
        requests:
          memory: 256Mi
          cpu: "100m"
```

### 4.5 What Happens After You Apply the Kafka CR

```
┌─────────────────────────────────────────────────────────────────────────────┐
│  OPERATOR RECONCILIATION (automatic)                                        │
│                                                                             │
│  You apply:  Kafka CR (YAML)                                                │
│                    │                                                         │
│                    ▼                                                         │
│  Cluster Operator detects new/changed CR                                    │
│                    │                                                         │
│                    ▼                                                         │
│  Creates/Updates:                                                           │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  • StatefulSet: super-sof-kafka-kafka (3 pods)                      │   │
│  │  • StatefulSet: super-sof-kafka-zookeeper (3 pods)                  │   │
│  │  • Deployment: super-sof-kafka-entity-operator                      │   │
│  │  • Services:                                                        │   │
│  │      - super-sof-kafka-kafka-bootstrap (ClusterIP, port 9093)       │   │
│  │      - super-sof-kafka-kafka-brokers (headless)                     │   │
│  │  • Secrets:                                                         │   │
│  │      - super-sof-kafka-cluster-ca-cert (CA certificate)             │   │
│  │      - super-sof-kafka-clients-ca-cert (clients CA)                 │   │
│  │  • ConfigMaps (broker config, metrics)                              │   │
│  │  • PVCs (persistent storage for each broker + ZK)                   │   │
│  │  • NetworkPolicies (optional)                                       │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  Result: A fully operational Kafka cluster with TLS certificates            │
│          auto-generated and rotated by the operator.                        │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 5. KRaft vs ZooKeeper — Cluster Metadata Mode

### 5.1 Understanding the Two Modes

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                                                                             │
│    ZOOKEEPER MODE (Legacy)              KRaft MODE (Modern/Recommended)     │
│                                                                             │
│    ┌──────────────┐                     ┌──────────────────────────────┐   │
│    │  ZooKeeper   │                     │     Kafka Cluster            │   │
│    │  Cluster     │                     │                              │   │
│    │  ┌────┐      │                     │  ┌──────────┐ ┌──────────┐  │   │
│    │  │ZK 1│      │                     │  │Controller│ │Controller│  │   │
│    │  │ZK 2│      │                     │  │  Node 1  │ │  Node 2  │  │   │
│    │  │ZK 3│      │                     │  └──────────┘ └──────────┘  │   │
│    │  └────┘      │                     │  ┌──────────┐ ┌──────────┐  │   │
│    └──────┬───────┘                     │  │ Broker 1 │ │ Broker 2 │  │   │
│           │ metadata                    │  │          │ │          │  │   │
│    ┌──────▼───────┐                     │  │ Broker 3 │               │   │
│    │ Kafka Brokers│                     │  └──────────┘               │   │
│    │  ┌────────┐  │                     └──────────────────────────────┘   │
│    │  │Broker 1│  │                                                        │
│    │  │Broker 2│  │                     Benefits:                          │
│    │  │Broker 3│  │                     • No separate ZK cluster needed    │
│    │  └────────┘  │                     • Faster leader elections           │
│    └──────────────┘                     • Simpler operations               │
│                                         • Better scalability               │
│    Drawbacks:                           • Fewer moving parts               │
│    • Separate cluster to manage                                            │
│    • Slower leader elections                                               │
│    • More resources needed                                                 │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### 5.2 Which Mode for Super SOF?

| Factor | ZooKeeper | KRaft |
|--------|-----------|-------|
| AMQ Streams 2.7 support | Full GA | Full GA |
| Operational simplicity | More complex (extra 3 pods) | Simpler (integrated) |
| New installs recommendation | No (legacy) | **Yes (recommended)** |
| Topic Operator mode | Bidirectional | Unidirectional only |
| Maturity | Proven (years of production) | GA since AMQ Streams 2.5+ |

**Recommendation:** Use **KRaft mode** for super-sof-test (new install). If your cluster admins prefer ZooKeeper due to existing experience, both are fully supported.

### 5.3 KRaft Kafka CR Example

```yaml
apiVersion: kafka.strimzi.io/v1beta2
kind: Kafka
metadata:
  name: super-sof-kafka
  namespace: kafka-super-sof-test
  annotations:
    strimzi.io/kraft: "enabled"
    strimzi.io/node-pools: "enabled"
spec:
  kafka:
    version: "3.7.0"
    listeners:
      - name: tls
        port: 9093
        type: internal
        tls: true
        authentication:
          type: scram-sha-512
    config:
      offsets.topic.replication.factor: 3
      transaction.state.log.replication.factor: 3
      transaction.state.log.min.isr: 2
      default.replication.factor: 3
      min.insync.replicas: 2
    storage:
      type: persistent-claim
      size: 100Gi
      deleteClaim: false
  entityOperator:
    topicOperator: {}
    userOperator: {}
```

---

## 6. Kafka Node Pools

### 6.1 What Are Node Pools?

Node pools allow you to create **groups of Kafka nodes with different configurations** within the same cluster. In KRaft mode, nodes can have different roles:

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    KAFKA NODE POOLS IN KRaft MODE                            │
│                                                                             │
│  ┌───────────────────────────────────────────────────────────────────────┐ │
│  │  KafkaNodePool: "controllers"                                         │ │
│  │  Role: controller                                                     │ │
│  │  Replicas: 3                                                          │ │
│  │  Storage: 10Gi (metadata only)                                        │ │
│  │                                                                       │ │
│  │  ┌──────────┐  ┌──────────┐  ┌──────────┐                           │ │
│  │  │Controller│  │Controller│  │Controller│                           │ │
│  │  │  pod-0   │  │  pod-1   │  │  pod-2   │                           │ │
│  │  └──────────┘  └──────────┘  └──────────┘                           │ │
│  │  Purpose: Manage cluster metadata, leader election                    │ │
│  └───────────────────────────────────────────────────────────────────────┘ │
│                                                                             │
│  ┌───────────────────────────────────────────────────────────────────────┐ │
│  │  KafkaNodePool: "brokers"                                             │ │
│  │  Role: broker                                                         │ │
│  │  Replicas: 3                                                          │ │
│  │  Storage: 100Gi (message data)                                        │ │
│  │                                                                       │ │
│  │  ┌──────────┐  ┌──────────┐  ┌──────────┐                           │ │
│  │  │ Broker   │  │ Broker   │  │ Broker   │                           │ │
│  │  │  pod-0   │  │  pod-1   │  │  pod-2   │                           │ │
│  │  └──────────┘  └──────────┘  └──────────┘                           │ │
│  │  Purpose: Store and serve messages                                    │ │
│  └───────────────────────────────────────────────────────────────────────┘ │
│                                                                             │
│  Alternative: Combined role (simpler for small clusters)                    │
│  ┌───────────────────────────────────────────────────────────────────────┐ │
│  │  KafkaNodePool: "combined"                                            │ │
│  │  Roles: [broker, controller]                                          │ │
│  │  Replicas: 3                                                          │ │
│  │                                                                       │ │
│  │  Each node does BOTH jobs (suitable for test/dev)                     │ │
│  └───────────────────────────────────────────────────────────────────────┘ │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### 6.2 Node Pool CR Examples

```yaml
# Controller pool (KRaft metadata management)
apiVersion: kafka.strimzi.io/v1beta2
kind: KafkaNodePool
metadata:
  name: controllers
  labels:
    strimzi.io/cluster: super-sof-kafka
spec:
  replicas: 3
  roles:
    - controller
  storage:
    type: persistent-claim
    size: 10Gi
    deleteClaim: false
  resources:
    requests:
      memory: 1Gi
      cpu: "500m"
    limits:
      memory: 2Gi
      cpu: "1"
---
# Broker pool (message storage and serving)
apiVersion: kafka.strimzi.io/v1beta2
kind: KafkaNodePool
metadata:
  name: brokers
  labels:
    strimzi.io/cluster: super-sof-kafka
spec:
  replicas: 3
  roles:
    - broker
  storage:
    type: persistent-claim
    size: 100Gi
    deleteClaim: false
  resources:
    requests:
      memory: 4Gi
      cpu: "2"
    limits:
      memory: 8Gi
      cpu: "4"
```

---

## 7. Super SOF Kafka Topic Catalogue

### 7.1 Complete Topic Map

```
┌─────────────────────────────────────────────────────────────────────────────────────┐
│                        SUPER SOF KAFKA TOPIC MAP                                     │
│                                                                                     │
│  ┌───────────────────────────────────────────────────────────────────────────────┐ │
│  │  CORE FINANCIAL TOPICS (Critical Path)                                        │ │
│  │                                                                               │ │
│  │  ledger.double-entry ◄──── Debit, Reversal, PmtNotify, Refund, PayVal, Settle│ │
│  │  ledger.balance-sheet-accumulator ◄──── (same producers)                      │ │
│  │  debit.completed ────► BFR                                                    │ │
│  │  debit.execute ◄──── PayVal                                                   │ │
│  │  debit.scheduled ◄──── BFR                                                    │ │
│  │  payment.notify ◄──── Upstream                                                │ │
│  │  payment.notify.completed ────► BFR                                           │ │
│  │  payment.validated ────► Debit                                                │ │
│  │  reversal.reverse.add ◄──── Operations/Settlement                             │ │
│  │  reversal.notify.add ◄──── PmtNotify                                         │ │
│  │  reversal.completed ────► BFR                                                 │ │
│  │  refund.completed ────► BFR, Audit                                            │ │
│  │  settlement.completed ────► Audit                                             │ │
│  │  settlement.auto-reverse ────► Reversal                                       │ │
│  │                                                                               │ │
│  └───────────────────────────────────────────────────────────────────────────────┘ │
│                                                                                     │
│  ┌───────────────────────────────────────────────────────────────────────────────┐ │
│  │  NOTIFICATION & AUDIT TOPICS                                                  │ │
│  │                                                                               │ │
│  │  notification.sms ────► Notification Service                                  │ │
│  │  notification.email ────► Notification Service                                │ │
│  │  notification.inbox ────► Notification Service                                │ │
│  │  audit.action-log ────► Audit Trail                                           │ │
│  │  gateway.request.log ────► Logging Service                                    │ │
│  │  service.logs ────► Logging Service                                           │ │
│  │                                                                               │ │
│  └───────────────────────────────────────────────────────────────────────────────┘ │
│                                                                                     │
│  ┌───────────────────────────────────────────────────────────────────────────────┐ │
│  │  CACHE INVALIDATION TOPICS                                                    │ │
│  │                                                                               │ │
│  │  config.invalidation ────► All caching services                               │ │
│  │  merchant.cache.invalidation ────► All services caching merchant data         │ │
│  │  velocity.criteria.invalidated ────► Velocity replicas                        │ │
│  │  merchant.config.events ────► Audit                                           │ │
│  │                                                                               │ │
│  └───────────────────────────────────────────────────────────────────────────────┘ │
│                                                                                     │
│  ┌───────────────────────────────────────────────────────────────────────────────┐ │
│  │  BATCH & REPORTING TOPICS                                                     │ │
│  │                                                                               │ │
│  │  statement.created ────► Notification                                         │ │
│  │  statement.paid ────► Audit/Dashboards                                        │ │
│  │  statement.payment.due ────► BFR (self-fan-out)                               │ │
│  │  report.generated ────► Notification                                          │ │
│  │  settlement.batch.upload ────► Settlement                                     │ │
│  │  terminal.batch.status ────► Terminal Mgmt                                    │ │
│  │  terminal.batch.replacement ────► Terminal Mgmt                               │ │
│  │  velocity.criteria.batch.upload ────► Velocity                                │ │
│  │  refund.bank-ach.batch ────► Refund                                           │ │
│  │                                                                               │ │
│  └───────────────────────────────────────────────────────────────────────────────┘ │
│                                                                                     │
└─────────────────────────────────────────────────────────────────────────────────────┘
```

### 7.2 Topic Provisioning Strategy (Waves)

**DO NOT provision all ~30+ topics on Day 1.** Deploy in waves matching service readiness:

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                    TOPIC DEPLOYMENT WAVES                                     │
│                                                                              │
│  Wave 0: CONNECTIVITY TEST                                                   │
│  ─────────────────────────────────────                                       │
│  • No topics — just validate cluster is reachable                            │
│  • Test: produce/consume with CLI tools                                      │
│                                                                              │
│  Wave 1: CORE LEDGER (first real services)                                   │
│  ─────────────────────────────────────────                                   │
│  • ledger.double-entry                                                       │
│  • ledger.balance-sheet-accumulator                                          │
│  • Required by: Ledger Service, Debit Service                                │
│                                                                              │
│  Wave 2: CACHE + CONFIG                                                      │
│  ─────────────────────────────────────                                       │
│  • config.invalidation                                                       │
│  • merchant.config.events                                                    │
│  • merchant.cache.invalidation                                               │
│  • velocity.criteria.invalidated                                             │
│  • velocity.violations                                                       │
│  • Required by: Config Server, Merchant, Velocity                            │
│                                                                              │
│  Wave 3: TRANSACTION CHAINS                                                  │
│  ─────────────────────────────────────                                       │
│  • debit.completed / debit.execute / debit.scheduled                         │
│  • payment.notify / payment.notify.completed                                 │
│  • reversal.reverse.add / reversal.completed / reversal.failed               │
│  • notification.sms / notification.email                                     │
│  • audit.action-log                                                          │
│  • Required by: Debit, PmtNotify, Reversal, Notification, Audit             │
│                                                                              │
│  Wave N: PLANNED SERVICES                                                    │
│  ─────────────────────────────────────                                       │
│  • Only when consumers/producers are deployed                                │
│  • settlement.*, batch.*, refund.*, terminal.*, maker-checker.*              │
│                                                                              │
└──────────────────────────────────────────────────────────────────────────────┘
```

### 7.3 KafkaTopic CR Examples

```yaml
# Wave 1 — Core ledger topics
---
apiVersion: kafka.strimzi.io/v1beta2
kind: KafkaTopic
metadata:
  name: ledger.double-entry
  namespace: kafka-super-sof-test
  labels:
    strimzi.io/cluster: super-sof-kafka
    wave: "1"
    domain: ledger
spec:
  partitions: 6
  replicas: 3
  config:
    retention.ms: "604800000"      # 7 days
    cleanup.policy: delete
    min.insync.replicas: "2"
---
apiVersion: kafka.strimzi.io/v1beta2
kind: KafkaTopic
metadata:
  name: ledger.balance-sheet-accumulator
  namespace: kafka-super-sof-test
  labels:
    strimzi.io/cluster: super-sof-kafka
    wave: "1"
    domain: ledger
spec:
  partitions: 6
  replicas: 3
  config:
    retention.ms: "604800000"
    cleanup.policy: delete
    min.insync.replicas: "2"
---
# Wave 2 — Cache invalidation (compacted)
apiVersion: kafka.strimzi.io/v1beta2
kind: KafkaTopic
metadata:
  name: config.invalidation
  namespace: kafka-super-sof-test
  labels:
    strimzi.io/cluster: super-sof-kafka
    wave: "2"
    domain: config
spec:
  partitions: 3
  replicas: 3
  config:
    retention.ms: "86400000"       # 1 day
    cleanup.policy: compact        # Keep latest per key
    min.insync.replicas: "2"
```

---

## 8. How Services Use Kafka (shared-kernel)

### 8.1 The Golden Rule

> **No service uses `spring-kafka` directly.** All Kafka interactions go through the `shared-kernel core-message` module.

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                                                                             │
│  ┌──────────────────┐          ┌──────────────────────────────────────┐    │
│  │  Debit Service   │          │  shared-kernel:core-message          │    │
│  │                  │          │                                      │    │
│  │  @Service        │          │  • MessageQueue (outbox-aware)       │    │
│  │  class Debit {   │   uses   │  • Transactional Outbox relay        │    │
│  │    messageQueue  │ ───────► │  • SafeJsonDeserializer              │    │
│  │    .send(event)  │          │  • TracedKafkaListenerAspect         │    │
│  │  }               │          │  • Consumer factory                  │    │
│  │                  │          │  • Poison-pill handling              │    │
│  └──────────────────┘          │  • Correlation-ID propagation       │    │
│                                └───────────────────┬──────────────────┘    │
│                                                    │                        │
│                                                    ▼                        │
│                                           ┌───────────────┐                │
│                                           │    Kafka       │                │
│                                           │   Brokers      │                │
│                                           └───────────────┘                │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### 8.2 shared-kernel Configuration Knobs

| Property | Default | Purpose |
|----------|---------|---------|
| `fawry.shared-kernel.message.outbox.enabled` | `true` | Enable transactional outbox |
| `fawry.shared-kernel.message.outbox.relay.enabled` | `false` | Enable relay on THIS replica (enable on ONE only!) |
| `fawry.shared-kernel.message.outbox.max-retries` | `5` | Max publish attempts before DLQ |
| `fawry.shared-kernel.message.outbox.batch-size` | `100` | Messages per relay cycle |
| `fawry.shared-kernel.message.outbox.purge-interval-hours` | `72` | Clean old SENT rows |

### 8.3 Spring Application Properties (Kafka Section)

Each service's `application.properties` needs these Kafka settings:

```properties
# Kafka Bootstrap (from AMQ Streams cluster service)
spring.kafka.bootstrap-servers=super-sof-kafka-kafka-bootstrap.kafka-super-sof-test.svc:9093

# Security Protocol (TLS + SCRAM)
spring.kafka.properties.security.protocol=SASL_SSL
spring.kafka.properties.sasl.mechanism=SCRAM-SHA-512
spring.kafka.properties.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required \
  username="${KAFKA_USERNAME}" \
  password="${KAFKA_PASSWORD}";

# TLS Truststore (mounted from Kafka cluster CA secret)
spring.kafka.properties.ssl.truststore.location=/etc/kafka-certs/ca.p12
spring.kafka.properties.ssl.truststore.password=${KAFKA_CA_PASSWORD}
spring.kafka.properties.ssl.truststore.type=PKCS12

# Producer settings (shared-kernel defaults, but can override)
spring.kafka.producer.acks=all
spring.kafka.producer.retries=3
spring.kafka.producer.properties.enable.idempotence=true

# Consumer settings
spring.kafka.consumer.auto-offset-reset=earliest
spring.kafka.consumer.enable-auto-commit=false
spring.kafka.consumer.group-id=${spring.application.name}

# Outbox (enable relay on ONE pod only — use env var or leader election)
fawry.shared-kernel.message.outbox.enabled=true
fawry.shared-kernel.message.outbox.relay.enabled=${OUTBOX_RELAY_ENABLED:false}
```

### 8.4 How to Mount Kafka Credentials in Helm

```yaml
# In super-sof-test-values.yaml — add to container section:
container:
  env:
    - name: KAFKA_USERNAME
      valueFrom:
        secretKeyRef:
          name: super-sof-kafka-user
          key: username
    - name: KAFKA_PASSWORD
      valueFrom:
        secretKeyRef:
          name: super-sof-kafka-user
          key: password
    - name: KAFKA_CA_PASSWORD
      valueFrom:
        secretKeyRef:
          name: super-sof-kafka-cluster-ca-cert
          key: ca.password
  volumeMounts:
    - name: kafka-certs
      mountPath: /etc/kafka-certs
      readOnly: true
pod:
  volumes:
    - name: kafka-certs
      secret:
        secretName: super-sof-kafka-cluster-ca-cert
        items:
          - key: ca.p12
            path: ca.p12
```

---

## 9. Real Service Example: Debit Transaction Flow

This section shows **exactly how Kafka works in practice** within the Super SOF Debit Transaction Service — the core payment engine.

### 9.1 The Complete Debit Flow (Step by Step)

```
┌─────────────────────────────────────────────────────────────────────────────────────┐
│           DEBIT TRANSACTION — FULL FLOW WITH KAFKA                                   │
│                                                                                     │
│  STEP 1: External Request Arrives                                                    │
│  ─────────────────────────────────                                                   │
│                                                                                     │
│  Mobile/POS ──► API Gateway ──► REST POST /api/v1/debit ──► Debit Service           │
│  (IFX DebitRq)  (port 8110)    (transforms IFX→REST)        (port 8086)             │
│                                                                                     │
│  STEP 2: Synchronous Validations (gRPC)                                              │
│  ──────────────────────────────────────                                               │
│                                                                                     │
│  Debit Service                                                                      │
│    ├──► gRPC → Merchant Config (9090): Get CSP/BTC/MDR rules                        │
│    ├──► gRPC → Account Mgmt (9091): Validate account, lock balance                  │
│    ├──► gRPC → Velocity (9116): Pre-debit fraud check                               │
│    │         (if violation → REJECT immediately, no Kafka involved)                  │
│    │                                                                                │
│    ├── Calculate MDR + VAT                                                           │
│    ├── Debit the balance (Account Mgmt gRPC)                                        │
│    └── Create ACCOUNT_ACTIONS + TRANSACTION_ITEMS rows in Oracle                    │
│                                                                                     │
│  STEP 3: Asynchronous Events (Kafka via Transactional Outbox)                        │
│  ────────────────────────────────────────────────────────────                        │
│                                                                                     │
│  Within the SAME database transaction as Step 2:                                    │
│    INSERT INTO OUTBOX_EVENTS (topic='ledger.double-entry', payload=...)              │
│    INSERT INTO OUTBOX_EVENTS (topic='ledger.balance-sheet-accumulator', payload=...) │
│    INSERT INTO OUTBOX_EVENTS (topic='audit.action-log', payload=...)                 │
│    INSERT INTO OUTBOX_EVENTS (topic='debit.completed', payload=...)                  │
│  COMMIT;                                                                            │
│                                                                                     │
│  STEP 4: Outbox Relay Publishes to Kafka (within 5 seconds)                          │
│  ──────────────────────────────────────────────────────────                          │
│                                                                                     │
│  shared-kernel relay thread:                                                        │
│    SELECT * FROM OUTBOX_EVENTS WHERE status='PENDING'                               │
│      │                                                                              │
│      ├──► Kafka: ledger.double-entry ──────► Ledger Service (posts journal)         │
│      ├──► Kafka: ledger.balance-sheet-acc ──► Ledger Service (daily aggregate)      │
│      ├──► Kafka: audit.action-log ─────────► Audit Trail Service                    │
│      └──► Kafka: debit.completed ──────────► Balance & Reporting Service            │
│                                                                                     │
│  STEP 5: Downstream Consumers Process Asynchronously                                 │
│  ─────────────────────────────────────────────────                                   │
│                                                                                     │
│  Ledger Service:                                                                    │
│    • Receives DoubleEntryCommand                                                    │
│    • Creates journal entry (DR merchant, CR Fawry)                                  │
│    • If SMS needed → publishes to notification.sms                                  │
│                                                                                     │
│  Balance & Reporting:                                                               │
│    • Receives DebitCompletedEvent                                                   │
│    • Updates e-statement / NOTA bill tracking                                       │
│    • If BNPL → tracks installment progress                                          │
│                                                                                     │
│  Audit Trail:                                                                       │
│    • Receives AuditActionLogEvent                                                   │
│    • Persists audit record for compliance                                           │
│                                                                                     │
└─────────────────────────────────────────────────────────────────────────────────────┘
```

### 9.2 Config Server — Cache Invalidation via Kafka

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                CONFIG SERVER KAFKA PATTERN                                   │
│                                                                             │
│  Admin User changes a config value (e.g., enable rate limiting)             │
│                     │                                                       │
│                     ▼                                                       │
│  ┌──────────────────────────────────────┐                                  │
│  │  Config Server                        │                                  │
│  │  1. UPDATE CONFIGURATION SET value=.. │                                  │
│  │  2. Invalidate local Redis cache      │                                  │
│  │  3. INSERT INTO OUTBOX_EVENTS         │                                  │
│  │     topic='config.invalidation'       │                                  │
│  │     payload=ConfigInvalidationEvent   │                                  │
│  │  COMMIT;                              │                                  │
│  └──────────────────────┬───────────────┘                                  │
│                          │                                                  │
│                          ▼ (relay publishes)                                │
│  ┌──────────────────────────────────────┐                                  │
│  │  Kafka topic: config.invalidation     │                                  │
│  └──────┬──────────┬──────────┬─────────┘                                  │
│         │          │          │                                             │
│         ▼          ▼          ▼                                             │
│  ┌──────────┐ ┌──────────┐ ┌──────────────┐                               │
│  │ Velocity │ │  Debit   │ │ Any Service  │                                │
│  │ Service  │ │ Service  │ │ Caching      │                                │
│  │          │ │          │ │ Config Data  │                                │
│  │ Drops    │ │ Drops    │ │ Drops        │                                │
│  │ cached   │ │ cached   │ │ cached       │                                │
│  │ criteria │ │ limits   │ │ values       │                                │
│  └──────────┘ └──────────┘ └──────────────┘                                │
│                                                                             │
│  Next request to each service → cache miss → re-fetch from Config Server    │
│  → gets the NEW value. Zero-downtime config changes!                        │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### 9.3 Debit Service Kafka Configuration (What Goes in application.properties)

```properties
# --- Kafka (via shared-kernel core-message) ---

# Bootstrap server (from AMQ Streams cluster)
spring.kafka.bootstrap-servers=super-sof-kafka-kafka-bootstrap.kafka-super-sof-test.svc:9093

# Security
spring.kafka.properties.security.protocol=SASL_SSL
spring.kafka.properties.sasl.mechanism=SCRAM-SHA-512
spring.kafka.properties.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required \
  username="${KAFKA_USERNAME}" password="${KAFKA_PASSWORD}";
spring.kafka.properties.ssl.truststore.location=/etc/kafka-certs/ca.p12
spring.kafka.properties.ssl.truststore.password=${KAFKA_CA_PASSWORD}
spring.kafka.properties.ssl.truststore.type=PKCS12

# Producer (outbox-based, these are defaults in shared-kernel)
spring.kafka.producer.acks=all
spring.kafka.producer.retries=3
spring.kafka.producer.properties.enable.idempotence=true

# Consumer (Debit consumes debit.execute + debit.scheduled)
spring.kafka.consumer.group-id=debit-transaction-service
spring.kafka.consumer.auto-offset-reset=earliest
spring.kafka.consumer.enable-auto-commit=false

# Outbox configuration
fawry.shared-kernel.message.outbox.enabled=true
fawry.shared-kernel.message.outbox.relay.enabled=${OUTBOX_RELAY_ENABLED:false}
fawry.shared-kernel.message.outbox.max-retries=5
fawry.shared-kernel.message.outbox.batch-size=100

# Topic names (customizable per service)
debit.kafka.topic.ledger-double-entry=ledger.double-entry
debit.kafka.topic.ledger-balance-sheet=ledger.balance-sheet-accumulator
debit.kafka.topic.audit=audit.action-log
debit.kafka.topic.debit-completed=debit.completed
```

---

## 10. Implementation Plan (Step-by-Step)

### 10.1 Prerequisites Checklist

| Prerequisite | Status | Owner |
|-------------|--------|-------|
| OpenShift 4.12+ cluster available | Required | Platform team |
| `cluster-admin` or `strimzi-admin` access | Required | Platform team |
| AMQ Streams Operator installed (OperatorHub) | Required | Platform team |
| Namespace `kafka-super-sof-test` created | Required | Platform/DevOps |
| Namespace `super-sof-test` exists | Required | DevOps |
| Storage class available for PVCs | Required | Platform team |
| Network connectivity between namespaces | Required | Network team |
| Oracle schemas ready for outbox tables | Required | DBA |
| Helm charts updated with Kafka config | Required | DevOps |

### 10.2 Deployment Order

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    RECOMMENDED DEPLOYMENT ORDER                              │
│                                                                             │
│  ┌─────┐                                                                   │
│  │  1  │  AMQ Streams Operator (if not already installed)                   │
│  └──┬──┘                                                                   │
│     │                                                                       │
│     ▼                                                                       │
│  ┌─────┐                                                                   │
│  │  2  │  Kafka Cluster CR → Wait for "Ready"                              │
│  └──┬──┘                                                                   │
│     │                                                                       │
│     ▼                                                                       │
│  ┌─────┐                                                                   │
│  │  3  │  KafkaUser CR → credentials auto-generated into Secret            │
│  └──┬──┘                                                                   │
│     │                                                                       │
│     ▼                                                                       │
│  ┌─────┐                                                                   │
│  │  4  │  Wave 1 KafkaTopic CRs                                           │
│  └──┬──┘                                                                   │
│     │                                                                       │
│     ▼                                                                       │
│  ┌─────┐                                                                   │
│  │  5  │  Validate with CLI producer/consumer test                          │
│  └──┬──┘                                                                   │
│     │                                                                       │
│     ▼                                                                       │
│  ┌─────┐                                                                   │
│  │  6  │  Oracle: run Liquibase → create OUTBOX_EVENTS tables              │
│  └──┬──┘                                                                   │
│     │                                                                       │
│     ▼                                                                       │
│  ┌─────┐                                                                   │
│  │  7  │  Config Server deploy (needs Redis + Oracle + Kafka)              │
│  └──┬──┘                                                                   │
│     │                                                                       │
│     ▼                                                                       │
│  ┌─────┐                                                                   │
│  │  8  │  Merchant + Account services (foundation layer)                   │
│  └──┬──┘                                                                   │
│     │                                                                       │
│     ▼                                                                       │
│  ┌─────┐                                                                   │
│  │  9  │  Ledger Service (first Kafka consumer!)                           │
│  └──┬──┘                                                                   │
│     │                                                                       │
│     ▼                                                                       │
│  ┌─────┐                                                                   │
│  │ 10  │  Debit Service (first Kafka producer via outbox!)                 │
│  └──┬──┘                                                                   │
│     │                                                                       │
│     ▼                                                                       │
│  ┌─────┐                                                                   │
│  │ 11  │  End-to-end test: Debit → Kafka → Ledger                         │
│  └──┬──┘                                                                   │
│     │                                                                       │
│     ▼                                                                       │
│  ┌─────┐                                                                   │
│  │ 12  │  Wave 2 + 3 topics, remaining services                            │
│  └─────┘                                                                   │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### 10.3 Connectivity Validation Test

After the cluster is up, run this from any pod in `super-sof-test` namespace:

```bash
# Deploy a test producer
oc run kafka-producer -ti \
  --image=registry.redhat.io/amq-streams/kafka-37-rhel9:2.7.0 \
  --rm=true --restart=Never \
  -- bin/kafka-console-producer.sh \
  --bootstrap-server super-sof-kafka-kafka-bootstrap.kafka-super-sof-test.svc:9093 \
  --producer-property security.protocol=SSL \
  --producer-property ssl.truststore.location=/tmp/ca.p12 \
  --producer-property ssl.truststore.password=<password> \
  --topic test-connectivity

# Deploy a test consumer
oc run kafka-consumer -ti \
  --image=registry.redhat.io/amq-streams/kafka-37-rhel9:2.7.0 \
  --rm=true --restart=Never \
  -- bin/kafka-console-consumer.sh \
  --bootstrap-server super-sof-kafka-kafka-bootstrap.kafka-super-sof-test.svc:9093 \
  --consumer-property security.protocol=SSL \
  --consumer-property ssl.truststore.location=/tmp/ca.p12 \
  --consumer-property ssl.truststore.password=<password> \
  --topic test-connectivity --from-beginning
```

---

## 11. Security & Authentication

### 11.1 Security Model

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    KAFKA SECURITY LAYERS                                     │
│                                                                             │
│  ┌──────────────────────────────────────────────────────────────────────┐  │
│  │  Layer 1: ENCRYPTION (TLS)                                           │  │
│  │                                                                      │  │
│  │  • All traffic between clients and brokers is encrypted              │  │
│  │  • Certificates auto-generated by AMQ Streams operator               │  │
│  │  • CA certificate stored in Secret: <cluster>-cluster-ca-cert        │  │
│  │  • Auto-rotation supported                                           │  │
│  │                                                                      │  │
│  └──────────────────────────────────────────────────────────────────────┘  │
│                                                                             │
│  ┌──────────────────────────────────────────────────────────────────────┐  │
│  │  Layer 2: AUTHENTICATION (SCRAM-SHA-512 or Mutual TLS)               │  │
│  │                                                                      │  │
│  │  Option A: SCRAM-SHA-512 (username/password)                         │  │
│  │  • Simpler to manage                                                 │  │
│  │  • Credentials in Kubernetes Secrets                                  │  │
│  │  • Good for: test/staging environments                               │  │
│  │                                                                      │  │
│  │  Option B: Mutual TLS (client certificates)                          │  │
│  │  • Stronger security                                                 │  │
│  │  • Each service gets its own certificate                             │  │
│  │  • Good for: production environments                                 │  │
│  │                                                                      │  │
│  │  Recommendation for super-sof-test: SCRAM-SHA-512                    │  │
│  │                                                                      │  │
│  └──────────────────────────────────────────────────────────────────────┘  │
│                                                                             │
│  ┌──────────────────────────────────────────────────────────────────────┐  │
│  │  Layer 3: AUTHORIZATION (ACLs)                                       │  │
│  │                                                                      │  │
│  │  • Per-topic read/write permissions                                  │  │
│  │  • Per-consumer-group permissions                                    │  │
│  │  • Managed via KafkaUser CR                                          │  │
│  │                                                                      │  │
│  │  Example: super-sof-apps user can:                                   │  │
│  │  • WRITE to ledger.double-entry                                      │  │
│  │  • READ from debit.completed                                         │  │
│  │  • Cannot access other teams' topics                                 │  │
│  │                                                                      │  │
│  └──────────────────────────────────────────────────────────────────────┘  │
│                                                                             │
│  ┌──────────────────────────────────────────────────────────────────────┐  │
│  │  Layer 4: NETWORK POLICIES                                           │  │
│  │                                                                      │  │
│  │  • OpenShift NetworkPolicy restricts which pods can reach Kafka      │  │
│  │  • Only pods in super-sof-test namespace can connect                 │  │
│  │                                                                      │  │
│  └──────────────────────────────────────────────────────────────────────┘  │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### 11.2 Supported Authentication Mechanisms (from Red Hat docs)

| Mechanism | Description | Super SOF Recommendation |
|-----------|-------------|--------------------------|
| **mTLS** (mutual TLS) | Client certificate per service | Best for production (strongest) |
| **SCRAM-SHA-512** | Username/password | Best for test/staging (simpler) |
| **OAuth 2.0** | Token-based via authorization server | If SSO already exists org-wide |
| **Custom** | Any Kafka-supported plugin | Not needed |

### 11.3 Supported Authorization Mechanisms

| Mechanism | Description | Notes |
|-----------|-------------|-------|
| **Simple ACLs** | Per-user topic permissions | Managed via KafkaUser CR |
| **OAuth 2.0** | Policy-based from auth server | If using OAuth authentication |
| **OPA** (Open Policy Agent) | External policy engine | For complex multi-tenant rules |
| **Custom Authorizer** | Your own plugin | Not needed |

### 11.4 KafkaUser CR (SCRAM-SHA-512)

```yaml
apiVersion: kafka.strimzi.io/v1beta2
kind: KafkaUser
metadata:
  name: super-sof-apps
  namespace: kafka-super-sof-test
  labels:
    strimzi.io/cluster: super-sof-kafka
spec:
  authentication:
    type: scram-sha-512
  authorization:
    type: simple
    acls:
      # Allow produce and consume on all super-sof topics
      - resource:
          type: topic
          name: ledger
          patternType: prefix
        operations: [Read, Write, Describe, Create]
      - resource:
          type: topic
          name: debit
          patternType: prefix
        operations: [Read, Write, Describe, Create]
      - resource:
          type: topic
          name: payment
          patternType: prefix
        operations: [Read, Write, Describe, Create]
      - resource:
          type: topic
          name: reversal
          patternType: prefix
        operations: [Read, Write, Describe, Create]
      - resource:
          type: topic
          name: notification
          patternType: prefix
        operations: [Read, Write, Describe, Create]
      - resource:
          type: topic
          name: audit
          patternType: prefix
        operations: [Read, Write, Describe, Create]
      - resource:
          type: topic
          name: config
          patternType: prefix
        operations: [Read, Write, Describe, Create]
      - resource:
          type: topic
          name: merchant
          patternType: prefix
        operations: [Read, Write, Describe, Create]
      - resource:
          type: topic
          name: velocity
          patternType: prefix
        operations: [Read, Write, Describe, Create]
      - resource:
          type: topic
          name: gateway
          patternType: prefix
        operations: [Read, Write, Describe, Create]
      - resource:
          type: topic
          name: settlement
          patternType: prefix
        operations: [Read, Write, Describe, Create]
      # Consumer group access
      - resource:
          type: group
          name: super-sof
          patternType: prefix
        operations: [Read, Describe]
```

After this CR is applied, the User Operator creates a Secret named `super-sof-apps` containing the SCRAM credentials.

---

## 12. Best Practices

### 12.1 Topic Design

| Practice | Rationale |
|----------|-----------|
| Name topics as `<domain>.<event>` | Clear ownership: `ledger.double-entry`, `debit.completed` |
| Use 6 partitions for high-throughput topics | Allows 6 parallel consumers (can scale later) |
| Use 3 partitions for low-volume topics | Cache invalidation doesn't need high parallelism |
| Set `replication.factor=3` | Survive 2 broker failures |
| Set `min.insync.replicas=2` | Ensure at least 2 copies before acknowledging |
| Use `cleanup.policy=compact` for cache topics | Keep latest value per key (config, merchant cache) |
| Use `cleanup.policy=delete` + retention for events | Auto-purge old messages after 7 days |

### 12.2 Producer Best Practices

| Practice | Why | Super SOF Implementation |
|----------|-----|--------------------------|
| `acks=all` | Guarantees message written to all in-sync replicas | Default in shared-kernel |
| `enable.idempotence=true` | Prevents duplicate messages on retry | Default in shared-kernel |
| Use Transactional Outbox | Atomic DB + Kafka writes | shared-kernel handles this |
| Set meaningful message keys | Ensures ordering per entity | Use `merchantId`, `accountId`, etc. |
| Include correlation-id in headers | End-to-end tracing | shared-kernel MDC propagation |

### 12.3 Consumer Best Practices

| Practice | Why | Super SOF Implementation |
|----------|-----|--------------------------|
| `enable.auto.commit=false` | Manual offset control prevents data loss | shared-kernel factory |
| `auto.offset.reset=earliest` | Don't miss messages if consumer restarts | Default config |
| Handle poison pills gracefully | One bad message shouldn't kill the consumer | `SafeJsonDeserializer` |
| Make processing idempotent | At-least-once delivery means duplicates possible | Idempotency keys in all services |
| Use specific consumer group IDs | `${spring.application.name}` | Service name = group name |

### 12.4 Operations Best Practices

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    OPERATIONAL BEST PRACTICES                                │
│                                                                             │
│  ┌───────────────────────────────────────────────────────────────────────┐ │
│  │  DO                                                                   │ │
│  │                                                                       │ │
│  │  ✓ Provision topics via KafkaTopic CRs (GitOps)                       │ │
│  │  ✓ Monitor consumer lag (Prometheus + Grafana)                        │ │
│  │  ✓ Set alerts on consumer lag > threshold                             │ │
│  │  ✓ Enable outbox relay on ONE pod replica only                        │ │
│  │  ✓ Use persistent storage (not ephemeral) for brokers                 │ │
│  │  ✓ Test failover: kill a broker, verify recovery                      │ │
│  │  ✓ Keep Kafka version aligned with operator matrix                    │ │
│  │  ✓ Use NetworkPolicies to restrict Kafka access                       │ │
│  │                                                                       │ │
│  └───────────────────────────────────────────────────────────────────────┘ │
│                                                                             │
│  ┌───────────────────────────────────────────────────────────────────────┐ │
│  │  DON'T                                                                │ │
│  │                                                                       │ │
│  │  ✗ Don't enable topic auto-creation in production                     │ │
│  │  ✗ Don't set replication.factor=1 (single point of failure)           │ │
│  │  ✗ Don't use spring-kafka directly (bypass shared-kernel)             │ │
│  │  ✗ Don't enable outbox relay on ALL replicas (duplicate messages)     │ │
│  │  ✗ Don't store secrets in ConfigMaps (use Secrets!)                   │ │
│  │  ✗ Don't skip TLS even in test environments                          │ │
│  │  ✗ Don't provision all 30+ topics at once (use waves)                 │ │
│  │  ✗ Don't ignore DLQ messages (they indicate real failures)            │ │
│  │                                                                       │ │
│  └───────────────────────────────────────────────────────────────────────┘ │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### 12.5 Operator Deployment Best Practices (from Red Hat docs)

| Practice | Rationale |
|----------|-----------|
| Install ONE AMQ Streams operator per cluster | Multiple operators conflict on CRDs |
| Install operator in separate namespace from Kafka | Clear separation of concerns |
| Don't mix Strimzi + AMQ Streams in same cluster | They share CRDs and will conflict |
| Use version-specific update channel for production | Avoid unexpected breaking changes |
| Keep operator updated | Latest patches, security fixes |

### 12.6 Storage Best Practices

| Practice | Rationale |
|----------|-----------|
| Use **persistent-claim** (PVC) always | Ephemeral = data loss on pod restart |
| Set `deleteClaim: false` | Prevent accidental data loss |
| Filesystem must be XFS or EXT4 | Kafka requirement |
| Size based on: retention * throughput * replication | Avoid disk-full scenarios |
| Monitor disk usage with alerts at 70% | Proactive scaling |

### 12.7 Outbox Relay — Single-Replica Rule

```
┌─────────────────────────────────────────────────────────────────────────────┐
│  WHY only ONE relay replica?                                                │
│                                                                             │
│  If 3 pods all run the outbox relay:                                        │
│                                                                             │
│  Pod 1: SELECT PENDING → Publish msg1 → Mark SENT                          │
│  Pod 2: SELECT PENDING → Publish msg1 → Mark SENT  ← DUPLICATE!           │
│  Pod 3: SELECT PENDING → Publish msg1 → Mark SENT  ← DUPLICATE!           │
│                                                                             │
│  Solutions:                                                                 │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  Option A: Environment variable (simple)                            │   │
│  │  • Set OUTBOX_RELAY_ENABLED=true only on pod-0 (StatefulSet)       │   │
│  │  • Or use a ConfigMap with specific pod targeting                    │   │
│  │                                                                     │   │
│  │  Option B: Leader election (robust)                                 │   │
│  │  • Spring Integration Kubernetes leader election                     │   │
│  │  • Only the elected leader enables the relay                        │   │
│  │                                                                     │   │
│  │  Option C: Database row-level lock (shared-kernel)                  │   │
│  │  • SELECT FOR UPDATE SKIP LOCKED                                    │   │
│  │  • Multiple relays safe but adds DB contention                      │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  Recommendation: Option A for test, Option B for production                 │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 13. Monitoring, Metrics & Observability

### 13.1 Monitoring Stack (from Red Hat AMQ Streams docs)

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    COMPLETE MONITORING STACK                                 │
│                                                                             │
│  ┌───────────────────────────────────────────────────────────────────────┐ │
│  │  Kafka Cluster (super-sof-kafka)                                      │ │
│  │                                                                       │ │
│  │  Brokers expose JMX metrics ──► Prometheus scrapes them               │ │
│  │                                                                       │ │
│  └───────────────────────┬───────────────────────────────────────────────┘ │
│                          │                                                  │
│                          ▼                                                  │
│  ┌───────────────────────────────────────────────────────────────────────┐ │
│  │  Kafka Exporter (optional, deployed with Kafka CR)                    │ │
│  │                                                                       │ │
│  │  Adds EXTRA metrics:                                                  │ │
│  │  • Consumer group lag per partition                                    │ │
│  │  • Topic offset rates                                                 │ │
│  │  • Consumer group state                                               │ │
│  │                                                                       │ │
│  └───────────────────────┬───────────────────────────────────────────────┘ │
│                          │                                                  │
│                          ▼                                                  │
│  ┌───────────────────────────────────────────────────────────────────────┐ │
│  │  Prometheus (scrapes metrics from Kafka + Exporter + services)        │ │
│  │                                                                       │ │
│  │  ┌───────────────────────────────────────────────────────────────┐   │ │
│  │  │  Alertmanager                                                  │   │ │
│  │  │  • Under-replicated partitions alert                           │   │ │
│  │  │  • Consumer lag growing alert                                  │   │ │
│  │  │  • Broker offline alert                                        │   │ │
│  │  │  → Sends to Slack / PagerDuty / Email                         │   │ │
│  │  └───────────────────────────────────────────────────────────────┘   │ │
│  │                                                                       │ │
│  └───────────────────────┬───────────────────────────────────────────────┘ │
│                          │                                                  │
│                          ▼                                                  │
│  ┌───────────────────────────────────────────────────────────────────────┐ │
│  │  Grafana (dashboards — AMQ Streams provides sample JSON files)        │ │
│  │                                                                       │ │
│  │  ┌──────────────────────┐  ┌──────────────────────┐                  │ │
│  │  │  Kafka Dashboard     │  │  Exporter Dashboard  │                  │ │
│  │  │  • Broker metrics    │  │  • Consumer lag      │                  │ │
│  │  │  • Topic throughput  │  │  • Group status      │                  │ │
│  │  │  • ISR status        │  │  • Partition offsets  │                  │ │
│  │  └──────────────────────┘  └──────────────────────┘                  │ │
│  │                                                                       │ │
│  └───────────────────────────────────────────────────────────────────────┘ │
│                                                                             │
│  ┌───────────────────────────────────────────────────────────────────────┐ │
│  │  OpenTelemetry (Distributed Tracing)                                  │ │
│  │                                                                       │ │
│  │  • End-to-end tracing: Producer → Kafka → Consumer                   │ │
│  │  • Correlation-ID propagation (shared-kernel MDC)                     │ │
│  │  • Supported in: Kafka Connect, MirrorMaker 2, Bridge                │ │
│  │  • Super SOF: correlation-id in Kafka headers via shared-kernel       │ │
│  │                                                                       │ │
│  └───────────────────────────────────────────────────────────────────────┘ │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### 13.2 Enabling Kafka Exporter in Kafka CR

```yaml
spec:
  kafkaExporter:
    topicRegex: ".*"
    groupRegex: ".*"
    resources:
      requests:
        cpu: 200m
        memory: 64Mi
      limits:
        cpu: 500m
        memory: 128Mi
```

### 13.3 Key Metrics to Monitor

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    KAFKA MONITORING DASHBOARD                                │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  BROKER HEALTH                                                      │   │
│  │                                                                     │   │
│  │  • Active controllers: 1 (exactly one!)                             │   │
│  │  • Under-replicated partitions: 0 (should always be 0)             │   │
│  │  • Offline partitions: 0 (CRITICAL if > 0)                         │   │
│  │  • ISR shrink/expand rate                                           │   │
│  │  • Disk usage per broker                                            │   │
│  │  • Network I/O                                                      │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  CONSUMER LAG (most important metric!)                              │   │
│  │                                                                     │   │
│  │  Consumer Group              Topic                    Lag           │   │
│  │  ─────────────────────────── ──────────────────────── ───────      │   │
│  │  ledger-service              ledger.double-entry       0      ✓    │   │
│  │  ledger-service              ledger.balance-sheet      2      ✓    │   │
│  │  bfr-service                 debit.completed          150    ⚠    │   │
│  │  notification-service        notification.sms         5000   ✗    │   │
│  │                                                                     │   │
│  │  Alert thresholds:                                                  │   │
│  │  • WARNING: lag > 100 for > 5 minutes                              │   │
│  │  • CRITICAL: lag > 1000 for > 2 minutes                            │   │
│  │  • CRITICAL: lag growing continuously                               │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  OUTBOX HEALTH                                                      │   │
│  │                                                                     │   │
│  │  • PENDING count per service (should stay near 0)                   │   │
│  │  • DLQ count (requires investigation if > 0)                        │   │
│  │  • Relay throughput (messages/second)                               │   │
│  │  • Relay errors                                                     │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  PRODUCER METRICS                                                   │   │
│  │                                                                     │   │
│  │  • Request rate (messages/second)                                   │   │
│  │  • Error rate                                                       │   │
│  │  • Average latency                                                  │   │
│  │  • Record queue time                                                │   │
│  │                                                                     │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### 13.4 Troubleshooting Common Issues

| Symptom | Likely Cause | Resolution |
|---------|-------------|-----------|
| Consumer lag growing | Consumer too slow or down | Scale consumers, check for errors in logs |
| Messages in DLQ | Deserialization or processing failure | Check DLQ admin API, fix and replay |
| Connection refused | Wrong bootstrap address or network policy | Verify service DNS, check NetworkPolicy |
| Authentication failed | Wrong credentials or expired | Check KafkaUser secret, re-sync |
| `NotLeaderForPartition` | Broker leadership change (normal) | Retry handles this automatically |
| Under-replicated partitions | Broker overloaded or down | Check broker pod health, storage |

---

## 14. Kafka Connect & Bridge (Optional Components)

### 14.1 Kafka Connect

Kafka Connect is a framework for streaming data between Kafka and external systems using **connector plugins**. It's relevant to Super SOF if you later need to:
- Stream database changes to Kafka (CDC with Debezium)
- Export Kafka events to data lakes or warehouses
- Import data from external systems

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    KAFKA CONNECT ARCHITECTURE                                │
│                                                                             │
│  ┌───────────────────────────────────────────────────────────────────────┐ │
│  │  External Systems                                                     │ │
│  │                                                                       │ │
│  │  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────┐            │ │
│  │  │  Oracle  │  │  S3/GCS  │  │Elastics- │  │  Other   │            │ │
│  │  │   DB     │  │  Bucket  │  │  earch   │  │  System  │            │ │
│  │  └────┬─────┘  └────┬─────┘  └────┬─────┘  └────┬─────┘            │ │
│  │       │              │              │              │                  │ │
│  └───────┼──────────────┼──────────────┼──────────────┼──────────────────┘ │
│          │              │              │              │                     │
│  ┌───────▼──────────────▼──────────────▼──────────────▼──────────────────┐ │
│  │  Kafka Connect Cluster                                                │ │
│  │                                                                       │ │
│  │  ┌────────────────┐  ┌────────────────┐  ┌────────────────┐         │ │
│  │  │ Source Connector│  │ Sink Connector │  │ Source Connector│         │ │
│  │  │ (Debezium CDC) │  │ (S3 Sink)      │  │ (JDBC Source)  │         │ │
│  │  └────────┬───────┘  └────────┬───────┘  └────────┬───────┘         │ │
│  │           │                   │                    │                  │ │
│  │  ┌────────▼───────────────────▼────────────────────▼───────────┐     │ │
│  │  │                    Workers (pods)                            │     │ │
│  │  │  • Convert data formats                                     │     │ │
│  │  │  • Apply transforms (SMTs)                                  │     │ │
│  │  │  • Manage offsets                                           │     │ │
│  │  └─────────────────────────────────────────────────────────────┘     │ │
│  └───────────────────────────────────┬───────────────────────────────────┘ │
│                                      │                                     │
│                                      ▼                                     │
│  ┌───────────────────────────────────────────────────────────────────────┐ │
│  │                    Kafka Cluster (super-sof-kafka)                     │ │
│  └───────────────────────────────────────────────────────────────────────┘ │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Current Super SOF status:** Kafka Connect is **NOT required** for initial deployment. Services produce/consume directly via shared-kernel outbox. Consider Kafka Connect later for:
- CDC from Oracle → Kafka (if event sourcing is needed)
- Exporting audit events to Elasticsearch/data lake

### 14.2 Kafka Bridge (HTTP API)

The Kafka Bridge provides a **REST API** for HTTP-based clients to interact with Kafka without the native protocol:

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    KAFKA BRIDGE                                              │
│                                                                             │
│  ┌──────────┐       ┌──────────────┐       ┌──────────────┐               │
│  │  HTTP    │       │  Kafka       │       │  Kafka       │               │
│  │  Client  │──────►│  Bridge      │──────►│  Cluster     │               │
│  │  (any    │ REST  │  (pod)       │ Kafka │              │               │
│  │  language)│ API   │  port: 8080  │ proto │              │               │
│  └──────────┘       └──────────────┘       └──────────────┘               │
│                                                                             │
│  Use cases:                                                                 │
│  • Non-Java clients needing Kafka access                                    │
│  • Serverless functions                                                     │
│  • Quick admin tools                                                        │
│                                                                             │
│  Super SOF status: NOT needed (all services are Java/Spring Boot)           │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 15. Cruise Control — Cluster Rebalancing

### 15.1 What is Cruise Control?

As your Kafka cluster operates, partitions can become **unevenly distributed** across brokers. Cruise Control monitors workload and proposes rebalancing operations.

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    CRUISE CONTROL WORKFLOW                                   │
│                                                                             │
│  ┌────────────────────────────────────────────────────────────────────┐    │
│  │  BEFORE REBALANCE                                                  │    │
│  │                                                                    │    │
│  │  Broker 0: ████████████████████████ (80% disk, high CPU)          │    │
│  │  Broker 1: ████████ (30% disk, low CPU)                           │    │
│  │  Broker 2: ██████ (20% disk, idle)                                │    │
│  │                                                                    │    │
│  └────────────────────────────────────────────────────────────────────┘    │
│                          │                                                  │
│                          ▼                                                  │
│  ┌────────────────────────────────────────────────────────────────────┐    │
│  │  Cruise Control generates optimization proposal                    │    │
│  │  • Move partitions from Broker 0 → Broker 1, Broker 2             │    │
│  │  • Based on: CPU, disk, network utilization                        │    │
│  │                                                                    │    │
│  │  Apply via: KafkaRebalance CR (approve manually or auto)           │    │
│  └────────────────────────────────────────────────────────────────────┘    │
│                          │                                                  │
│                          ▼                                                  │
│  ┌────────────────────────────────────────────────────────────────────┐    │
│  │  AFTER REBALANCE                                                   │    │
│  │                                                                    │    │
│  │  Broker 0: █████████████ (45% disk, balanced)                     │    │
│  │  Broker 1: ████████████ (40% disk, balanced)                      │    │
│  │  Broker 2: ██████████ (35% disk, balanced)                        │    │
│  │                                                                    │    │
│  └────────────────────────────────────────────────────────────────────┘    │
│                                                                             │
│  When to use:                                                               │
│  • After adding/removing brokers                                            │
│  • When you notice uneven consumer lag                                      │
│  • Periodic maintenance (e.g., monthly)                                     │
│                                                                             │
│  Super SOF: Enable Cruise Control in production Kafka CR.                   │
│  For test with 3 brokers, it's optional.                                    │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### 15.2 Enabling Cruise Control

Add to your Kafka CR:

```yaml
spec:
  cruiseControl:
    resources:
      requests:
        memory: 512Mi
        cpu: "200m"
      limits:
        memory: 1Gi
        cpu: "500m"
```

---

## 16. Disaster Recovery & MirrorMaker 2

### 16.1 When You Need Cross-Cluster Replication

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    MIRRORMAKER 2 — CROSS-CLUSTER REPLICATION                 │
│                                                                             │
│  ┌────────────────────────┐         ┌────────────────────────┐             │
│  │  Source Cluster         │         │  Target Cluster         │             │
│  │  (Production)          │         │  (DR Site / Secondary)  │             │
│  │                        │         │                         │             │
│  │  ┌────┐ ┌────┐ ┌────┐ │  MM2    │  ┌────┐ ┌────┐ ┌────┐ │             │
│  │  │ B0 │ │ B1 │ │ B2 │ │ ──────► │  │ B0 │ │ B1 │ │ B2 │ │             │
│  │  └────┘ └────┘ └────┘ │         │  └────┘ └────┘ └────┘ │             │
│  │                        │         │                         │             │
│  │  Topics:               │         │  Topics (mirrored):     │             │
│  │  ledger.double-entry   │         │  source.ledger.double.. │             │
│  │  debit.completed       │         │  source.debit.completed │             │
│  │  audit.action-log      │         │  source.audit.action..  │             │
│  │                        │         │                         │             │
│  └────────────────────────┘         └────────────────────────┘             │
│                                                                             │
│  Use cases:                                                                 │
│  • Disaster recovery (failover to secondary site)                           │
│  • Geographic distribution (reduce latency)                                 │
│  • Data aggregation (merge multiple sources)                                │
│                                                                             │
│  Super SOF status: NOT needed for test/UAT.                                 │
│  Plan for PRODUCTION when DR requirements are defined.                      │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## 17. FAQ — Common Questions & Answers

### Q1: "Why can't we just use REST for everything?"

**Answer:** REST is synchronous — if the downstream service is down, your request fails. With Kafka:
- Messages persist even during outages (7-day retention)
- One producer event can reach many consumers without N API calls
- Services are decoupled: Debit Service doesn't need to know if Audit exists
- Replay capability: reprocess old events for debugging or new consumers

### Q2: "Does Kafka guarantee messages are delivered exactly once?"

**Answer:** Kafka provides **at-least-once** delivery by default. Combined with our **transactional outbox** and **idempotency keys** in every service, we achieve **effectively exactly-once** semantics:
- Outbox guarantees publish (at-least-once from DB to Kafka)
- Idempotency keys in consumers prevent duplicate processing
- `enable.idempotence=true` on producers prevents broker-level duplicates

### Q3: "What if Kafka goes down?"

**Answer:**
- With 3 brokers and `replication.factor=3`, we can lose **2 brokers** and still serve reads/writes
- If ALL brokers go down, messages stay in the **outbox table** (they're in Oracle, which has its own HA)
- When Kafka recovers, the relay catches up automatically
- No data loss in any scenario

### Q4: "How much storage does Kafka need?"

**Answer:** Depends on message volume and retention. For Super SOF test:
- Estimated: ~10-50 GB per broker for 7-day retention
- Configured: 100Gi per broker (generous for growth)
- ZooKeeper: 10Gi per node (minimal metadata)
- Monitor disk usage and adjust retention if needed

### Q5: "Why AMQ Streams and not plain Apache Kafka?"

**Answer:**
- AMQ Streams IS Apache Kafka, packaged with an operator for OpenShift
- Operator handles: deployment, upgrades, certificate rotation, scaling
- Red Hat support: critical for production issues
- Certified for OpenShift: tested with our platform version
- GitOps-friendly: everything is declarative CRs (YAML)

### Q6: "Do we need a separate Kafka cluster per environment?"

**Answer:** Yes, recommended:
- **Test:** `kafka-super-sof-test` (3 brokers, smaller resources)
- **UAT:** `kafka-super-sof-uat` (3 brokers, production-like)
- **Production:** `kafka-super-sof-prod` (3+ brokers, full resources, HA)

This prevents test data from polluting production and allows independent upgrades.

### Q7: "What is the 'shared-kernel' and why can't services use spring-kafka directly?"

**Answer:** The shared-kernel:core-message library provides:
- **Transactional outbox** (atomic DB+Kafka writes)
- **Poison-pill safe deserialization** (one bad message doesn't kill the consumer)
- **Correlation-ID propagation** (trace requests across services)
- **DLQ management** (admin API for failed messages)
- **Standardized configuration** (less room for misconfiguration)

Using `spring-kafka` directly would bypass all these safety mechanisms.

### Q8: "How do we handle message ordering?"

**Answer:**
- Kafka guarantees ordering **within a partition**
- We use message keys (e.g., `accountId`) to ensure all events for one entity go to the same partition
- With 6 partitions, events for the same account are always in order
- Cross-entity ordering is not guaranteed (and rarely needed)

### Q9: "What happens to the Outbox table over time? Will it grow forever?"

**Answer:** No:
- `purge-interval-hours=72` means SENT rows are deleted after 3 days
- Only PENDING and DLQ rows persist
- DLQ rows require manual investigation and replay

### Q10: "Who manages Kafka? DevOps or the application team?"

**Answer:** Shared responsibility:

| Responsibility | Owner |
|---------------|-------|
| Operator installation & upgrades | Platform team |
| Kafka cluster CR (infra) | Platform/DevOps |
| KafkaTopic CRs | Service team (via GitOps PR) |
| KafkaUser + ACLs | Platform team (security) |
| Application Kafka config | Service team (in Helm values) |
| Monitoring & alerting | SRE / DevOps |
| Outbox DLQ triage | Service team |

### Q11: "What's the difference between ZooKeeper and KRaft?"

**Answer:**
- **ZooKeeper:** Traditional metadata management (separate cluster of 3 nodes)
- **KRaft:** New built-in consensus (no separate ZooKeeper needed, simpler)
- AMQ Streams 2.7 supports both; **KRaft is recommended for new installs**
- Check your operator version for KRaft GA status

### Q12: "How does this affect our CI/CD pipeline?"

**Answer:**
- CI pipeline (GitLab) builds images → pushes to Harbor (no Kafka involvement)
- CD (ArgoCD) deploys Helm charts that **reference** Kafka via application.properties
- Kafka CRs are deployed separately (platform GitOps, not app pipeline)
- The only app-side change: Helm values now include Kafka env vars and cert mounts

---

### Q13: "What is the Streams for Apache Kafka Console?"

**Answer:** AMQ Streams 2.7 includes a **technology preview** of a web-based console for managing Kafka clusters. It provides:
- Real-time cluster monitoring (brokers, topics, partitions)
- Consumer group visualization
- Topic message browsing

It's optional and deployed separately after the Kafka cluster is up. Good for debugging but not required.

### Q14: "What about FIPS compliance?"

**Answer:** When running on a FIPS-enabled OpenShift cluster, AMQ Streams automatically switches to FIPS-compliant cryptographic modules via OpenJDK. Important:
- SCRAM-SHA-512 passwords must be at least **32 characters** in FIPS mode
- May require slightly more memory (~512Mi minimum)
- No code changes needed in Super SOF services

### Q15: "Can we use `oc` commands to manage Kafka resources?"

**Answer:** Yes. All Kafka CRDs have short names for convenience:

| Resource | Short Name | Example Command |
|----------|-----------|-----------------|
| Kafka | `k` | `oc get k` |
| KafkaTopic | `kt` | `oc get kt` |
| KafkaUser | `ku` | `oc get ku` |
| KafkaConnect | `kc` | `oc get kc` |
| KafkaNodePool | `knp` | `oc get knp` |
| KafkaRebalance | `kr` | `oc get kr` |

Get all Streams for Apache Kafka resources at once:
```bash
oc get strimzi
```

Get bootstrap address from cluster status:
```bash
oc get kafka super-sof-kafka -o=jsonpath='{.status.listeners[?(@.name=="tls")].bootstrapServers}'
```

---

## 18. Glossary

| Term | Definition |
|------|-----------|
| **AMQ Streams** | Red Hat's distribution of Apache Kafka for OpenShift (based on Strimzi 0.40.x) |
| **Strimzi** | Open-source Kafka operator that AMQ Streams is based on |
| **Broker** | A single Kafka server process that stores and serves messages |
| **Topic** | A named channel for messages (like a database table for events) |
| **Partition** | A subset of a topic; unit of parallelism and ordering |
| **Offset** | A message's position number within its partition |
| **Consumer Group** | A set of consumers sharing topic partitions for load balancing |
| **Consumer Lag** | How far behind a consumer is from the latest message (critical metric!) |
| **ISR** | In-Sync Replicas — broker copies that are fully caught up with the leader |
| **Transactional Outbox** | Pattern: write event to DB table atomically, relay to Kafka async |
| **DLQ** | Dead Letter Queue — where failed messages go after max retries |
| **Idempotency Key** | A unique ID ensuring an operation is processed only once even on retry |
| **KRaft** | Kafka Raft — built-in metadata consensus replacing ZooKeeper |
| **ZooKeeper** | Legacy external cluster coordination service (being phased out) |
| **Node Pool** | A group of Kafka nodes with the same role and configuration |
| **CRD** | Custom Resource Definition — extends Kubernetes API with new types |
| **CR** | Custom Resource — an instance of a CRD (e.g., a Kafka cluster YAML) |
| **Cluster Operator** | The main AMQ Streams operator that deploys/manages Kafka clusters |
| **Entity Operator** | Comprises Topic Operator + User Operator; manages topics and users |
| **Topic Operator** | Watches KafkaTopic CRs and reconciles with actual Kafka topics |
| **User Operator** | Watches KafkaUser CRs and manages credentials + ACLs |
| **SCRAM-SHA-512** | Password-based authentication mechanism (min 32 chars in FIPS mode) |
| **Mutual TLS (mTLS)** | Certificate-based authentication (both client and server verify each other) |
| **ACL** | Access Control List — defines who can read/write which topics |
| **Kafka Exporter** | Sidecar that exposes consumer lag metrics to Prometheus |
| **Cruise Control** | Auto-rebalancing tool for partition distribution across brokers |
| **Kafka Connect** | Framework for streaming data between Kafka and external systems |
| **Kafka Bridge** | HTTP/REST API gateway to Kafka for non-Java clients |
| **MirrorMaker 2** | Cross-cluster replication tool for disaster recovery |
| **StrimziPodSet** | Internal resource managing Kafka pod lifecycle (don't touch!) |
| **shared-kernel** | Super SOF library providing Kafka outbox, DTOs, and consumer infra |
| **sof-core** | Super SOF library containing all gRPC `.proto` contracts |
| **Correlation ID** | Unique request trace ID propagated across services via MDC + Kafka headers |
| **FIPS** | Federal Information Processing Standards — auto-enabled on FIPS OpenShift |

---

## Appendix A: Service ↔ Kafka Topic Mapping (Full)

| Service | Produces To | Consumes From |
|---------|-------------|---------------|
| **Debit Transaction** | `ledger.double-entry`, `ledger.balance-sheet-accumulator`, `debit.completed`, `audit.action-log` | `debit.execute`, `debit.scheduled`, `payment.validated` |
| **Payment Notification** | `ledger.double-entry`, `ledger.balance-sheet-accumulator`, `payment.notify.completed`, `notification.sms`, `notification.email`, `audit.action-log` | `payment.notify` |
| **Reversal** | `ledger.double-entry`, `ledger.balance-sheet-accumulator`, `reversal.completed`, `reversal.failed`, `notification.sms`, `audit.action-log` | `reversal.reverse.add`, `reversal.notify.add`, `reversal.scheduled.cancel`, `settlement.auto-reverse` |
| **Ledger** | `notification.sms` | `ledger.double-entry`, `ledger.balance-sheet-accumulator` |
| **Config Server** | `config.invalidation` | — |
| **Merchant Configuration** | `merchant.config.events`, `merchant.cache.invalidation` | — |
| **Velocity & Fraud** | `velocity.violations`, `velocity.criteria.invalidated` | `velocity.criteria.batch.upload`, `config.invalidation` |
| **Balance & Reporting** | `statement.created`, `statement.paid`, `statement.payment.due`, `report.generated`, `notification.sms`, `notification.email` | `debit.completed`, `payment.notify.completed`, `reversal.completed`, `refund.completed` |
| **API Gateway** | `gateway.request.log` | — |
| **User Management** | `notification.sms` | — |

---

## Appendix B: Quick Reference Card

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    SUPER SOF KAFKA — QUICK REFERENCE                         │
│                                                                             │
│  Cluster Name:        super-sof-kafka                                       │
│  Namespace (Kafka):   kafka-super-sof-test                                  │
│  Namespace (Apps):    super-sof-test                                        │
│                                                                             │
│  Bootstrap Address:                                                         │
│    super-sof-kafka-kafka-bootstrap.kafka-super-sof-test.svc:9093            │
│                                                                             │
│  Auth:               SCRAM-SHA-512 over TLS                                 │
│  User Secret:        super-sof-apps (in kafka-super-sof-test ns)            │
│  CA Secret:          super-sof-kafka-cluster-ca-cert                        │
│                                                                             │
│  Brokers:            3                                                      │
│  Default Partitions: 6                                                      │
│  Replication Factor: 3                                                      │
│  Min ISR:            2                                                      │
│  Retention:          7 days (168 hours)                                     │
│                                                                             │
│  Operator:           Red Hat AMQ Streams (Strimzi-based)                    │
│  Installed via:      OperatorHub                                            │
│  Managed by:         Platform/DevOps team                                   │
│                                                                             │
│  GitOps Location:    argocd-infrastructure/platform-kafka/super-sof-test/   │
│  App Kafka Config:   apps-helm-charts/super-sof/<service>/values/           │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Appendix C: Related Documentation

| Document | Location |
|----------|----------|
| **Red Hat Official Docs** | |
| AMQ Streams Overview | [Streams for Apache Kafka on OpenShift Overview](https://docs.redhat.com/en/documentation/red_hat_streams_for_apache_kafka/2.7/html-single/streams_for_apache_kafka_on_openshift_overview/index) |
| Getting Started Guide | [Getting Started with Streams for Apache Kafka on OpenShift](https://docs.redhat.com/en/documentation/red_hat_streams_for_apache_kafka/2.7/html-single/getting_started_with_streams_for_apache_kafka_on_openshift/index) |
| Deploying & Managing (Full Reference) | [Deploying and Managing Streams for Apache Kafka on OpenShift](https://docs.redhat.com/en/documentation/red_hat_streams_for_apache_kafka/2.7/html-single/deploying_and_managing_streams_for_apache_kafka_on_openshift/index) |
| Strimzi Documentation | [strimzi.io/docs](https://strimzi.io/docs/) |
| **Super SOF Internal Docs** | |
| Super SOF Wiki — Overview | `super-sof.wiki/1.-Overview.md` |
| Super SOF Wiki — All Kafka Events | `super-sof.wiki/6.-All-Kafka-Events.md` |
| Super SOF Wiki — Dependency Calls | `super-sof.wiki/5.-Complete-Internal-Dependency-Calls.md` |
| Super SOF Wiki — shared-kernel | `super-sof.wiki/4.2-shared-kernel.md` |
| Super SOF Wiki — Config Server | `super-sof.wiki/3.9-Config-Server.md` |
| Super SOF Wiki — Debit Service | `super-sof.wiki/2.7-Debit-Transaction-Service.md` |
| Infra & Deployment Master Plan | `SUPER-SOF-INFRA-AND-DEPLOYMENT-PLAN.md` |
| **GitOps Repos** | |
| Argo CD ApplicationSet | `argocd-infrastructure/application-sets/super-sof/` |
| Argo CD AppProject | `argocd-infrastructure/projects/super-sof.yaml` |
| Helm Values | `apps-helm-charts/super-sof/<service>/values/` |
| GitLab CI | `gitlab-ci-files/super-sof/.super-sof.gitlab-ci.yml` |

---

**Document Owner:** DevOps / SOF Architecture Team  
**Review Cycle:** Update after each wave deployment  
**Next Milestone:** Wave 0 connectivity test → Wave 1 Ledger topics live
