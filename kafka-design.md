# Kafka on OpenShift — Architecture & Design

## 1. What Are We Building

A shared Apache Kafka cluster on OpenShift, managed by the **AMQ Streams operator** (Red Hat's supported Strimzi). The operator turns Kafka management into Kubernetes-native YAML — you declare what you want, the operator builds and maintains it.

```
 You write YAML                    Operator does the work
 ─────────────                     ──────────────────────
 Kafka CR          ──────────►     3 broker pods + PVCs + certs + config
 KafkaTopic CR     ──────────►     Topic created with RF=3, partitions, retention
 KafkaUser CR      ──────────►     User + password Secret + ACLs applied
```

---

## 2. High-Level Architecture

### 2.1 How namespaces relate

```mermaid
flowchart TB
    subgraph OCP["OpenShift Cluster (ocpdev)"]

        subgraph OPS["openshift-operators namespace"]
            CO["AMQ Streams<br/>Cluster Operator<br/>(watches specific namespaces)"]
        end

        subgraph KNS["supersof-kafka-test namespace"]
            B1["Broker 0<br/>KRaft + Broker"]
            B2["Broker 1<br/>KRaft + Broker"]
            B3["Broker 2<br/>KRaft + Broker"]
            EO["Entity Operator<br/>(manages topics + users)"]
            CC["Cruise Control<br/>(rebalancing)"]
            KE["Kafka Exporter<br/>(lag metrics)"]
            PV1["PVC 50Gi"]
            PV2["PVC 50Gi"]
            PV3["PVC 50Gi"]
            B1 --- PV1
            B2 --- PV2
            B3 --- PV3
        end

        subgraph APP1["super-sof-test namespace"]
            A1["debit-svc"]
            A2["ledger-svc"]
            A3["pmt-notify-svc"]
            A4["...other sof services"]
            KU1["KafkaUser CRs"]
            KT1["KafkaTopic CRs"]
        end

        subgraph APP2["fawrypay-test namespace (future)"]
            F1["checkout-svc"]
            KU2["KafkaUser CRs"]
            KT2["KafkaTopic CRs"]
        end
    end

    CO -->|"creates & manages"| B1
    CO -->|"creates & manages"| B2
    CO -->|"creates & manages"| B3
    CO -->|"creates & manages"| EO
    EO -->|"reconciles"| KU1
    EO -->|"reconciles"| KT1
    EO -->|"reconciles"| KU2
    EO -->|"reconciles"| KT2
    A1 -->|"TLS:9093<br/>SCRAM-SHA-512"| B1
    A2 -->|"TLS:9093"| B2
    A3 -->|"TLS:9093"| B3
    F1 -.->|"TLS:9093<br/>(future)"| B1
```

**Key points:**
- The **operator** lives in `openshift-operators` — installed once, watches only the namespaces we specify.
- The **broker pods** live in `supersof-kafka-test` — isolated from app workloads.
- The **app pods** live in their own namespace (`super-sof-test`) — they connect to brokers via TLS on port 9093.
- Future tenants (`fawrypay-test`, `supplychain-test`) connect to the **same brokers** — just add their namespace to the operator's watch list.

### 2.2 Why separate namespaces?

```mermaid
flowchart LR
    subgraph INFRA["supersof-kafka-test<br/>(infrastructure)"]
        K["Kafka Brokers<br/>Own CPU/mem quota<br/>Own PVC storage<br/>Platform team manages"]
    end

    subgraph APP["super-sof-test<br/>(application)"]
        S["App Pods<br/>Own CPU/mem quota<br/>Dev team manages"]
    end

    subgraph APP2["fawrypay-test<br/>(another app)"]
        F["App Pods<br/>Different team"]
    end

    S -->|"connect on :9093"| K
    F -.->|"connect on :9093"| K
```

- **Resource isolation:** a bad deploy in the app namespace cannot starve the Kafka brokers.
- **Multi-tenancy:** any namespace can connect — not locked to one app.
- **RBAC:** app devs cannot accidentally modify broker config.

---

## 3. Design Choices Summary

### 3.1 Why AMQ Streams (not manual setup)

```mermaid
flowchart LR
    subgraph MANUAL["Manual approach"]
        M1["Write StatefulSet YAML"] --> M2["Write PVC templates"]
        M2 --> M3["Write ConfigMaps"]
        M3 --> M4["Manage TLS certs manually"]
        M4 --> M5["Write scripts for<br/>topic creation"]
        M5 --> M6["Write scripts for<br/>user ACLs"]
        M6 --> M7["Handle rolling upgrades<br/>yourself"]
    end

    subgraph OPERATOR["AMQ Streams operator"]
        O1["Write one Kafka CR"] --> O2["Operator handles<br/>ALL of the above"]
    end

    style OPERATOR fill:#2d5,color:#fff
    style MANUAL fill:#d55,color:#fff
```

### 3.2 Why KRaft (not ZooKeeper)

```mermaid
flowchart TB
    subgraph ZK["ZooKeeper mode (old)"]
        direction LR
        ZK1["ZK pod 1"]
        ZK2["ZK pod 2"]
        ZK3["ZK pod 3"]
        KB1["Broker 1"]
        KB2["Broker 2"]
        KB3["Broker 3"]
        ZK1 --- KB1
        ZK2 --- KB2
        ZK3 --- KB3
    end

    subgraph KRAFT["KRaft mode (selected)"]
        direction LR
        KR1["Broker 1<br/>+ controller"]
        KR2["Broker 2<br/>+ controller"]
        KR3["Broker 3<br/>+ controller"]
    end

    style ZK fill:#d55,color:#fff
    style KRAFT fill:#2d5,color:#fff
```

| | ZooKeeper | KRaft |
|---|---|---|
| Pods | 6 (3 ZK + 3 broker) | **3** (combined) |
| Failover speed | Slow (ZK election) | **Fast** (Raft consensus) |
| Status | Deprecated | **Current standard** |

### 3.3 Why 3 brokers

```mermaid
flowchart LR
    subgraph WRITE["Producer writes (acks=all)"]
        P["debit-svc<br/>produces event"]
    end

    subgraph CLUSTER["3-broker cluster"]
        B1["Broker 0<br/>LEADER ✓"]
        B2["Broker 1<br/>FOLLOWER ✓"]
        B3["Broker 2<br/>FOLLOWER ✓"]
    end

    P -->|"write"| B1
    B1 -->|"replicate"| B2
    B1 -->|"replicate"| B3
    B1 -->|"ack after 2/3<br/>confirm (min.insync=2)"| P
```

The shared-kernel uses `acks=all` and `enable.idempotence=true`. This means:
- Every message is written to **all 3 brokers** (replication factor = 3).
- The producer waits for **at least 2** to confirm (`min.insync.replicas=2`).
- If one broker goes down, writes **still succeed** (2 out of 3 are enough).
- If two go down, writes **stop** — this is correct: better to reject than to lose data.

### 3.4 How authentication works

```mermaid
sequenceDiagram
    participant DevOps as DevOps Team
    participant OCP as OpenShift
    participant OP as AMQ Streams Operator
    participant APP as debit-svc pod

    DevOps->>OCP: Apply KafkaUser CR<br/>(name: super-sof-debit-svc)
    OCP->>OP: New KafkaUser detected
    OP->>OCP: Create Secret in super-sof-test<br/>(contains password + JAAS config)
    OP->>OCP: Apply ACLs on brokers<br/>(produce super-sof.debit.*, etc.)
    Note over APP: Helm chart mounts<br/>the Secret via envFrom
    APP->>OCP: Read Secret → get password
    APP->>OCP: Connect to broker:9093<br/>with SCRAM-SHA-512 + TLS
```

**No manual passwords.** The operator generates them, stores them as Secrets, and applies the ACLs. The Helm chart just references the Secret name.

### 3.5 How tenant isolation works (ACL prefixes)

```mermaid
flowchart TB
    subgraph KAFKA["Shared Kafka Cluster"]
        T1["super-sof.ledger.double-entry"]
        T2["super-sof.debit.completed"]
        T3["super-sof.audit.action-log"]
        T4["fawrypay.checkout.initiated"]
        T5["fawrypay.payment.completed"]
    end

    subgraph SOF["super-sof-test"]
        U1["KafkaUser: debit-svc<br/>ACL: super-sof.*"]
    end

    subgraph FP["fawrypay-test"]
        U2["KafkaUser: checkout-svc<br/>ACL: fawrypay.*"]
    end

    U1 -->|"can access"| T1
    U1 -->|"can access"| T2
    U1 -->|"can access"| T3
    U1 -.->|"BLOCKED"| T4
    U1 -.->|"BLOCKED"| T5

    U2 -.->|"BLOCKED"| T1
    U2 -.->|"BLOCKED"| T2
    U2 -->|"can access"| T4
    U2 -->|"can access"| T5

    style T4 fill:#36f,color:#fff
    style T5 fill:#36f,color:#fff
```

Each tenant's topics start with their name. The `KafkaUser` ACL says "you can only touch `super-sof.*`" — the broker enforces this. No tenant can see another tenant's data.

### 3.6 Operator watch scope — Specific Namespaces

The operator needs to know which namespaces to watch for Kafka CRDs. Three options:

```mermaid
flowchart TB
    subgraph A["Option A: AllNamespaces"]
        direction LR
        OA["Operator"] --> NS1A["ns-1 ✓"]
        OA --> NS2A["ns-2 ✓"]
        OA --> NS3A["ns-3 ✓"]
        OA --> NS4A["ns-999 ✓"]
    end

    subgraph B["Option B: OwnNamespace"]
        direction LR
        OB["Operator"] --> NS1B["supersof-kafka-test ✓"]
        OB -.-> NS2B["super-sof-test ✗"]
        OB -.-> NS3B["fawrypay-test ✗"]
    end

    subgraph C["Option C: Specific Namespaces (selected)"]
        direction LR
        OC["Operator"] --> NS1C["supersof-kafka-test ✓"]
        OC --> NS2C["super-sof-test ✓"]
        OC -.-> NS3C["fawrypay-test ✗<br/>(add later)"]
    end

    style A fill:#d55,color:#fff
    style B fill:#d55,color:#fff
    style C fill:#2d5,color:#fff
```

| Option | Watches | Pros | Cons | Verdict |
|---|---|---|---|---|
| **AllNamespaces** | Every namespace in the cluster | Zero config for new tenants | Any namespace can create a Kafka cluster; no control | Rejected |
| **OwnNamespace** | Only the operator's own namespace | Maximum lockdown | All KafkaTopic/KafkaUser must live next to the brokers; can't self-serve from app namespace; need a second operator install for a second Kafka cluster | Rejected |
| **Specific Namespaces** | Only the namespaces we list | Controlled: we choose who can use Kafka; expandable: add a namespace later with no reinstall | One extra step when onboarding a new tenant | **Selected** |

**Initial watch list:**

| Namespace | Purpose |
|---|---|
| `supersof-kafka-test` | Kafka broker pods + `Kafka` CR |
| `super-sof-test` | App pods + `KafkaTopic` + `KafkaUser` CRs |

**How to add a future tenant:**

```
# Update the operator's STRIMZI_NAMESPACE env var:

# Before
STRIMZI_NAMESPACE=supersof-kafka-test,super-sof-test

# After (adding fawrypay)
STRIMZI_NAMESPACE=supersof-kafka-test,super-sof-test,fawrypay-test
```

No reinstall. No downtime. The operator picks up the new namespace immediately.

---

## 4. Topic Naming Convention

### 4.1 Format

```
<tenant>.<bounded-context>.<event-name>
```

### 4.2 Why prefix now

```mermaid
flowchart LR
    subgraph NOW["Rename now (pre-prod)"]
        N1["Change topic constants<br/>in shared-kernel"] --> N2["Update @KafkaListener<br/>annotations"]
        N2 --> N3["Done in ~1 day"]
    end

    subgraph LATER["Rename later (post-prod)"]
        L1["Dual-write old + new topics"] --> L2["Migrate all consumers"]
        L2 --> L3["Reset consumer-group offsets"]
        L3 --> L4["Delete old topics"]
        L4 --> L5["Takes days + coordination"]
    end

    style NOW fill:#2d5,color:#fff
    style LATER fill:#d55,color:#fff
```

Super-sof is pre-production — rename once now, avoid the pain later.

### 4.3 Full topic mapping

| Current (wiki) | Prefixed (new) |
|---|---|
| `ledger.double-entry` | `super-sof.ledger.double-entry` |
| `ledger.balance-sheet-accumulator` | `super-sof.ledger.balance-sheet-accumulator` |
| `audit.action-log` | `super-sof.audit.action-log` |
| `debit.completed` | `super-sof.debit.completed` |
| `debit.failed` | `super-sof.debit.failed` |
| `debit.execute` | `super-sof.debit.execute` |
| `debit.scheduled` | `super-sof.debit.scheduled` |
| `payment.notify` | `super-sof.payment.notify` |
| `payment.notify.completed` | `super-sof.payment.notify.completed` |
| `payment.validated` | `super-sof.payment.validated` |
| `notification.sms` | `super-sof.notification.sms` |
| `notification.email` | `super-sof.notification.email` |
| `notification.inbox` | `super-sof.notification.inbox` |
| `reversal.reverse.add` | `super-sof.reversal.reverse.add` |
| `reversal.notify.add` | `super-sof.reversal.notify.add` |
| `reversal.scheduled.cancel` | `super-sof.reversal.scheduled.cancel` |
| `reversal.completed` | `super-sof.reversal.completed` |
| `reversal.failed` | `super-sof.reversal.failed` |
| `refund.completed` | `super-sof.refund.completed` |
| `refund.bank-ach.batch` | `super-sof.refund.bank-ach.batch` |
| `settlement.batch.upload` | `super-sof.settlement.batch.upload` |
| `settlement.auto-reverse` | `super-sof.settlement.auto-reverse` |
| `settlement.completed` | `super-sof.settlement.completed` |
| `terminal.batch.status` | `super-sof.terminal.batch.status` |
| `terminal.batch.replacement` | `super-sof.terminal.batch.replacement` |
| `terminal.lifecycle` | `super-sof.terminal.lifecycle` |
| `merchant.config.events` | `super-sof.merchant.config-events` |
| `merchant.cache.invalidation` | `super-sof.merchant.cache.invalidation` |
| `account.batch.*` | `super-sof.account.batch.upload` |
| `velocity.criteria.batch.upload` | `super-sof.velocity.criteria.batch.upload` |
| `velocity.criteria.invalidated` | `super-sof.velocity.criteria.invalidated` |
| `velocity.violations` | `super-sof.velocity.violations` |
| `config.invalidation` | `super-sof.config.invalidation` |
| `statement.created` | `super-sof.statement.created` |
| `statement.paid` | `super-sof.statement.paid` |
| `statement.payment.due` | `super-sof.statement.payment.due` |
| `report.generated` | `super-sof.report.generated` |
| `maker-checker.action-submitted` | `super-sof.maker-checker.action-submitted` |
| `maker-checker.action-approved` | `super-sof.maker-checker.action-approved` |
| `maker-checker.action-rejected` | `super-sof.maker-checker.action-rejected` |
| `gateway.request.log` | `super-sof.gateway.request.log` |
| `service.logs` | `super-sof.service.logs` |

---

## 5. How Super-SOF Services Connect

### 5.1 Connection flow

```mermaid
flowchart LR
    subgraph APP["super-sof-test namespace"]
        SK["shared-kernel<br/>core-message library"]
        SVC["Service Pod<br/>(e.g. debit-svc)"]
        CM["ConfigMap<br/>KAFKA_BOOTSTRAP_SERVERS<br/>KAFKA_SECURITY_PROTOCOL"]
        SEC["Secret<br/>(from KafkaUser)<br/>password + JAAS"]
    end

    subgraph KNS["supersof-kafka-test namespace"]
        BOOT["supersof-kafka-test-kafka-bootstrap<br/>:9093 (TLS + SCRAM)"]
    end

    CM -->|"env vars"| SVC
    SEC -->|"envFrom"| SVC
    SVC --> SK
    SK -->|"SASL_SSL"| BOOT
```

### 5.2 What changes in the app ConfigMap

Currently disabled:
```properties
KAFKA_AUTO_STARTUP=false
```

After Kafka is live:
```properties
KAFKA_BOOTSTRAP_SERVERS=supersof-kafka-test-kafka-bootstrap.supersof-kafka-test.svc.cluster.local:9093
KAFKA_SECURITY_PROTOCOL=SASL_SSL
KAFKA_SASL_MECHANISM=SCRAM-SHA-512
fawry.shared-kernel.message.outbox.enabled=true
```

The `shared-kernel` library already reads `KAFKA_BOOTSTRAP_SERVERS` from env — no code change in services. Only a small additive change in `shared-kernel` to template the SASL_SSL properties.

---

## 6. Topic Defaults

All topics are created as `KafkaTopic` CRs with these defaults:

| Setting | Value | Rationale |
|---|---|---|
| `replicas` | 3 | One copy per broker |
| `min.insync.replicas` | 2 | Tolerate 1 broker failure |
| `retention.ms` | 604800000 (7 days) | Enough for replay/debugging |
| `cleanup.policy` | `delete` | Standard; use `compact` only for cache-invalidation topics |

Partition counts per topic type:

| Topic type | Partitions | Why |
|---|---|---|
| High fan-in (ledger.double-entry, balance-sheet-accumulator) | 12 | 6+ producers writing concurrently |
| Standard business events (debit.*, reversal.*, payment.*) | 6 | Moderate throughput |
| Low-volume (terminal.*, merchant.config-events, maker-checker.*) | 3 | Few producers, low volume |
| Cache invalidation (*.invalidation) | 3 + **compact** | Small messages, latest-value-wins |

---

## 7. Monitoring

```mermaid
flowchart LR
    subgraph KNS["supersof-kafka-test"]
        B["Brokers<br/>JMX Exporter :9404"]
        KE["Kafka Exporter<br/>(consumer lag)"]
    end

    subgraph MON["Monitoring Stack"]
        SM["ServiceMonitor"]
        PROM["Prometheus<br/>(User Workload Monitoring)"]
        GRAF["Grafana Dashboards"]
    end

    B -->|"metrics"| SM
    KE -->|"metrics"| SM
    SM --> PROM
    PROM --> GRAF
```

Key alerts:
- **Under-replicated partitions > 0** — a broker is falling behind.
- **Offline partitions > 0** — a partition has no leader, reads/writes blocked.
- **Consumer group lag > 10,000 for > 5 min** — a consumer is stuck or slow.

---

## 8. What Happens After Installation

```mermaid
flowchart TB
    INSTALL["Platform team installs<br/>AMQ Streams operator<br/>+ creates supersof-kafka-test ns"]
    -->
    KAFKA_CR["DevOps applies Kafka CR<br/>3 brokers go Ready"]
    -->
    TOPICS["DevOps applies KafkaTopic CRs<br/>(~40 topics created)"]
    -->
    USERS["DevOps applies KafkaUser CRs<br/>(one per service, Secrets generated)"]
    -->
    SK_UPDATE["Update shared-kernel<br/>add SASL_SSL property templates"]
    -->
    HELM_CM["Update Helm ConfigMaps<br/>KAFKA_BOOTSTRAP_SERVERS + security"]
    -->
    OUTBOX["Enable outbox per service<br/>relay on one replica"]
    -->
    SMOKE["Smoke test: debit → ledger.double-entry → ledger consumes"]
    -->
    MONITOR["Add ServiceMonitor + Grafana dashboards"]

    style INSTALL fill:#36f,color:#fff
    style KAFKA_CR fill:#2d5,color:#fff
    style SMOKE fill:#f90,color:#fff
```

---

## 9. Summary of Selected Design

| Decision | Choice | One-line reason |
|---|---|---|
| Operator | Red Hat AMQ Streams | Supported, CRD-driven, automates everything |
| Control plane | KRaft | No ZooKeeper — fewer pods, faster failover |
| Multi-tenancy | One shared cluster per env | One cluster serves all teams, ACLs isolate tenants |
| Brokers | 3 (combined mode) | Minimum for RF=3 + min.insync=2 |
| Storage | Ceph RBD (cluster default) | RWO, expandable, already available |
| Auth | SCRAM-SHA-512 over TLS | Operator generates Secrets, Helm mounts them |
| Listeners | Internal only (test) | Everything runs inside OCP |
| Topic naming | `<tenant>.<context>.<event>` | Prefix now while pre-prod; enables ACL isolation |
| Schema registry | Deferred | Install later when a second tenant onboards |
| Operator scope | Specific Namespaces | Controlled access; add namespaces as tenants onboard |
