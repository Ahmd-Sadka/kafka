# Kafka Initial Design — Overview & Best Practices

**Audience:** anyone who needs to understand what Kafka is, why we are deploying it, and how the initial design fits Super-SOF and future applications.
**Companion documents:**

- `[kafka-on-openshift.md](./kafka-on-openshift.md)` — the installation ticket (what we ask the platform team to do)
- `[kafka-design.md](./kafka-design.md)` — the detailed architecture (diagrams, topic catalogue, ACL model)

---

## 1. What is Kafka, in plain language

Apache Kafka is a **distributed event streaming platform** — a message broker that lets applications publish events ("payment authorised", "ledger entry posted") to named channels (topics) and have other applications subscribe to those channels and react.

It is different from a traditional message queue because:


| Traditional Queue (e.g. RabbitMQ, ActiveMQ)            | Kafka                                                                                                           |
| ------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------- |
| A message is delivered to **one** consumer and removed | Messages are **kept** in the log for a retention period; many consumers can read the same message independently |
| Hard to replay historical messages                     | Replay is built-in — any consumer can rewind to any offset                                                      |
| Throughput limited by single broker                    | Horizontal scale via partitions — millions of messages/sec                                                      |
| Coupling-friendly                                      | Decoupling-first — producers and consumers don't know about each other                                          |


> **Why this matters for us:** Super-SOF needs the Ledger service to receive every double-entry from Debit, Reversal, Refund, PaymentNotify, etc. — even if Ledger restarts, even if traffic spikes. Kafka gives us durable, replayable, fan-out delivery without coupling these services to each other.

---

## 2. Why we need it now


| Driver                               | Detail                                                                                                                                                                                                                     |
| ------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Super-SOF async layer is blocked** | Around 40 Kafka topics are required by the 20 super-sof services for the outbox pattern, debit→ledger flow, audit logging, notifications, cache invalidation. Today `KAFKA_AUTO_STARTUP=false` because there is no broker. |
| **Shared library already wired**     | The `shared-kernel` library wraps Kafka with a transactional outbox, idempotent producers (`acks=all`), and SCRAM-SHA-512 support. Services only need a broker to point at — no code changes needed once Kafka exists.     |
| **Future applications**              | fawrypay, supplychain and other projects on the same OCP cluster will also need event streaming. A single shared cluster is far cheaper to operate than one per team.                                                      |
| **Standard Red Hat product**         | Red Hat ships AMQ Streams (productised Strimzi) — supported, CRD-driven, OperatorHub-installable. No bespoke setup.                                                                                                        |


---

## 3. Core Kafka concepts (the vocabulary)

Source: [Red Hat — Streams for Apache Kafka 2.7, "About Kafka"](https://docs.redhat.com/en/documentation/red_hat_streams_for_apache_kafka/2.7/html-single/streams_for_apache_kafka_on_openshift_overview/index)


| Term                       | Meaning                                                                                                                 |
| -------------------------- | ----------------------------------------------------------------------------------------------------------------------- |
| **Broker**                 | A Kafka server process. Brokers store messages and serve clients. A cluster has multiple brokers for fault tolerance.   |
| **Cluster**                | A group of brokers working together.                                                                                    |
| **Topic**                  | A named channel where messages live. e.g. `super-sof.ledger.double-entry`.                                              |
| **Partition**              | A topic is split into one or more partitions — this is how Kafka scales. Each partition is an ordered, append-only log. |
| **Partition leader**       | One broker is leader for each partition; it handles all reads and writes for that partition.                            |
| **Partition follower**     | Other brokers hold replicas of the partition. If the leader dies, a follower is promoted.                               |
| **Replication factor**     | How many copies of each partition exist across the cluster. We use **3**.                                               |
| **In-sync replicas (ISR)** | Replicas that are up-to-date with the leader. We require **min.insync.replicas = 2**.                                   |
| **Producer**               | An application that writes messages to topics. (e.g. debit-service publishes `debit.completed`)                         |
| **Consumer**               | An application that reads messages from topics. (e.g. ledger-service reads `ledger.double-entry`)                       |
| **Consumer group**         | A set of consumers sharing the work for a topic. Each partition goes to exactly one consumer in the group.              |
| **Offset**                 | The position of a message inside a partition. Consumers track which offsets they have processed.                        |
| **Retention**              | How long Kafka keeps messages before deleting them (we default to **7 days**).                                          |
| **Compaction**             | An alternative to deletion: keep only the latest value for each key (used for cache-invalidation topics).               |


### How it visually fits together

```
   Producer                                                Consumer Group A
   ────────                                                ────────────────
   debit-service ───┐                                   ┌─ ledger-consumer-1
                    │                                   │
                    ▼                                   │
   ┌─────────────────────────────────────────┐          │
   │ Topic: super-sof.ledger.double-entry    │          │
   │  ┌─────────────┐ ┌─────────────┐        │ ─────────┘
   │  │ Partition 0 │ │ Partition 1 │  ...   │
   │  │  msg 0..N   │ │  msg 0..N   │        │ ─────────┐
   │  └─────────────┘ └─────────────┘        │          │
   └─────────────────────────────────────────┘          ▼
                ▲                                       Consumer Group B
                │                                       ────────────────
   reversal-service ──── (another producer)             audit-trail-consumer
```

- Multiple producers can write to the same topic.
- Each consumer group reads independently — **same message, both groups receive it**.
- Inside a group, partitions are shared between consumers — that is how Kafka parallelises consumption.

---

## 4. How Kafka is deployed on OpenShift (AMQ Streams)

We do **not** install raw Kafka. We install the **Red Hat AMQ Streams operator** (Red Hat's supported build of upstream Strimzi). The operator turns Kafka into Kubernetes-native YAML — you declare what you want in a `Kafka` CR, the operator creates and maintains everything.

### 4.1 The components (official Red Hat diagram)

Kafka component interaction

*Source: Red Hat — Streams for Apache Kafka on OpenShift Overview, "Kafka component architecture".*


| Component                         | Mandatory?             | What it does                                                                | Used by us at install?                            |
| --------------------------------- | ---------------------- | --------------------------------------------------------------------------- | ------------------------------------------------- |
| **Kafka Cluster**                 | Yes                    | The brokers — actual message storage and delivery                           | **Yes**                                           |
| **ZooKeeper**                     | No (replaced by KRaft) | Old coordination layer; deprecated. We use KRaft mode.                      | **No**                                            |
| **Kafka Exporter**                | Optional               | Exports consumer-lag metrics for Prometheus                                 | **Yes**                                           |
| **Kafka Connect**                 | Optional               | Streams data between Kafka and external systems (DBs, S3, etc.) via plugins | Deferred — add when we need Oracle/S3 integration |
| **Kafka MirrorMaker**             | Optional               | Replicates topics between two Kafka clusters (DR or cross-region)           | Deferred — production concern                     |
| **Kafka Bridge**                  | Optional               | REST/HTTP gateway for clients that cannot speak the Kafka protocol          | Deferred — all our clients use the Java client    |
| **Clients (producers/consumers)** | —                      | Our microservices using the Java client via `shared-kernel`                 | **Yes**                                           |


> **Our install scope:** Kafka Cluster (3 brokers, KRaft) + Kafka Exporter + the three management operators (next section). Everything else is added later if a use case appears.

### 4.2 The three operators that manage Kafka

Source: [Red Hat — Streams for Apache Kafka Operators](https://docs.redhat.com/en/documentation/red_hat_streams_for_apache_kafka/2.7/html-single/streams_for_apache_kafka_on_openshift_overview/index#con-overview-components-operators-str)

```mermaid
flowchart TB
    subgraph CO["Cluster Operator"]
        direction TB
        C1["Reads Kafka CR"] --> C2["Creates broker StatefulSet,<br/>PVCs, Services, certs"]
        C2 --> C3["Deploys Entity Operator<br/>(Topic + User operators)"]
    end

    subgraph EO["Entity Operator (one per Kafka cluster)"]
        direction LR
        subgraph TO["Topic Operator"]
            T1["Watches KafkaTopic CRs<br/>Creates/updates Kafka topics"]
        end
        subgraph UO["User Operator"]
            U1["Watches KafkaUser CRs<br/>Creates users + Secrets + ACLs"]
        end
    end

    CO ==deploys==> EO
```




| Operator                                    | Manages                   | CR it watches                                               | What you write                                               | What it creates                                                                         |
| ------------------------------------------- | ------------------------- | ----------------------------------------------------------- | ------------------------------------------------------------ | --------------------------------------------------------------------------------------- |
| **Cluster Operator**                        | Kafka clusters themselves | `Kafka`, `KafkaConnect`, `KafkaBridge`, `KafkaMirrorMaker2` | The Kafka cluster spec (3 brokers, storage, listeners, auth) | Broker pods, PVCs, Services, certs, the Entity Operator                                 |
| **Topic Operator** (inside Entity Operator) | Topics                    | `KafkaTopic`                                                | Topic name, partitions, replication, retention               | The actual topic on the brokers                                                         |
| **User Operator** (inside Entity Operator)  | Users & ACLs              | `KafkaUser`                                                 | Username, auth type, ACL list                                | The Kafka user + a Kubernetes `Secret` with the password + the ACL rules on the brokers |


> **Practical implication:** to onboard a new service, our team writes 1 `KafkaUser` CR and N `KafkaTopic` CRs. The operators do the rest — no broker shell access, no manual `kafka-acls` scripts.

### 4.3 How we install Streams for Apache Kafka (two official methods)

Source: [Red Hat — Installation methods](https://docs.redhat.com/en/documentation/red_hat_streams_for_apache_kafka/2.7/html-single/deploying_and_managing_streams_for_apache_kafka_on_openshift/index#deploying-str)

Red Hat offers **two ways** to get the operator onto OpenShift. Helm is **not** supported.


| Method                               | How it works                                                                                                                       | Pros                                                                                                          | Cons                                                                                                                                    | Our choice                                       |
| ------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------ |
| **OperatorHub** (web console or CLI) | Subscribe to "Streams for Apache Kafka" in OperatorHub; OCP installs the Cluster Operator into `openshift-operators`               | Standard path; Red Hat can push operator updates through OLM; less YAML to maintain                           | Watch scope is usually **single namespace** or **all namespaces** only (not a custom list without editing the Deployment after install) | **Yes — for the platform ticket**                |
| **Installation artifacts (YAML)**    | Download Red Hat install bundle; `oc apply` the Cluster Operator manifests; set `STRIMZI_NAMESPACE` to an exact list of namespaces | Full control over watch list, RBAC, and versions; can deploy standalone Topic/User operators or Drain Cleaner | More steps; you own upgrades                                                                                                            | Optional later if we need tighter GitOps control |


**Effect on us:** the platform team installs via **OperatorHub** (simplest for them). We then either:

- ask them to set install mode to watch **multiple namespaces** and set `STRIMZI_NAMESPACE=supersof-kafka-test,super-sof-test`, or
- edit the Cluster Operator Deployment once after install (same result).

**Important rule from Red Hat:** install **only one** Streams for Apache Kafka operator per OpenShift cluster. A second operator (even in another namespace) can fight over cluster-wide CRDs and cause unpredictable behaviour.

**Deployment order** (after the operator exists):

```mermaid
flowchart LR
    A["1. Cluster Operator<br/>running"] --> B["2. Kafka CR + KafkaNodePool<br/>in supersof-kafka-test"]
    B --> C["3. Brokers Ready"]
    C --> D["4. KafkaTopic + KafkaUser CRs<br/>in super-sof-test"]
    D --> E["5. Apps connect<br/>bootstrap :9093"]
```



### 4.4 Operator watch scope — options and what we chose

Source: [Red Hat — Watching resources in namespaces](https://docs.redhat.com/en/documentation/red_hat_streams_for_apache_kafka/2.7/html-single/deploying_and_managing_streams_for_apache_kafka_on_openshift/index#con-deploy-watching-resources-str)

The **Cluster Operator** is the only one whose watch scope you configure at install time. It reacts to `Kafka`, `KafkaConnect`, `KafkaMirrorMaker2`, `KafkaBridge`, etc. in the namespaces it watches.

The **Topic Operator** and **User Operator** (inside the Entity Operator) always work in **one namespace** per Kafka cluster — they reconcile `KafkaTopic` and `KafkaUser` CRs there. In our design that namespace is `super-sof-test`, while the brokers live in `supersof-kafka-test`.


| Watch mode              | What the Cluster Operator sees                | Effect                                                                                                                                                                                     | Verdict                                    |
| ----------------------- | --------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------ |
| **Single namespace**    | Only `supersof-kafka-test` (same as operator) | Simplest; lowest overhead. `KafkaTopic`/`KafkaUser` in `super-sof-test` are **ignored** unless you deploy standalone Topic/User operators or use `watchedNamespace` on the Entity Operator | Rejected — we need CRs in `super-sof-test` |
| **Multiple namespaces** | Only namespaces listed in `STRIMZI_NAMESPACE` | Controlled: we list `supersof-kafka-test` + `super-sof-test` today; add `fawrypay-test` later with one env var change                                                                      | **Selected**                               |
| **All namespaces**      | Every namespace in the cluster                | Any team can create a `Kafka` CR anywhere; less control; slightly more operator work than a short list                                                                                     | Rejected for test — too open               |


```mermaid
flowchart TB
    subgraph CO["Cluster Operator in openshift-operators"]
        W["STRIMZI_NAMESPACE=<br/>supersof-kafka-test,super-sof-test"]
    end

    subgraph NS1["supersof-kafka-test ✓ watched"]
        K["Kafka CR → brokers"]
    end

    subgraph NS2["super-sof-test ✓ watched"]
        KT["KafkaTopic CRs"]
        KU["KafkaUser CRs"]
    end

    subgraph NS3["other-namespace ✗ not watched"]
        X["Kafka CR ignored<br/>until namespace added to list"]
    end

    W --> NS1
    W --> NS2
    W -.-> NS3
```



**Performance note (from Red Hat):** watching several named namespaces has more overhead than watching one namespace or all namespaces. For our two namespaces on a test cluster this is negligible.

**RBAC note:** the Cluster Operator creates Roles/RoleBindings in each watched namespace. The platform team (or we) need permission to manage Strimzi CRDs plus `strimzi-admin` (or equivalent) in `supersof-kafka-test` and `super-sof-test`.

### 4.5 Kafka cluster shape — KRaft, node pools, and what we skip

Source: [Red Hat — Deploying with node pools](https://docs.redhat.com/en/documentation/red_hat_streams_for_apache_kafka/2.7/html-single/deploying_and_managing_streams_for_apache_kafka_on_openshift/index#deploying-kafka-node-pools-str)


| Cluster style                   | Description                                  | ZooKeeper?    | Used by us?                                     |
| ------------------------------- | -------------------------------------------- | ------------- | ----------------------------------------------- |
| **ZooKeeper-based** (legacy)    | 3 ZK pods + 3 broker pods                    | Yes (6+ pods) | **No** — deprecated                             |
| **KRaft — dual-role node pool** | Each node is broker + controller in one pool | No            | **Yes (test)** — 3 pods total                   |
| **KRaft — split pools**         | Separate controller pool and broker pool     | No            | Optional for production (dedicated controllers) |
| **Ephemeral KRaft**             | `emptyDir` storage; data lost when pod dies  | No            | **No** — not safe for our replication settings  |


We deploy **KRaft with one node pool** (`KafkaNodePool`) of **3 replicas**, each node having both `broker` and `controller` roles. That matches Red Hat's `kafka-with-dual-role-kraft-nodes` example pattern.

**Why KRaft fits Super-SOF:** the wiki and `shared-kernel` assume a durable log with replication (`acks=all`, outbox relay). That requires brokers that survive restarts with data on disk — not ephemeral pods.

### 4.6 Storage — general requirements (what to ask infrastructure for)

Source: [Red Hat — Persistent storage](https://docs.redhat.com/en/documentation/red_hat_streams_for_apache_kafka/2.7/html-single/deploying_and_managing_streams_for_apache_kafka_on_openshift/index#con-storage-persistent-str) · [Ephemeral storage](https://docs.redhat.com/en/documentation/red_hat_streams_for_apache_kafka/2.7/html-single/deploying_and_managing_streams_for_apache_kafka_on_openshift/index#con-storage-ephemeral-str)

#### Why Kafka cares about storage

Kafka brokers do not store messages in memory long-term. Each broker writes topic/partition data as **append-only log files on local disk**. On Kubernetes/OpenShift:

- **One broker pod = one (or more) dedicated volumes** — never share one log directory between brokers.
- **Replication factor 3** means every message is written to **3 brokers** — you need disk on all three, not just one.
- If a pod restarts without persistent disk, **that broker's data is gone** (unless replicas on other brokers still have it).

```mermaid
flowchart TB
    subgraph BROKER["Each Kafka broker pod"]
        LOG["Partition logs<br/>append-only files"]
        DISK["Dedicated volume<br/>NOT shared with other pods"]
    end
    LOG --> DISK
```



#### Storage types in Streams for Apache Kafka (Strimzi)


| Type in `Kafka` / `KafkaNodePool` CR | What it is                                       | Data survives pod restart? | Recommended for                                                                                                                                                 |
| ------------------------------------ | ------------------------------------------------ | -------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `**ephemeral**`                      | `emptyDir` on the worker node                    | **No**                     | Short-lived dev experiments only. Red Hat: **not** suitable for production or for topics with replication factor 1.                                             |
| `**persistent-claim`**               | One PVC per broker, bound to a PV                | **Yes**                    | **Test, UAT, production** — default choice for Super-SOF and shared platform Kafka.                                                                             |
| `**jbod`**                           | Multiple PVCs per broker (Just a Bunch Of Disks) | **Yes**                    | High-throughput production when one disk per broker is not enough; each volume has an `id`. Red Hat production guidance often uses JBOD with one or more disks. |


**Recommendation for any environment we operate (test or prod):** always `**persistent-claim`** (or `**jbod**` if disk IOPS becomes a bottleneck). **Never `ephemeral`** for Super-SOF or any shared tenant bus.

#### What the underlying StorageClass must provide (general)

When you ask infrastructure for storage, request a StorageClass (or confirm the default) that meets **all** of these:


| Requirement                            | Why Kafka needs it                                                                                                                                                                 |
| -------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Block volume (RWO — ReadWriteOnce)** | Each broker needs its **own** exclusive mount. Kafka is not designed for shared filesystems (NFS/CephFS RWX) for log directories.                                                  |
| **Dynamic provisioning**               | Operator creates PVCs automatically (`storage.class` in CR). Platform provides a StorageClass name; we do not pre-create PVs by hand.                                              |
| **Durable / survives node reschedule** | Pod can move to another node and reattach the same PVC (within the same zone/region constraints your cloud allows).                                                                |
| **Volume expansion supported**         | Disk usage grows with retention and traffic. Red Hat supports **increasing** PVC size online if the StorageClass has `allowVolumeExpansion: true`. **Shrinking is not supported.** |
| **Predictable fsync latency**          | Kafka relies on flushing to disk for durability (`acks=all`). Storage with poor or inconsistent fsync (some NFS setups) hurts throughput and safety.                               |
| **Enough IOPS for expected load**      | Payment/event platforms are write-heavy. SAN/SSD/block is typical; avoid slow spinning disks for hot paths without testing.                                                        |


#### Storage backends — general guidance


| Backend type                                                | Typical K8s access mode | Kafka broker logs?  | Notes                                                                                                       |
| ----------------------------------------------------------- | ----------------------- | ------------------- | ----------------------------------------------------------------------------------------------------------- |
| **Block storage** (EBS, Azure Disk, vSphere disk, Ceph RBD) | RWO                     | **Recommended**     | Industry standard for Kafka on Kubernetes.                                                                  |
| **Local persistent volumes**                                | RWO, node-bound         | **Possible**        | Very fast; data lost if that specific node dies unless RF=3 saves you. Use with anti-affinity across nodes. |
| **Shared filesystem** (NFS, CephFS, EFS)                    | RWX                     | **Not recommended** | Multiple pods could mount same path; wrong semantics for Kafka log dirs.                                    |
| **Ephemeral node disk** (`emptyDir`)                        | Pod-local               | **Dev only**        | Data deleted with pod.                                                                                      |


#### How much storage to request (sizing formula)

Disk is consumed per broker (not once for the whole cluster). For a ticket, give **per broker** and **total**:

```
Total PVC storage  ≈  (number of broker pods) × (Gi per broker)

Gi per broker  ≈  (daily ingest GB) × (retention days) × (safety factor 1.3–2.0)
                 ÷  (effective usable factor after replication overhead awareness)
```

Practical starting points (adjust after monitoring):


| Environment    | Brokers | Gi per broker (starting point) | Total PVC      | Retention assumption       |
| -------------- | ------- | ------------------------------ | -------------- | -------------------------- |
| **Test / dev** | 3       | 50–100 Gi                      | 150–300 Gi     | 7 days, moderate traffic   |
| **UAT**        | 3       | 100–200 Gi                     | 300–600 Gi     | 7–14 days                  |
| **Production** | 3–5+    | 200–500+ Gi                    | 600 Gi–2.5 Ti+ | Per compliance + load test |


Also request **namespace quota headroom** above raw PVC sum (metrics, operator, temp files): e.g. **+20–30%**.

**Factors that increase size:**

- More topics and partitions (each partition is a log directory on one broker).
- Longer `retention.ms` (we default **7 days**).
- Larger messages (JSON events from Super-SOF services).
- Higher replication factor (same data on more brokers — **3×** disk across the cluster for full copies).

#### What to put in an infrastructure / storage request (template)

Copy and adapt:

> **Request: Persistent storage for Kafka (Streams for Apache Kafka / Strimzi)**
>
> - **Purpose:** Shared event streaming cluster for Super-SOF and future applications on OpenShift.
> - **Storage type:** Persistent block volumes only — **not** ephemeral, **not** shared filesystem (NFS/CephFS) for broker data.
> - **Access mode:** ReadWriteOnce (RWO) — **one PVC per Kafka broker pod**.
> - **StorageClass:** Provide a dedicated StorageClass name (or confirm default) that supports dynamic provisioning and **online volume expansion**.
> - **Capacity:** `<N>` broker pods × `<X>` Gi each = `**<total>` Gi** minimum in namespace `<supersof-kafka-test>` (plus ~20% quota headroom).
> - **Performance:** SSD-backed or equivalent; suitable for sustained append-heavy writes and fsync.
> - **Lifecycle:** PVCs should **not** be auto-deleted on cluster uninstall without explicit approval (`deleteClaim: false` in our config).
> - **Availability:** Brokers will use pod anti-affinity across worker nodes; storage must support reschedule/reattach where applicable.

#### Strimzi CR fields the platform team does not set (we set these)


| Field                                                    | Who sets it                                              | Meaning                                           |
| -------------------------------------------------------- | -------------------------------------------------------- | ------------------------------------------------- |
| `storage.type`                                           | DevOps (in `Kafka` / `KafkaNodePool`)                    | `persistent-claim` or `jbod`                      |
| `storage.size`                                           | DevOps                                                   | e.g. `50Gi` per broker                            |
| `storage.class`                                          | DevOps — **must match StorageClass name infra provides** | e.g. `fast-ssd`, `ceph-rbd`, etc.                 |
| `storage.deleteClaim`                                    | DevOps                                                   | `false` = keep PVCs if cluster CR deleted (safer) |
| Namespace **ResourceQuota** for `persistentvolumeclaims` | Platform team                                            | Must allow total Gi requested                     |


---

### 4.7 Storage — what we use on `ocpdev` (this cluster only)


| General requirement             | On `ocpdev` today                                                                                          |
| ------------------------------- | ---------------------------------------------------------------------------------------------------------- |
| Block RWO, dynamic provisioning | `**ocs-storagecluster-ceph-rbd`** (OpenShift Data Foundation, default)                                     |
| Volume expansion                | Supported (`allowVolumeExpansion: true`)                                                                   |
| Avoid NFS / CephFS for brokers  | `nfs-client` and `ocs-storagecluster-cephfs` exist but are **not** used for Kafka                          |
| Our CR settings                 | `storage.type: persistent-claim`, `size: 50Gi`, `class: ocs-storagecluster-ceph-rbd`, `deleteClaim: false` |
| Namespace quota in ticket       | **200Gi** in `supersof-kafka-test` (3 × 50Gi + headroom)                                                   |


#### How Super-SOF workloads drive disk needs

From the [wiki event catalogue](https://gitlab.fawry.io/super-sof/super-sof/-/wikis/6.-All-Kafka-Events) and `shared-kernel`:


| Workload pattern                                              | Storage implication                                                                         |
| ------------------------------------------------------------- | ------------------------------------------------------------------------------------------- |
| **Transactional outbox** (Oracle + relay to Kafka)            | Events can queue in DB while Kafka is down; when brokers return, logs must still be on disk |
| **High fan-in topics** (`ledger.double-entry`, 12 partitions) | Higher write rate → grow PVC size or add brokers                                            |
| **Compact topics** (`*.invalidation`)                         | Smaller footprint; still require persistent disk                                            |
| **7-day retention** on business topics                        | Disk grows with message size × rate × retention                                             |


---

## 5. Our initial design — visual summary

```mermaid
flowchart TB
    subgraph OCP["OpenShift Cluster (ocpdev)"]

        subgraph OPS["openshift-operators"]
            CO["AMQ Streams Cluster Operator<br/>(watches: supersof-kafka-test, super-sof-test)"]
        end

        subgraph KNS["supersof-kafka-test<br/>(infrastructure namespace)"]
            B1["Broker 0<br/>KRaft+Broker"]
            B2["Broker 1<br/>KRaft+Broker"]
            B3["Broker 2<br/>KRaft+Broker"]
            EO["Entity Operator<br/>(Topic + User)"]
            KE["Kafka Exporter"]
            PV1[("PVC<br/>50Gi<br/>Ceph RBD")]
            PV2[("PVC<br/>50Gi<br/>Ceph RBD")]
            PV3[("PVC<br/>50Gi<br/>Ceph RBD")]
            B1 --- PV1
            B2 --- PV2
            B3 --- PV3
        end

        subgraph SOF["super-sof-test<br/>(application namespace)"]
            APPS["20 super-sof services<br/>(debit, ledger, pmt-notify, ...)"]
            KU["KafkaUser CRs<br/>(one per service)"]
            KT["KafkaTopic CRs<br/>(~40 topics, super-sof.* prefix)"]
            SEC["Per-service Secrets<br/>(auto-generated by User Operator)"]
        end

        subgraph FUTURE["fawrypay-test (future tenant)"]
            FAPPS["fawrypay services"]
            FKU["KafkaUser CRs<br/>(fawrypay.* prefix)"]
            FKT["KafkaTopic CRs"]
        end
    end

    CO -->|"creates/manages"| B1
    CO -->|"creates/manages"| B2
    CO -->|"creates/manages"| B3
    CO -->|"deploys"| EO
    EO -->|"reconciles"| KU
    EO -->|"reconciles"| KT
    EO -->|"creates"| SEC
    APPS -->|"TLS:9093<br/>SCRAM-SHA-512"| B1
    SEC -.->|"envFrom"| APPS
    FAPPS -.->|"TLS:9093<br/>(when added)"| B2
    EO -.->|"reconciles (after watch list update)"| FKU
    EO -.->|"reconciles (after watch list update)"| FKT
```



### What's in our initial install


| Item               | Value                                                              | Why                                                     |
| ------------------ | ------------------------------------------------------------------ | ------------------------------------------------------- |
| OCP cluster        | `api.ocpdev.fawrytesting.corp` (test)                              | Production gets a separate dedicated cluster            |
| Operator           | Red Hat AMQ Streams (OperatorHub, channel `stable`)                | Supported, CRD-driven                                   |
| Operator scope     | **Specific Namespaces**: `supersof-kafka-test`, `super-sof-test`   | Controlled access; add more namespaces later by env var |
| Kafka cluster name | `supersof-kafka-test`                                              | Lives in its own namespace, isolated from app pods      |
| Brokers            | 3 (combined broker + KRaft controller)                             | Minimum for RF=3, min.insync=2                          |
| Control plane      | **KRaft** (no ZooKeeper)                                           | ZooKeeper is deprecated                                 |
| Storage            | `ocs-storagecluster-ceph-rbd`, 50 Gi per broker                    | Cluster default; RWO, expandable                        |
| Auth               | SCRAM-SHA-512 over TLS                                             | Operator generates Secrets per `KafkaUser`              |
| Listener           | Internal only (`:9093`)                                            | All clients are in-cluster                              |
| Topic prefix       | `<tenant>.<context>.<event>`, e.g. `super-sof.ledger.double-entry` | ACL-based tenant isolation                              |
| Monitoring         | JMX exporter + Kafka Exporter, scraped by User Workload Monitoring | Built-in dashboards available                           |


---

## 6. Multi-tenant model — one cluster, many projects

This is the most important design idea: **we install Kafka once and every project on the OCP cluster can use it.**

```mermaid
flowchart LR
    subgraph CLUSTER["supersof-kafka-test (one shared Kafka cluster)"]
        T1["super-sof.ledger.double-entry"]
        T2["super-sof.debit.completed"]
        T3["super-sof.audit.action-log"]
        T4["fawrypay.checkout.initiated"]
        T5["fawrypay.payment.completed"]
        T6["supplychain.po.created"]
    end

    subgraph SOF["super-sof-test"]
        U1["KafkaUser<br/>ACL: super-sof.*"]
    end

    subgraph FP["fawrypay-test"]
        U2["KafkaUser<br/>ACL: fawrypay.*"]
    end

    subgraph SC["supplychain-test"]
        U3["KafkaUser<br/>ACL: supplychain.*"]
    end

    U1 -->|"can read/write"| T1
    U1 -->|"can read/write"| T2
    U1 -->|"can read/write"| T3
    U1 -.->|"BLOCKED by ACL"| T4
    U1 -.->|"BLOCKED by ACL"| T6

    U2 -->|"can read/write"| T4
    U2 -->|"can read/write"| T5
    U2 -.->|"BLOCKED by ACL"| T1

    U3 -->|"can read/write"| T6
    U3 -.->|"BLOCKED by ACL"| T1
    U3 -.->|"BLOCKED by ACL"| T4

    style T4 fill:#36f,color:#fff
    style T5 fill:#36f,color:#fff
    style T6 fill:#f90,color:#fff
```



**How onboarding a new project works:**

1. Platform team adds the new namespace to the operator's `STRIMZI_NAMESPACE` env var (one line, no reinstall).
2. The project team creates `KafkaUser` + `KafkaTopic` CRs in their own namespace using the prefix they own.
3. The User Operator generates the password Secret in their namespace.
4. Their Helm charts mount that Secret via `envFrom` and start producing/consuming.

**No new brokers. No new operator install. No new storage. Just a few CRs.**

---

## 7. Best practices we are following

Each practice with the reason in one line.


| #   | Practice                                                                      | Why                                                                                                                                |
| --- | ----------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------- |
| 1   | Use the **AMQ Streams operator** instead of manual StatefulSets               | Red Hat-supported; cert rotation, ACL management, rolling upgrades are automatic                                                   |
| 2   | **KRaft mode** (no ZooKeeper)                                                 | ZooKeeper is deprecated; fewer pods, faster failover                                                                               |
| 3   | **3 brokers minimum** with `replication.factor=3` and `min.insync.replicas=2` | Tolerate 1 broker loss without write failure; reject writes if 2 brokers are lost (correct — don't accept data we can't replicate) |
| 4   | **Idempotent producer** (`enable.idempotence=true`, `acks=all`)               | Exactly-once semantics on the producer side; no duplicates from retries                                                            |
| 5   | **Transactional outbox** in services (`shared-kernel` already does this)      | Atomic DB+Kafka writes; survives broker downtime; replay via outbox table                                                          |
| 6   | **Separate namespace for brokers** (`supersof-kafka-test`)                    | Resource quota isolation; app namespace problems don't starve the brokers                                                          |
| 7   | **One shared cluster per environment**, not per project                       | One ops footprint serves all tenants; tenants isolated by ACL                                                                      |
| 8   | `**<tenant>.<context>.<event>` topic naming**                                 | Prefix-based ACLs scale to N tenants without rule explosion                                                                        |
| 9   | **SCRAM-SHA-512 over TLS** for in-cluster clients                             | Operator auto-generates Secrets, Helm references them by name; rotation = delete Secret                                            |
| 10  | **No `PLAINTEXT` listener** in any environment                                | Treat the bus as untrusted; defence in depth                                                                                       |
| 11  | **Per-service consumer group ID** equal to the service name                   | Predictable scaling per service; lag metrics make sense                                                                            |
| 12  | **Ceph RBD block storage**, one PVC per broker                                | Brokers need exclusive log dirs; RWO is correct                                                                                    |
| 13  | `**min.insync.replicas=2`** at the topic level too                            | Defence against producer overriding the cluster default                                                                            |
| 14  | **Compact** cleanup policy for cache-invalidation topics (`*.invalidation`)   | Latest value wins; topic stays small                                                                                               |
| 15  | **Operator install mode = Specific Namespaces**, not AllNamespaces            | Controlled blast radius; expand when needed                                                                                        |
| 16  | **JMX exporter + Kafka Exporter** enabled from day one                        | Need consumer-lag metrics to detect stuck consumers                                                                                |
| 17  | `**KafkaTopic` CRs as code in Git**                                           | Topic config under PR review, audit trail, Argo-synced                                                                             |
| 18  | `**KafkaUser` ACLs scoped to topic prefix, never `*`**                        | No tenant can see another tenant's data even if misconfigured                                                                      |
| 19  | **Production on a separate OCP cluster**                                      | Hard isolation; non-prod incidents cannot touch prod                                                                               |
| 20  | **Defer optional components** (Connect, MirrorMaker, Bridge, Schema Registry) | Install when a real use case appears, not "just in case"                                                                           |


---

## 8. What this design does NOT include (and why)


| Not included                           | Why deferred                                                                                          |
| -------------------------------------- | ----------------------------------------------------------------------------------------------------- |
| Apicurio Schema Registry               | Useful when a second team produces on the bus. Easy to add later. Keep the first ticket simple.       |
| Kafka Connect                          | No external DB/S3 source-sink need yet. Add when we want to stream Oracle CDC or push to a data lake. |
| Kafka MirrorMaker 2                    | DR is a production concern; this is a test cluster.                                                   |
| Kafka Bridge                           | All our clients use the Java client through `shared-kernel`. No HTTP clients.                         |
| External listener (Route/LoadBalancer) | No off-cluster producer in scope. Add when one appears, with mTLS.                                    |
| OAuth 2.0 authentication               | We do not have an OAuth-issuing IDP wired in yet. SCRAM-SHA-512 covers the use case.                  |
| Production cluster                     | Separate ticket on a separate OCP cluster when we are ready to promote.                               |


---

## 9. Where this connects to existing work


| Topic                                                           | Reference                                                                                                      |
| --------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------- |
| Super-SOF event catalogue (all topics, producers, consumers)    | [super-sof.wiki: 6. All Kafka Events](https://gitlab.fawry.io/super-sof/super-sof/-/wikis/6.-All-Kafka-Events) |
| `shared-kernel` core-message (Kafka producer, consumer, outbox) | `[Super-sof/shared-kernel/README.md](../Super-sof/shared-kernel/README.md)`                                    |
| CI/CD plan (what is shipped, what is pending)                   | `[super-sof-cicd-plan.md](./super-sof-cicd-plan.md)`                                                           |
| Installation ticket                                             | `[kafka-on-openshift.md](./kafka-on-openshift.md)`                                                             |
| Detailed architecture & topic-per-topic config                  | `[kafka-design.md](./kafka-design.md)`                                                                         |
| Branch strategy & versioning                                    | `[10/README.md](../10/README.md)`                                                                              |


---

## 10. References (official)

- **Streams for Apache Kafka 2.7 — Overview** (Kafka concepts, component diagram)
[https://docs.redhat.com/en/documentation/red_hat_streams_for_apache_kafka/2.7/html-single/streams_for_apache_kafka_on_openshift_overview/index](https://docs.redhat.com/en/documentation/red_hat_streams_for_apache_kafka/2.7/html-single/streams_for_apache_kafka_on_openshift_overview/index)
- **Getting Started** (OperatorHub install, first cluster)
[https://docs.redhat.com/en/documentation/red_hat_streams_for_apache_kafka/2.7/html-single/getting_started_with_streams_for_apache_kafka_on_openshift/index](https://docs.redhat.com/en/documentation/red_hat_streams_for_apache_kafka/2.7/html-single/getting_started_with_streams_for_apache_kafka_on_openshift/index)
- **Deploying and Managing** (installation methods, watch scope, storage, node pools)
[https://docs.redhat.com/en/documentation/red_hat_streams_for_apache_kafka/2.7/html-single/deploying_and_managing_streams_for_apache_kafka_on_openshift/index](https://docs.redhat.com/en/documentation/red_hat_streams_for_apache_kafka/2.7/html-single/deploying_and_managing_streams_for_apache_kafka_on_openshift/index)
- **Watching namespaces** — [https://docs.redhat.com/en/documentation/red_hat_streams_for_apache_kafka/2.7/html-single/deploying_and_managing_streams_for_apache_kafka_on_openshift/index#con-deploy-watching-resources-str](https://docs.redhat.com/en/documentation/red_hat_streams_for_apache_kafka/2.7/html-single/deploying_and_managing_streams_for_apache_kafka_on_openshift/index#con-deploy-watching-resources-str)
- **Persistent storage** — [https://docs.redhat.com/en/documentation/red_hat_streams_for_apache_kafka/2.7/html-single/deploying_and_managing_streams_for_apache_kafka_on_openshift/index#con-storage-persistent-str](https://docs.redhat.com/en/documentation/red_hat_streams_for_apache_kafka/2.7/html-single/deploying_and_managing_streams_for_apache_kafka_on_openshift/index#con-storage-persistent-str)
- **Apache Kafka documentation** — [https://kafka.apache.org/documentation/](https://kafka.apache.org/documentation/)
- **Upstream Strimzi project** — [https://strimzi.io](https://strimzi.io)

