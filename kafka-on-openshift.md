# Kafka on OpenShift — Installation Ticket

**Target cluster:** `api.ocpdev.fawrytesting.corp:6443` (testing only)
**Production:** separate cluster — not covered here.

---

## Ticket Info


| Field              | Value                                              |
| ------------------ | -------------------------------------------------- |
| **Title**          | Install Kafka (AMQ Streams) on OCP Testing Cluster |
| **Priority**       | High                                               |
| **Requested by**   | DevOps Team                                        |
| **Category**       | Infrastructure / Middleware                        |
| **Target cluster** | `api.ocpdev.fawrytesting.corp:6443`                |


---

## Description

We need the Red Hat AMQ Streams (Apache Kafka) operator installed on the `ocpdev` OpenShift testing cluster to provide a shared event streaming platform.

**First application:** Super-SOF microservices — 20 services using ~40 Kafka topics for async communication (ledger journal entries, debit/reversal lifecycle events, notifications, audit logs, cache invalidation). All services are Spring Boot 3.x / Java 21, using a shared library (`shared-kernel`) with a transactional outbox pattern and idempotent producers (`acks=all`).

**Future applications:** The same Kafka cluster will serve other applications on the same cluster (fawrypay, supplychain, etc.) — each tenant is isolated by `KafkaUser` ACLs on a topic-name prefix. No new cluster or operator install needed when a new team onboards — just add their namespace to the operator's watch list.

**Why now:** The CI/CD pipeline for super-sof is complete. Services are deployed to the `super-sof-test` namespace but Kafka is disabled. The entire async layer (debit -> ledger, outbox relay, notifications, audit, cache invalidation) is blocked on Kafka availability.

---

## Actions Required from Platform Team

### Action 1 — Install AMQ Streams Cluster Operator


| Setting            | Value                                     |
| ------------------ | ----------------------------------------- |
| Source             | OperatorHub (Red Hat operators catalogue) |
| Install namespace  | `openshift-operators`                     |
| Install mode       | **Specific Namespaces**                   |
| Watched namespaces | `supersof-kafka-test`, `super-sof-test`   |
| Channel            | `stable`                                  |
| Approval           | Automatic                                 |


**Install mode explanation:** The operator is installed in `openshift-operators` but only watches specific namespaces — not all. Initially it watches two namespaces:


| Watched Namespace     | What lives there                          |
| --------------------- | ----------------------------------------- |
| `supersof-kafka-test` | Kafka broker pods (`Kafka` CR)            |
| `super-sof-test`      | App pods + `KafkaTopic` + `KafkaUser` CRs |


When a future application needs Kafka (e.g. fawrypay), we add their namespace to the watch list by updating the `STRIMZI_NAMESPACE` environment variable on the operator Deployment — no reinstall, no downtime:

```
# Current
STRIMZI_NAMESPACE=supersof-kafka-test,super-sof-test

# After onboarding fawrypay
STRIMZI_NAMESPACE=supersof-kafka-test,super-sof-test,fawrypay-test
```

The operator also needs the appropriate `RoleBinding` / `ClusterRole` permissions in each watched namespace. The AMQ Streams operator creates these automatically when installed via OperatorHub with specific-namespace mode.

### Action 2 — Create the Kafka Namespace

Create namespace `supersof-kafka-test` for the Kafka broker pods (separate from the app namespace for resource isolation and multi-tenant access):

```yaml
apiVersion: v1
kind: Namespace
metadata:
  name: supersof-kafka-test
  labels:
    openshift.io/cluster-monitoring: "true"
    purpose: kafka-cluster
    environment: test
```

Resource quota for the namespace:


| Resource           | Value |
| ------------------ | ----- |
| CPU requests       | 3     |
| CPU limits         | 12    |
| Memory requests    | 6Gi   |
| Memory limits      | 12Gi  |
| Persistent storage | 200Gi |


### Action 3 — Confirm User Workload Monitoring

Confirm that OpenShift User Workload Monitoring (`openshift-user-workload-monitoring`) is enabled on `ocpdev`. If not, enable it (one-line ConfigMap toggle in `openshift-monitoring`). Required for broker metrics and consumer-group lag monitoring via Prometheus.

---

## What the Platform Team Does NOT Need to Do

The SOF DevOps team owns the following and will apply them via GitOps after the operator is installed:

- `Kafka` CR (3-broker cluster) — applied into `supersof-kafka-test`
- `KafkaTopic` CRs (one per topic) — applied into `super-sof-test`
- `KafkaUser` CRs (one per service) — applied into `super-sof-test`
- `ServiceMonitor` / Grafana dashboards
- `NetworkPolicy` resources for app-to-broker connectivity
- Application-level Kafka configuration (Spring Boot properties)

---

## Technical Context


| Item          | Detail                                                                                                                                             |
| ------------- | -------------------------------------------------------------------------------------------------------------------------------------------------- |
| Storage class | `ocs-storagecluster-ceph-rbd` (cluster default, RWO, expandable) — no new SC needed                                                                |
| Networking    | Internal listeners only. Bootstrap: `supersof-kafka-test-kafka-bootstrap.supersof-kafka-test.svc.cluster.local:9093`. No Routes, no LoadBalancers. |
| Auth          | SCRAM-SHA-512 over TLS. Operator generates per-service Secrets automatically.                                                                      |
| Sizing        | 3 broker pods (combined broker + KRaft controller), 500m–2 CPU each, 2–4Gi memory each, 50Gi PVC each on Ceph RBD                                  |
| Monitoring    | JMX exporter metrics on `:9404`, scraped by User Workload Monitoring                                                                               |


---

## Acceptance Criteria

- AMQ Streams operator visible: `oc get csv -n openshift-operators | grep amqstreams`
- Kafka CRDs present: `oc get crd | grep kafka.strimzi.io` shows `kafkas`, `kafkatopics`, `kafkausers`, `kafkaconnects`, `kafkamirrormaker2s`, `kafkarebalances`
- Namespace `supersof-kafka-test` exists with labels and quota above
- Operator watches `supersof-kafka-test` and `super-sof-test` (verify with `oc get deployment strimzi-cluster-operator -n openshift-operators -o jsonpath='{.spec.template.spec.containers[0].env}' | grep STRIMZI_NAMESPACE`)
- User Workload Monitoring enabled
- DevOps team can apply a `Kafka` CR into `supersof-kafka-test` and it reaches `Ready=True`

