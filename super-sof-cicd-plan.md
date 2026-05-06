---
name: Super-SOF CI/CD Pipeline
overview: Complete GitLab CI/CD pipeline for all 16 super-sof repos plus Helm/ConfigMap status for the super-sof-test namespace. CI work is largely complete; current focus is Helm port fixes and a planned ConfigMap/Secret population round.
todos:
  - id: fix-prepare
    content: Fix `01-prepare/prepare.yml` - tag-based versioning, Groovy parsing, build-info.json
    status: completed
  - id: fix-sof-core-prepare
    content: Fix `01-prepare/sof-core-prepare.yml` - tag-based versioning, remove develop-only rule (replaced by generic `dependency-prepare.yml`)
    status: completed
  - id: fix-build
    content: Fix `02-build/build.yml` - use `gradle` command, add `-PbuildVersion`, pass build-info.json
    status: completed
  - id: fix-sof-core-build
    content: Fix `02-build/sof-core-build.yml` - remove develop-only rule, add version injection (replaced by generic `dependency-build.yml`)
    status: completed
  - id: fix-main-pipeline
    content: Fix `.super-sof.gitlab-ci.yml` - change `superinclude` to `include`
    status: completed
  - id: fix-sof-core-pipeline
    content: Fix `.sof-core.gitlab-ci.yml` - add nexus publish include (replaced by generic `.dependency-nexus.gitlab-ci.yml` covering sof-core AND shared-kernel)
    status: completed
  - id: fix-sof-core-nexus
    content: Fix `04-publish/sof-core-nexus-publish.yml` - uncomment publish command, fix module names (replaced by generic `dependency-nexus-publish.yml`)
    status: completed
  - id: create-notify
    content: Create `05-notify/notify_idp.yml` - stage-aware IDP notification
    status: completed
  - id: create-shared-kernel-pipeline
    content: Create `.shared-kernel.gitlab-ci.yml` + shared-kernel prepare/build/nexus-publish (covered by generic `.dependency-nexus.gitlab-ci.yml`)
    status: completed
  - id: update-build-gradle-services
    content: Update build.gradle in services - version property + Nexus repos (local copies updated; awaiting push per repo)
    status: completed
  - id: update-build-gradle-libs
    content: Update build.gradle in sof-core - Nexus publishing block (sof-core done; shared-kernel still pending)
    status: completed
  - id: remove-operator-publish
    content: Remove or disable `04-publish/publish_operator.yml` (copied from revamp-gw, not needed)
    status: completed
  - id: fix-shared-kernal-typo
    content: Fix typo in `00-init/variables.yml` workflow rule (`shared-kernal` -> `shared-kernel`)
    status: pending
  - id: update-balance-status
    content: Reflect that `balance-and-financial-reporting-service` repo now has source code (move from Tier 0 empty to Tier 1 ready) - tracked in §0.1
    status: completed
  - id: helm-fix-config-server-ports
    content: Fix container/probe/service ports for config-server (8080 -> 8119, add gRPC 9119) in `apps-helm-charts/super-sof/config-server/values/super-sof-test-values.yaml`
    status: pending
  - id: helm-fix-debit-ports
    content: Fix container/probe/service ports for debit-transaction-service (8080 -> 8086, 9090 -> 9096) in `apps-helm-charts/super-sof/debit-transaction-service/values/super-sof-test-values.yaml`
    status: pending
  - id: helm-fix-payment-notification-ports-and-image
    content: Fix container/probe/service ports for payment-notification-service (8080 -> 8085, add gRPC 9095) AND fix wrong image repo in `apps-helm-charts/super-sof/payment-notification-service/values/super-sof-test-values.yaml`
    status: pending
  - id: helm-fix-ledger-grpc-port
    content: Fix gRPC port for ledger-service (9082 -> 9092) in `apps-helm-charts/super-sof/ledger-service/values/super-sof-test-values.yaml`
    status: pending
  - id: helm-rename-velocity-chart
    content: Rename `Chart.yaml` name from `velocity-fraud-service` to `velocity-and-fraud-detection-service`
    status: pending
  - id: helm-add-secrets
    content: Add Helm Secret block + envFromSecret for DB credentials in all 8 charts (deferred until DB host/credentials confirmed)
    status: pending
  - id: helm-populate-configmaps
    content: Replace `# Database` stub in each chart with full per-service `application.properties` body (see §12) (deferred)
    status: pending
  - id: app-align-ports-with-wiki
    content: Update `application.properties` in ledger / debit / payment-notification / sof-api-gateway-transformers to align port defaults with the wiki (developer-side ticket)
    status: pending
  - id: service-repos-adopt-shared-ci
    content: Each service repo replaces its custom `.gitlab-ci.yml` with the shared `super-sof/.super-sof.gitlab-ci.yml` include (developer-side ticket per repo)
    status: pending
  - id: shared-kernel-pipeline-wire
    content: Add `.gitlab-ci.yml` to shared-kernel + Nexus publishing block in its `build.gradle`
    status: pending
  - id: common-services-scope-decision
    content: Decide whether `common-services/velocity-and-fraud-detection-service` and `common-services/user-management-service` adopt `.super-sof.gitlab-ci.yml`
    status: pending
  - id: fawry-platform-libs-publish
    content: Publish `fawry-api-gateway-starter` + `fawry-gateway-transformation-api` to Nexus (unblocks `sof-api-gateway-transformers` build)
    status: pending
isProject: false
---

# Super-SOF CI/CD Pipeline

## Context

- **16 Total Repos** in the `super-sof/` GitLab group
- **11 Repos with source code** (10 services + 1 shared lib `sof-core` + library `shared-kernel`)
- **5 Empty repos** (cloned but no source yet -- future development)
- **2 Shared libraries**: `sof-core` (gRPC stubs) + `shared-kernel` (Kafka + outbox + security)
- **Tech Stack**: Java 21, Spring Boot 3.x, Gradle, Oracle, gRPC, Kafka
- **Reference Pipeline**: [gitlab-ci-files/revamp-gw/.revamp-gw.gitlab-ci.yml](../gitlab-ci-files/revamp-gw/.revamp-gw.gitlab-ci.yml)
- **Branch Strategy**: [10/README.md](../10/README.md)
- **Helm charts**: [apps-helm-charts/super-sof/](../apps-helm-charts/super-sof/)
- **Argo CD**: [argocd-infrastructure/application-sets/super-sof/non-prod/super-sof-test-appset.yaml](../argocd-infrastructure/application-sets/super-sof/non-prod/super-sof-test-appset.yaml)
- **Target namespace**: `super-sof-test`
- **Architecture wiki**: `super-sof.wiki/` (single source of truth for ports)

---

## 0. Full Repo Inventory & Readiness Assessment

### 0.1. Repos WITH Source Code (11 repos)

#### Tier 1: Ready for pipeline NOW (standard services using `.super-sof.gitlab-ci.yml`)

| # | Repo | Spring Boot | gRPC | Kafka | sof-core dep | Wiki Ports (HTTP/gRPC) | Helm chart | Small Changes Needed |
|---|------|-------------|------|-------|-------------|------------------------|------------|---------------------|
| 1 | `merchant-configuration-service` | 3.4.3 | server | no | yes | 8080 / 9090 | exists | none (CI ready, ports OK) |
| 2 | `account-management-service` | 3.4.3 | server | no | yes | 8081 / 9091 | exists | none (CI ready, ports OK) |
| 3 | `config-server` | 3.4.3 | server | yes (Redis+Kafka) | yes | 8119 / 9119 | exists, **wrong ports** | Helm port fix |
| 4 | `debit-transaction-service` | 3.4.3 | server+client | yes | yes | 8086 / 9096 | exists, **wrong ports** | Helm port fix + app properties gRPC port (9086 -> 9096) |
| 5 | `payment-notification-service` | 3.4.3 | client+server | yes | yes | 8085 / 9095 | exists, **wrong ports + wrong image** | Helm port fix + image fix + app gRPC enable on 9095 |
| 6 | `ledger-service` | **3.2.2** | consumer+server | yes | yes | 8082 / 9092 | exists, gRPC port off | Helm gRPC port (9082 -> 9092) + app properties (9082 -> 9092) |
| 7 | `balance-and-financial-reporting-service` | 3.4.3 | server | yes | yes | 8089 / 9099 | **missing** | Build CI ready; Helm chart deferred |

#### Tier 2: Ready but need special handling

| # | Repo | Type | Issue | Pipeline File |
|---|------|------|-------|---------------|
| 8 | `sof-api-gateway-transformers` | Spring Cloud Gateway app | Depends on `com.fawry.platform:fawry-api-gateway-starter:1.0.0` + `fawry-gateway-transformation-api:1.0.0` (currently `mavenLocal()`). Needs publishing to Nexus. App `server.port=8080`, wiki and Helm say 8110 (dev ticket). | `.super-sof.gitlab-ci.yml` |
| 9 | `sof-ledger-test-producer` | Test utility | Internal test tool. Open question: full pipeline (image + deploy) or build-only? Does NOT depend on sof-core. Helm chart not yet created. | `.super-sof.gitlab-ci.yml` (if deploying) |

#### Tier 3: Shared Libraries (use `.dependency-nexus.gitlab-ci.yml`, no Docker image)

| # | Repo | Modules | Current Publishing | Pipeline File |
|---|------|---------|-------------------|---------------|
| 10 | `sof-core` | single module (`com.fawry.sof:sof-core`) | Nexus hosted `sof-core` repo, via CI | `.dependency-nexus.gitlab-ci.yml` (generic) |
| 11 | `shared-kernel` | multi-module: `core-security` + `core-message` (`com.fawry.shared.kernel:*`) | Local only, no remote registry yet | `.dependency-nexus.gitlab-ci.yml` (generic) - pending wire-up |

### 0.2. Repos WITHOUT Source Code (5 repos -- empty clones)

These repos exist on GitLab but have no source code yet. Pipelines and Helm charts cannot be written until code is pushed.

| # | Repo | Status |
|---|------|--------|
| 12 | `payment-validation-service` | empty clone (only `.git/`) |
| 13 | `refund-service` | empty clone (only `.git/`) |
| 14 | `reversal-service` | empty clone (only `.git/`) |
| 15 | `settlement-and-reconciliation-service` | empty clone (only `.git/`) |
| 16 | `terminal-management-service` | empty clone (only `.git/`) |

### 0.3. Dependency Graph

```
                    Maven Central (proxy via Nexus super-sof group)
                              |
                    +---------+---------+
                    |                   |
                sof-core          shared-kernel
              (gRPC stubs)      (Kafka + Outbox)
                    |                   |
        +-----------+-----+-----+       |
        |     |     |     |     |       |
        v     v     v     v     v       |
       MCS   AMS   CS    DTS   PNS     BFR  (consumers)
                                        |
                    +-------------------+
                    |
                ledger-service (likely first consumer)

    sof-api-gateway-transformers
        |
        +--- fawry-api-gateway-starter:1.0.0          (needs Nexus publish)
        +--- fawry-gateway-transformation-api:1.0.0   (needs Nexus publish)

    MCS  = merchant-configuration-service
    AMS  = account-management-service
    CS   = config-server
    DTS  = debit-transaction-service
    PNS  = payment-notification-service
    BFR  = balance-and-financial-reporting-service
```

---

## 0.4. Nexus Repository Setup (DONE)

| Nexus Repo | Type | Purpose | Status |
|---|---|---|---|
| `super-sof` | **group** | Aggregates Maven Central proxy + sof-core hosted (and later shared-kernel) | Created |
| `maven-central` | **proxy** | Public Maven Central via Nexus | Created |
| `sof-core` | **hosted** | Receives `com.fawry.sof:sof-core` artifacts from CI | Created |
| `shared-kernel` | **hosted** | Will receive `com.fawry.shared.kernel:*` (pending) | Pending |
| `gradle-services` | **proxy** | Optional - for Gradle wrapper distribution | Created (kept for reference) |

**CI/CD variables set at the `super-sof` GitLab group level**: `NEXUS_USERNAME`, `NEXUS_PASSWORD`, `HARBOR_99_USER`, `HARBOR_99_PASSWORD`.

**Outstanding bug**: `gitlab-ci-files/super-sof/00-init/variables.yml` workflow rule uses `shared-kernal` (typo) - should be `shared-kernel`.

**Required `build.gradle` repository block for all services:**

```groovy
repositories {
    maven {
        name = 'SuperSofGroup'
        url = uri("https://nexus.zone10.fawry.io/repository/super-sof/")
        credentials {
            username = findProperty('NexusUsername') ?: ''
            password = findProperty('NexusPassword') ?: ''
        }
    }
    mavenLocal()
}
```

**Required `build.gradle` publishing block for sof-core + shared-kernel:**

```groovy
publishing {
    repositories {
        maven {
            name = 'SuperSofPublish'
            url = uri(findProperty('NexusPublishUrl') ?: '')
            credentials {
                username = findProperty('NexusUsername') ?: ''
                password = findProperty('NexusPassword') ?: ''
            }
        }
    }
}
```

CI passes credentials via: `-PNexusUsername=$NEXUS_USERNAME -PNexusPassword=$NEXUS_PASSWORD -PNexusPublishUrl=$NEXUS_PUBLISH_URL -PNexusGroupUrl=$NEXUS_GROUP_URL`

---

## 1. How the Pipeline Maps to the Branch Strategy

The strategy defines 5 branch types and 4 version stages (alpha, beta, rc, production). The pipeline enforces two core rules from section 3.4 of [10/README.md](../10/README.md):

- **"Version source of truth is the Git tag"** -- CI derives version from `v*` tags, never from source code
- **"Artifacts are immutable -- build once, promote across environments"** -- same image, new environment

### 1.1. Trigger Matrix

| Pipeline Job | feature/bugfix push | release/* push (no tag) | main push | Tag `v*-alpha.*` | Tag `v*-beta.*` | Tag `v*-rc.*` | Tag `vX.Y.Z` |
|---|---|---|---|---|---|---|---|
| **Prepare** | yes | yes | yes | yes | yes | yes | yes |
| **Build** | yes | yes | yes | yes | yes | yes | yes |
| **SAST** | no | yes | yes | yes | yes | yes | yes |
| **Publish Image (SHA)** | manual | no | no | -- | -- | -- | -- |
| **Publish Image (version)** | -- | no | no | yes | yes | yes | yes |
| **Container Scan** | no | no | no | yes | yes | yes | yes |
| **Notify IDP** | no | no | no | manual | manual | manual | manual |

### 1.2. Notify IDP -- Stage-Aware Environment Mapping

| Tag Pattern | Version Stage | Environments Unlocked | Who Signs Off |
|---|---|---|---|
| `v*-alpha.*` | Alpha | `["testing","regression"]` | QA + Product |
| `v*-beta.*` | Beta | `["uat"]` | QA + Release Manager |
| `v*-rc.*` | RC | `["pilot"]` | UAT team + Release Manager |
| `vX.Y.Z` (no suffix) | Production | `["production"]` | UAT team + Product + Release Manager |

### 1.3. Versioning Logic (Prepare Stage)

| Trigger | VERSION value | IMAGE_TAG | Published? |
|---|---|---|---|
| Tag `v1.2.0-alpha.3` | `1.2.0-alpha.3` | `1.2.0-alpha.3` | Yes (auto) |
| Tag `v1.2.0-beta.1` | `1.2.0-beta.1` | `1.2.0-beta.1` | Yes (auto) |
| Tag `v1.2.0-rc.1` | `1.2.0-rc.1` | `1.2.0-rc.1` | Yes (auto) |
| Tag `v1.2.0` | `1.2.0` | `1.2.0` | Yes (auto) |
| Branch push (any) | `0.0.0-dev.<SHA>` | `sha-<SHA>` | Only if manually triggered |

---

## 2. Scenario Flows -- What Happens Step by Step

### 2.1. Feature Development (Section 3.5.1)

```
Developer creates feature/STORY-123-add-grpc-endpoint from main
     |
     v
[Push to feature/STORY-123-add-grpc-endpoint]
     |
     +---> Prepare: VERSION=0.0.0-dev.a1b2c3d  (SHA-based, no tag)
     +---> Build:   gradle bootJar -PbuildVersion=0.0.0-dev.a1b2c3d  --> build/libs/*.jar
     +---> (SAST: skipped -- feature branch)
     +---> (Publish: skipped unless manually triggered)
     |
     v
Developer wants QA on feature environment? --> Manually trigger "Publish Feature Image"
     |
     +---> Builds Docker image tagged: sha-a1b2c3d
     +---> Pushes to: harbor99.fawry.io/super-sof/<service>/openshift:sha-a1b2c3d
     +---> Deploy manually to feature QA environment using this SHA image
     |
     v
QA validates --> Open MR into release/x.y --> Code review --> Merge --> Delete feature branch
```

### 2.2. Release Promotion (Section 3.5.2)

```
Step 1: Release Manager creates release/1.2 from main
        Push triggers: Prepare + Build + SAST (no publish, no tag)
Step 2: Merge features into release/1.2 (Build + SAST again)
Step 3: RM tags v1.2.0-alpha.1 -> Build + Publish 1.2.0-alpha.1 + Notify(testing,regression) [MANUAL]
Step 4: Stabilize - more alpha tags as bugs are fixed
Step 5: RM tags v1.2.0-beta.1 -> Notify(uat) [MANUAL]
Step 6: RM tags v1.2.0-rc.1 -> Notify(pilot) [MANUAL]
Step 7: RM tags v1.2.0 -> Notify(production) [MANUAL]
Step 8: MR release/1.2 -> main, back-merge, delete release branch
```

### 2.3. Hotfix (Section 3.5.3)

```
Production issue (P0) -> RM creates hotfix/1.2.1 from main
Push triggers: Prepare + Build (VERSION=0.0.0-dev.<SHA>)
Apply minimal fix on hotfix/1.2.1
Review + regression pass -> RM tags v1.2.1
-> Build + Publish + Notify(production) [MANUAL]
MR hotfix/1.2.1 -> main, back-merge, delete branch
```

### 2.4. Bugfix on Release Branch (Section 3.5.4)

```
Bug found during alpha/beta on release/1.2
Developer creates bugfix/BUG-101-... from release/1.2
Push triggers: Prepare + Build
MR into release/1.2 -> RM tags next alpha/beta version
```

### 2.5. Release Train -- Multiple Services (Section 4)

```
Release Train: RT-2026.04
release-manifest.yaml:
  release_id: "RT-2026.04"
  projects:
    - merchant-configuration-service: v1.2.0
    - account-management-service: v1.0.0
    - ledger-service: v1.1.0

Deploy order (dependency-aware):
  1. sof-core (if updated)
  2. shared-kernel (if updated)
  3. merchant-configuration-service
  4. account-management-service
  5. ledger-service
```

---

## 3. Pipeline Stage Details

### 3.1. Prepare Stage

**File**: [gitlab-ci-files/super-sof/01-prepare/prepare.yml](../gitlab-ci-files/super-sof/01-prepare/prepare.yml) (services) and [gitlab-ci-files/super-sof/01-prepare/dependency-prepare.yml](../gitlab-ci-files/super-sof/01-prepare/dependency-prepare.yml) (libraries: sof-core + shared-kernel)

Implemented: tag-based VERSION extraction, Groovy `settings.gradle` parsing, `build-info.json` generation, dotenv export of `APPLICATION_NAME` / `VERSION`.

```bash
if [ -n "$CI_COMMIT_TAG" ]; then
  VERSION=$(echo "$CI_COMMIT_TAG" | sed 's/^v//')
else
  VERSION="0.0.0-dev.${CI_COMMIT_SHORT_SHA}"
fi
APPLICATION_NAME=$(grep "rootProject.name" settings.gradle | sed "s/.*'\\(.*\\)'.*/\\1/")
```

### 3.2. Build Stage

**File**: [gitlab-ci-files/super-sof/02-build/build.yml](../gitlab-ci-files/super-sof/02-build/build.yml) (services) and [gitlab-ci-files/super-sof/02-build/dependency-build.yml](../gitlab-ci-files/super-sof/02-build/dependency-build.yml) (libraries)

Implemented: uses pre-installed `gradle` command (no wrapper download in restricted CI network), passes `-PbuildVersion`, `-PNexusGroupUrl`, `-PNexusUsername`, `-PNexusPassword`.

### 3.3. SAST

**File**: [gitlab-ci-files/super-sof/03-security/sast.yml](../gitlab-ci-files/super-sof/03-security/sast.yml) -- Implemented.

### 3.4. Publish OpenShift Image

**File**: [gitlab-ci-files/super-sof/04-publish/publish_openshift_image.yml](../gitlab-ci-files/super-sof/04-publish/publish_openshift_image.yml)

Implemented: two rule branches.

- **Versioned Image** on `$CI_COMMIT_TAG =~ /^v/` -- automatic, image `harbor99.fawry.io/super-sof/<service>/openshift:<VERSION>`, with `--build-arg VERSION/GIT_COMMIT/BUILD_TIME`.
- **Feature Image** on `$CI_COMMIT_BRANCH =~ /^(feature|bugfix|hotfix)\//` -- manual, image tag `sha-${CI_COMMIT_SHORT_SHA}`.

### 3.5. Container Scan

**File**: [gitlab-ci-files/super-sof/03-security/container_scan.yml](../gitlab-ci-files/super-sof/03-security/container_scan.yml) -- Implemented (still allows `release/*` branches in addition to tags; tighten if desired).

### 3.6. Notify IDP

**File**: [gitlab-ci-files/super-sof/05-notify/notify_idp.yml](../gitlab-ci-files/super-sof/05-notify/notify_idp.yml) -- Implemented with stage-aware environment mapping.

### 3.7. Dockerfile

**File**: [gitlab-ci-files/super-sof/Dockerfile](../gitlab-ci-files/super-sof/Dockerfile) -- Implemented with `ARG VERSION/GIT_COMMIT/BUILD_TIME` + `COPY build-info.json`.

### 3.8. Library Publish to Nexus

**File**: [gitlab-ci-files/super-sof/04-publish/dependency-nexus-publish.yml](../gitlab-ci-files/super-sof/04-publish/dependency-nexus-publish.yml) -- Implemented as a generic file used by both `sof-core` and (planned) `shared-kernel`. Triggers only on `v*` tags.

---

## 4. Key Differences from revamp-gw

| Aspect | revamp-gw | super-sof |
|---|---|---|
| Version source | `gradle.properties` + branch suffix | Git tag (strip `v` prefix) |
| Publish trigger | `release/*` branches + tags | Tags only (`v*`) for versioned image; manual SHA image for feature/bugfix/hotfix |
| Feature image | Not supported | Manual publish with `sha-<SHA>` tag |
| Notify environments | All envs on tag | Stage-aware (alpha/beta/rc/prod) |
| Artifact metadata | None | VERSION, GIT_COMMIT, BUILD_TIME injected into image |
| build-info.json | None | Generated in Prepare, embedded in image |
| Operator image | Yes (billing-service) | Removed |
| Settings file | `settings.gradle.kts` (Kotlin) | `settings.gradle` (Groovy) |
| Image path | `gateway/$CI_PROJECT_NAME` | `super-sof/$CI_PROJECT_NAME` |
| Dependencies | Nexus `Gateway` repo | Nexus `super-sof` group + `sof-core` hosted |
| Shared libs | `fawry-gateway-platform` | `sof-core` + `shared-kernel` |
| Library publish | n/a | Generic `.dependency-nexus.gitlab-ci.yml` covers both libs |
| Rollback | Not defined | Redeploy previous production tag |

---

## 5. Service `build.gradle` Changes (DONE for in-tree services)

### 5.1. Version Injection

```groovy
version = findProperty('buildVersion') ?: '0.0.0-SNAPSHOT'
```

CI passes `-PbuildVersion=${VERSION}`.

### 5.2. Nexus Repository (services that depend on sof-core)

See §0.4. Use the `super-sof` group URL.

### 5.3. Per-service status

| Repo | version line | Has sof-core dep | build.gradle updated locally |
|------|-------------|-------------------|----------------------------|
| `merchant-configuration-service` | findProperty | yes | yes |
| `account-management-service` | findProperty | yes | yes |
| `config-server` | findProperty | yes | yes |
| `debit-transaction-service` | findProperty | yes | yes |
| `payment-notification-service` | findProperty | yes | yes |
| `ledger-service` | findProperty | yes | yes |
| `sof-api-gateway-transformers` | placeholder | no (uses fawry-platform) | partial |
| `sof-ledger-test-producer` | placeholder | no | not yet |
| `balance-and-financial-reporting-service` | placeholder | yes | not yet |

### 5.4. Library Publishing (sof-core) -- DONE

`sof-core/build.gradle` now publishes to Nexus hosted `sof-core` repo via the generic `dependency-nexus-publish.yml`.

### 5.5. Library Publishing (shared-kernel) -- PENDING

Still needs Nexus repository block in `subprojects` publishing closure + `.gitlab-ci.yml` in the repo pointing to `.dependency-nexus.gitlab-ci.yml`.

---

## 6. Pipeline Entry Points

### 6.1. Service Pipeline: [gitlab-ci-files/super-sof/.super-sof.gitlab-ci.yml](../gitlab-ci-files/super-sof/.super-sof.gitlab-ci.yml)

```yaml
include:
  - local: Common/variables.yml
  - local: 'super-sof/00-init/variables.yml'
  - local: 'super-sof/00-init/stages.yml'
  - local: 'super-sof/01-prepare/prepare.yml'
  - local: 'super-sof/02-build/build.yml'
  - local: 'super-sof/03-security/sast.yml'
  - local: 'super-sof/04-publish/publish_openshift_image.yml'
  - local: 'super-sof/03-security/container_scan.yml'
  - local: 'super-sof/05-notify/notify_idp.yml'
```

Each service repo `.gitlab-ci.yml` (target form):

```yaml
include:
  - project: 'devops/ci-cd/gitlab-ci-files'
    ref: main
    file: 'super-sof/.super-sof.gitlab-ci.yml'
```

### 6.2. Library Pipeline (sof-core + shared-kernel): [gitlab-ci-files/super-sof/.dependency-nexus.gitlab-ci.yml](../gitlab-ci-files/super-sof/.dependency-nexus.gitlab-ci.yml)

```yaml
include:
  - local: Common/variables.yml
  - local: 'super-sof/00-init/variables.yml'
  - local: 'super-sof/00-init/stages.yml'
  - local: 'super-sof/01-prepare/dependency-prepare.yml'
  - local: 'super-sof/02-build/dependency-build.yml'
  - local: 'super-sof/04-publish/dependency-nexus-publish.yml'
```

The generic file supports BOTH `sof-core` and `shared-kernel`. Workflow rules in `00-init/variables.yml` switch `MODULE_NAME` and `NEXUS_PUBLISH_URL` based on `$CI_PROJECT_NAME`.

---

## 7. Deployment Flow Visualization

```mermaid
flowchart TB
    subgraph ciPipeline [GitLab CI Pipeline]
        PREP[Prepare<br/>VERSION from tag] --> BUILD[Build<br/>gradle bootJar]
        BUILD --> SAST[SAST<br/>Security scan]
        BUILD --> PUB[Publish Image<br/>Docker build + push]
        PUB --> CSCAN[Container Scan]
        PUB --> NOTIFY[Notify IDP<br/>MANUAL trigger]
    end

    subgraph environments [Environment Promotion]
        NOTIFY -->|"alpha tag"| TEST["Testing + Regression<br/>QA validates"]
        NOTIFY -->|"beta tag"| UAT["UAT<br/>UAT team validates"]
        NOTIFY -->|"rc tag"| PILOT["Pilot/Preprod<br/>Final verification"]
        NOTIFY -->|"prod tag"| PROD["Production<br/>Live release"]
    end

    subgraph rollback [Rollback]
        PROD -->|"Issue found"| ROLLBACK["Redeploy previous<br/>production tag<br/>No new version needed"]
    end
```

---

## 8. Existing Pipeline Files -- Status

| File | Status |
|---|---|
| [00-init/stages.yml](../gitlab-ci-files/super-sof/00-init/stages.yml) | OK |
| [00-init/variables.yml](../gitlab-ci-files/super-sof/00-init/variables.yml) | OK except `shared-kernal` typo |
| [.super-sof.gitlab-ci.yml](../gitlab-ci-files/super-sof/.super-sof.gitlab-ci.yml) | Fixed (was `superinclude`) |
| [.dependency-nexus.gitlab-ci.yml](../gitlab-ci-files/super-sof/.dependency-nexus.gitlab-ci.yml) | New, generic for sof-core + shared-kernel |
| [01-prepare/prepare.yml](../gitlab-ci-files/super-sof/01-prepare/prepare.yml) | Fixed (tag-based, Groovy parsing, build-info.json) |
| [01-prepare/dependency-prepare.yml](../gitlab-ci-files/super-sof/01-prepare/dependency-prepare.yml) | New (generic) |
| [02-build/build.yml](../gitlab-ci-files/super-sof/02-build/build.yml) | Fixed (uses `gradle` command, version injection, build-info artifact) |
| [02-build/dependency-build.yml](../gitlab-ci-files/super-sof/02-build/dependency-build.yml) | New (generic) |
| [03-security/sast.yml](../gitlab-ci-files/super-sof/03-security/sast.yml) | OK |
| [03-security/container_scan.yml](../gitlab-ci-files/super-sof/03-security/container_scan.yml) | OK (allows release/* branches; tighten if desired) |
| [04-publish/publish_openshift_image.yml](../gitlab-ci-files/super-sof/04-publish/publish_openshift_image.yml) | Fixed (build-arg metadata + manual SHA publish for feature/bugfix/hotfix) |
| [04-publish/dependency-nexus-publish.yml](../gitlab-ci-files/super-sof/04-publish/dependency-nexus-publish.yml) | Fixed (publish active, generic) |
| [Dockerfile](../gitlab-ci-files/super-sof/Dockerfile) | Fixed (ARG metadata + COPY build-info.json) |
| [05-notify/notify_idp.yml](../gitlab-ci-files/super-sof/05-notify/notify_idp.yml) | New, stage-aware mapping |
| `04-publish/publish_operator.yml` | Removed |

---

## 9. Files Summary -- Action List

### 9.1. Completed (CI pipeline)

| File | Action | Result |
|---|---|---|
| `.super-sof.gitlab-ci.yml` | Fixed | `superinclude` -> `include`, removed operator publish |
| `.dependency-nexus.gitlab-ci.yml` | Created | Generic library pipeline (sof-core + shared-kernel) |
| `01-prepare/prepare.yml` | Fixed | Tag-based version, Groovy parsing, build-info.json |
| `01-prepare/dependency-prepare.yml` | Created | Library prepare (uses `MODULE_NAME` from workflow rules) |
| `02-build/build.yml` | Fixed | `gradle` command, `-PbuildVersion`, build-info artifact |
| `02-build/dependency-build.yml` | Created | Library build, passes Nexus group URL |
| `04-publish/publish_openshift_image.yml` | Fixed | `--build-arg` metadata + manual SHA publish |
| `04-publish/dependency-nexus-publish.yml` | Fixed | Publish active; uses dynamic `NEXUS_PUBLISH_URL` |
| `05-notify/notify_idp.yml` | Created | Stage-aware (alpha -> testing/regression, beta -> uat, rc -> pilot, prod -> production) |
| `04-publish/publish_operator.yml` | Removed | Was copied from revamp-gw |
| `Dockerfile` | Fixed | ARG metadata + COPY build-info.json |
| `sof-core/build.gradle` | Updated | Added Nexus publishing block |
| 6 service `build.gradle` files | Updated locally | Version property + Nexus group URL (push pending per repo) |

### 9.2. Pending

| Item | Owner | Notes |
|---|---|---|
| Fix `shared-kernal` typo in `00-init/variables.yml` | DevOps | One-line fix |
| Helm port fixes (4 charts) | DevOps | This round - see §13 |
| Rename `velocity-fraud-service` Chart.yaml | DevOps | This round - see §13 |
| Helm Secret block + envFromSecret for DB creds (8 charts) | DevOps | Deferred (next round) |
| Populate ConfigMap content per service (8 charts) | DevOps | Deferred (next round; design in §12) |
| `application.properties` port alignment | Dev per service | See §14 |
| Each service repo replaces custom `.gitlab-ci.yml` with shared include | Dev per repo | Pending |
| `shared-kernel`: add `.gitlab-ci.yml` + Nexus publishing block | Dev | Pending |
| Common-services scope decision (`velocity-and-fraud-detection-service`, `user-management-service`) | DevOps + Lead | Open |
| Publish `fawry-api-gateway-starter` + `fawry-gateway-transformation-api` to Nexus | DevOps | Unblocks `sof-api-gateway-transformers` build |
| Create `balance-and-financial-reporting-service` Helm chart | DevOps | Deferred |
| Create `sof-ledger-test-producer` Helm chart (if deploying) | DevOps | Open question |

---

## 10. All Impacted Repos -- Adoption Status

### Service Repos (use `.super-sof.gitlab-ci.yml`)

| Repo | Wiki Ports | Has Local CI | Adoption | Helm Status |
|---|---|---|---|---|
| `super-sof/merchant-configuration-service` | 8080 / 9090 | yes (custom) | not yet on shared include | OK |
| `super-sof/account-management-service` | 8081 / 9091 | yes (custom) | not yet on shared include | OK |
| `super-sof/config-server` | 8119 / 9119 | yes (custom) | not yet on shared include | port mismatch |
| `super-sof/debit-transaction-service` | 8086 / 9096 | yes (custom) | not yet on shared include | port mismatch |
| `super-sof/payment-notification-service` | 8085 / 9095 | yes (custom) | not yet on shared include | port mismatch + image bug |
| `super-sof/ledger-service` | 8082 / 9092 | yes (custom) | not yet on shared include | gRPC port off (9082 vs 9092) |
| `super-sof/balance-and-financial-reporting-service` | 8089 / 9099 | yes (custom) | not yet on shared include | no Helm chart |
| `super-sof/sof-api-gateway-transformers` | 8110 / 9110 | no | not yet | app server.port = 8080 (dev ticket) |
| `super-sof/sof-ledger-test-producer` | 8099 / none | no | not yet | no Helm chart |

### Library Repos (use `.dependency-nexus.gitlab-ci.yml`)

| Repo | Coordinates | Consumers | Adoption |
|---|---|---|---|
| `super-sof/sof-core` | `com.fawry.sof:sof-core` | 7 services | adopted |
| `super-sof/shared-kernel` | `com.fawry.shared.kernel:core-*` | balance-reporting (via shared-kernel-message), more later | not yet |

### Common-services Repos (scope decision pending)

| Repo | Type | Uses sof-core | Decision Needed |
|---|---|---|---|
| `common-services/velocity-and-fraud-detection-service` | Spring Boot service (Java 21, gRPC, Kafka) | yes | Use `.super-sof.gitlab-ci.yml`? Helm chart already in `super-sof/` |
| `common-services/user-management-service` | Spring Boot service (Java 21, JWT, gRPC) | yes | Use `.super-sof.gitlab-ci.yml`? No Helm chart yet |
| `common-services/fawry-api-gateway` | Spring starter library | no | Use `.dependency-nexus.gitlab-ci.yml`? |
| `common-services/fawry-gateway-transformation-api` | Library (interfaces) | no | Use `.dependency-nexus.gitlab-ci.yml`? |
| `common-services/audit-trail` | Placeholder shell | no | Wait for code |

### Empty Repos (no source code, pipeline + Helm not possible yet)

| Repo | Status |
|---|---|
| `super-sof/payment-validation-service` | Empty clone |
| `super-sof/refund-service` | Empty clone |
| `super-sof/reversal-service` | Empty clone |
| `super-sof/settlement-and-reconciliation-service` | Empty clone |
| `super-sof/terminal-management-service` | Empty clone |

---

## 11. Helm Chart Status (super-sof-test environment)

Argo CD: [argocd-infrastructure/application-sets/super-sof/non-prod/super-sof-test-appset.yaml](../argocd-infrastructure/application-sets/super-sof/non-prod/super-sof-test-appset.yaml) generates one Application per directory under `apps-helm-charts/super-sof/*`, with values file `values/super-sof-test-values.yaml` and `destination.namespace: super-sof-test`.

### 11.1. Per-chart status

| Service | Helm chart | Container ports | Probes | Service ports | ConfigMap | Secret | Image repo | Issues |
|---|---|---|---|---|---|---|---|---|
| account-management | exists | 8081 / 9091 OK | OK | OK | stub only | missing | OK | none |
| merchant-configuration | exists | 8080 / 9090 OK | OK | OK | stub only | missing | OK | none |
| ledger | exists | 8082 / 9082 | OK | OK | stub only | missing | OK | gRPC port should be 9092 (wiki) |
| config-server | exists | 8080 only | wrong port | wrong port | stub only | missing | OK | container/probe/service ports should be 8119 + 9119 |
| debit-transaction | exists | 8080 / 9090 | wrong port | wrong port | stub only | missing | OK | container/probe/service ports should be 8086 + 9096 |
| payment-notification | exists | 8080 only | wrong port | wrong port | stub only | missing | **WRONG (`config-server/openshift`)** | container/probe/service ports should be 8085 + 9095; image repo copy-paste bug |
| sof-api-gateway-transformers | exists | 8110 (svc 8080 -> 8110) | OK | OK | stub only | missing | OK | app `server.port=8080` mismatches Helm 8110 (dev ticket) |
| velocity-and-fraud-detection-service | exists | 8116 / 9116 OK | OK | OK | stub only | missing | OK | `Chart.yaml` name is `velocity-fraud-service`, should match dir |
| balance-and-financial-reporting-service | **missing** | - | - | - | - | - | - | chart not yet created (deferred) |
| sof-ledger-test-producer | **missing** | - | - | - | - | - | - | chart not yet created (deferred) |

### 11.2. Wiki vs App vs Helm port reconciliation

| Service | Wiki HTTP / gRPC | App.properties HTTP / gRPC | Helm container HTTP / gRPC | Action |
|---|---|---|---|---|
| merchant-configuration | 8080 / 9090 | 8080 / 9090 | 8080 / 9090 | none |
| account-management | 8081 / 9091 | 8081 / 9091 | 8081 / 9091 | none |
| ledger-service | 8082 / **9092** | 8082 / 9082 | 8082 / 9082 | App + Helm move gRPC to 9092 |
| payment-notification | 8085 / **9095** (active) | 8085 / -1 (disabled) | 8080 / none | Helm: HTTP 8085 + add gRPC 9095. App: enable gRPC on 9095. Image repo fix. |
| debit-transaction | 8086 / **9096** | 8086 / 9086 | 8080 / 9090 | Helm: HTTP 8086 + gRPC 9096. App: gRPC 9086 -> 9096. |
| sof-api-gateway-transformers | 8110 / 9110 | 8080 (no gRPC) | 8110 (svc 8080 -> 8110) | App: HTTP 8080 -> 8110 (dev ticket). Helm already correct. |
| config-server | 8119 / 9119 | 8119 / 9119 | 8080 only | Helm: HTTP 8080 -> 8119 + add gRPC 9119. |
| velocity-fraud | 8116 / 9116 | 8116 / 9116 (in common-services) | 8116 / 9116 | Rename Chart.yaml. |
| balance-reporting | 8089 / 9099 | 8089 / 9099 | (no chart) | Defer chart creation. |

---

## 12. ConfigMap Content per Service (DESIGN -- deferred to next round)

Each chart already mounts a ConfigMap at `/config/application.properties` via `SPRING_CONFIG_ADDITIONAL_LOCATION` and the volume mount in [base/templates/configmap.yaml](../apps-helm-charts/base/templates/configmap.yaml). The ConfigMap currently contains only `# Database` as a stub. The next implementation round will replace each stub with the body listed below.

The ConfigMap's purpose is **environment binding** for the `super-sof-test` namespace:

- Bind every `${VAR:default}` placeholder in the in-jar `application.properties`
- Use K8s service DNS for sister-service gRPC peers (short name within same namespace)
- Set every disabled-feature flag for things not implemented yet (Kafka, Redis, Eureka, optional gRPC clients)
- Never hold a credential -- credentials come from a Helm Secret as env vars (deferred to next round)

External dependencies in `super-sof-test` (per your inputs):

- DB: external Oracle (host placeholder `11.95.0.209:1523/orcl` until a stable host is provided)
- Kafka: not yet -- disable in apps where possible
- Redis: not yet -- placeholder for `config-server`

### 12.1. account-management-service

```properties
DB_HOST=11.95.0.209
DB_PORT=1523
DB_SERVICE=orcl
DB_POOL_MAX=15
DB_POOL_MIN=5
LIQUIBASE_ENABLED=true
GRPC_SERVER_PORT=9091
CSP_VALIDATION_ENABLED=true
MERCHANT_GRPC_ENABLED=true
MERCHANT_SERVICE_HOST=merchant-configuration-service
MERCHANT_SERVICE_GRPC_PORT=9090
LEDGER_SERVICE_HOST=ledger-service
LEDGER_SERVICE_GRPC_PORT=9092
ACCOUNT_KAFKA_ENABLED=false
EUREKA_ENABLED=false
```

### 12.2. merchant-configuration-service

```properties
DB_HOST=11.95.0.209
DB_PORT=1523
DB_SERVICE=orcl
DB_POOL_MAX=10
DB_POOL_MIN=5
LIQUIBASE_ENABLED=true
GRPC_SERVER_PORT=9090
ACCOUNT_SERVICE_HOST=account-management-service
ACCOUNT_SERVICE_GRPC_PORT=9091
EUREKA_ENABLED=false
```

### 12.3. config-server

```properties
DB_HOST=11.95.0.209
DB_PORT=1523
DB_SERVICE=orcl
DB_POOL_MAX=20
DB_POOL_MIN=5
LIQUIBASE_ENABLED=true
GRPC_SERVER_PORT=9119
EUREKA_ENABLED=false
```

### 12.4. debit-transaction-service

```properties
DB_HOST=11.95.0.209
DB_PORT=1523
DB_SERVICE=orcl
LIQUIBASE_ENABLED=true
GRPC_SERVER_PORT=9096
DEBIT_GRPC_SERVER_PORT=9096
ACCOUNT_MGMT_HOST=account-management-service
ACCOUNT_MGMT_GRPC_PORT=9091
MERCHANT_SERVICE_HOST=merchant-configuration-service
MERCHANT_SERVICE_GRPC_PORT=9090
KAFKA_AUTO_STARTUP=false
EUREKA_ENABLED=false
```

### 12.5. ledger-service

```properties
DB_HOST=11.95.0.209
DB_PORT=1523
DB_SERVICE=orcl
LIQUIBASE_ENABLED=true
GRPC_SERVER_PORT=9092
ACCOUNT_MGMT_HOST=account-management-service
ACCOUNT_MGMT_GRPC_PORT=9091
MERCHANT_CFG_HOST=merchant-configuration-service
MERCHANT_CFG_GRPC_PORT=9090
EUREKA_ENABLED=false
```

### 12.6. payment-notification-service

```properties
DB_HOST=11.95.0.209
DB_PORT=1523
DB_SERVICE=orcl
LIQUIBASE_ENABLED=true
GRPC_SERVER_PORT=9095
ACCOUNT_MGMT_HOST=account-management-service
ACCOUNT_MGMT_GRPC_PORT=9091
MERCHANT_SERVICE_HOST=merchant-configuration-service
MERCHANT_SERVICE_GRPC_PORT=9090
CONFIG_SERVER_HOST=config-server
CONFIG_SERVER_GRPC_PORT=9119
VELOCITY_HOST=velocity-and-fraud-detection-service
VELOCITY_GRPC_PORT=9116
EUREKA_ENABLED=false
```

### 12.7. sof-api-gateway-transformers

```properties
LEDGER_SERVICE_URL=http://ledger-service:8082
BALANCE_SERVICE_URL=http://balance-and-financial-reporting-service:8089
DEBIT_SERVICE_URL=http://debit-transaction-service:8086
PAYMENT_SERVICE_URL=http://payment-validation-service:8083
REFUND_SERVICE_URL=http://refund-service:8084
REVERSAL_SERVICE_URL=http://reversal-service:8087
NOTIFICATION_SERVICE_URL=http://payment-notification-service:8085
TMS_SERVICE_URL=http://terminal-management-service:8088
SETTLEMENT_SERVICE_URL=http://settlement-and-reconciliation-service:8090
MERCHANT_SERVICE_URL=http://merchant-configuration-service:8080
ACCOUNT_SERVICE_URL=http://account-management-service:8081
```

### 12.8. velocity-and-fraud-detection-service (minimal binding; full content TBD)

```properties
DB_HOST=11.95.0.209
DB_PORT=1523
DB_SERVICE=orcl
GRPC_SERVER_PORT=9116
EUREKA_ENABLED=false
```

---

## 13. Helm Action Items

### 13.1. This round (port + image + chart-name fixes)

| File | Action |
|---|---|
| [apps-helm-charts/super-sof/config-server/values/super-sof-test-values.yaml](../apps-helm-charts/super-sof/config-server/values/super-sof-test-values.yaml) | Container ports `http` 8080 -> 8119; add `grpc` 9119; probes 8080 -> 8119; service ports 8080 -> 8119 + add 9119 |
| [apps-helm-charts/super-sof/debit-transaction-service/values/super-sof-test-values.yaml](../apps-helm-charts/super-sof/debit-transaction-service/values/super-sof-test-values.yaml) | Container ports `http` 8080 -> 8086, `grpc` 9090 -> 9096; probes 8080 -> 8086; service ports 8080 -> 8086, 9090 -> 9096 |
| [apps-helm-charts/super-sof/payment-notification-service/values/super-sof-test-values.yaml](../apps-helm-charts/super-sof/payment-notification-service/values/super-sof-test-values.yaml) | Container ports `http` 8080 -> 8085 + add `grpc` 9095; probes 8080 -> 8085; service ports 8080 -> 8085 + add 9095. Fix image repo to `harbor99.fawry.io/super-sof/payment-notification-service/openshift` |
| [apps-helm-charts/super-sof/ledger-service/values/super-sof-test-values.yaml](../apps-helm-charts/super-sof/ledger-service/values/super-sof-test-values.yaml) | gRPC container/service port 9082 -> 9092 |
| [apps-helm-charts/super-sof/velocity-and-fraud-detection-service/Chart.yaml](../apps-helm-charts/super-sof/velocity-and-fraud-detection-service/Chart.yaml) | `name: velocity-fraud-service` -> `name: velocity-and-fraud-detection-service` |

### 13.2. Next round (deferred)

1. Add `secret.enabled: true` block with `stringData.DB_USERNAME` / `stringData.DB_PASSWORD` to all 8 service charts
2. Add `container.envFromSecret.enabled: true` and `name: <service-name>` per [base/values.yaml](../apps-helm-charts/base/values.yaml) lines 41-43
3. Replace `configMap.data.application.properties` stub with the per-service body from §12
4. Decide on Vault migration strategy (sealed secrets, ESO, etc.)
5. Create `balance-and-financial-reporting-service` Helm chart
6. Decide whether `sof-ledger-test-producer` needs a Helm chart

---

## 14. App Properties Action Items (developer-side)

These are one-line port changes in `src/main/resources/application.properties` to align with the wiki. Tracked as developer tickets per repo:

- `ledger-service`: `grpc.server.port=${GRPC_SERVER_PORT:9092}` (was `9082`)
- `debit-transaction-service`: `grpc.server.port=${DEBIT_GRPC_SERVER_PORT:${GRPC_SERVER_PORT:9096}}` (was `9086`)
- `payment-notification-service`: enable gRPC server `grpc.server.port=${GRPC_SERVER_PORT:9095}` (currently `-1`)
- `sof-api-gateway-transformers`: `server.port=${SERVER_PORT:8110}` (was `8080`)

Until these happen, the apps will still bind to their old ports unless the env vars in §12 override them. Once the §12 ConfigMap content is applied, the env vars will steer all services to the wiki-aligned ports regardless of the in-jar default.

---

## 15. Environment Wiring Diagram (super-sof-test)

```mermaid
flowchart LR
    subgraph cluster [super-sof-test namespace]
        cm[ConfigMap<br/>application.properties<br/>NEXT ROUND] -->|"mount /config/application.properties"| pod[Service Pod]
        sec[Secret<br/>DB_USERNAME, DB_PASSWORD<br/>NEXT ROUND] -->|envFrom| pod
        pod -->|"gRPC svc DNS"| peer[Other super-sof Service]
    end
    pod -->|"JDBC"| ext[("External Oracle<br/>11.95.0.209:1523/orcl")]
    kafka["Kafka NOT YET"] -.->|deferred| pod
    redis["Redis NOT YET"] -.->|deferred| pod
```
