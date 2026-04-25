---
name: Super-SOF CI/CD Pipeline
overview: Complete GitLab CI/CD pipeline for all 16 super-sof repos. Covers service pipelines, library pipelines (sof-core + shared-kernel), Dockerfile, Nexus integration, and stage-aware promotion. Aligned with Snippet 10 branch/versioning strategy.
todos:
  - id: fix-prepare
    content: Fix `01-prepare/prepare.yml` - tag-based versioning, Groovy parsing, build-info.json
    status: pending
  - id: fix-sof-core-prepare
    content: Fix `01-prepare/sof-core-prepare.yml` - tag-based versioning, remove develop-only rule
    status: pending
  - id: fix-build
    content: Fix `02-build/build.yml` - add `./` prefix, add `-PbuildVersion`, pass build-info.json
    status: pending
  - id: fix-sof-core-build
    content: Fix `02-build/sof-core-build.yml` - remove develop-only rule, add version injection
    status: pending
  - id: fix-main-pipeline
    content: Fix `.super-sof.gitlab-ci.yml` - change `superinclude` to `include`
    status: pending
  - id: fix-sof-core-pipeline
    content: Fix `.sof-core.gitlab-ci.yml` - add nexus publish include
    status: pending
  - id: fix-sof-core-nexus
    content: Fix `04-publish/sof-core-nexus-publish.yml` - uncomment publish command, fix module names
    status: pending
  - id: create-notify
    content: Create `05-notify/notify_idp.yml` - stage-aware IDP notification
    status: pending
  - id: create-shared-kernel-pipeline
    content: Create `.shared-kernel.gitlab-ci.yml` + shared-kernel prepare/build/nexus-publish
    status: pending
  - id: update-build-gradle-services
    content: Update build.gradle in all 10 services - version property + Nexus repos
    status: pending
  - id: update-build-gradle-libs
    content: Update build.gradle in sof-core + shared-kernel - Nexus publishing block
    status: pending
  - id: remove-operator-publish
    content: Remove or disable `04-publish/publish_operator.yml` (copied from revamp-gw, not needed)
    status: pending
isProject: false
---

# Super-SOF CI/CD Pipeline

## Context

- **16 Total Repos** in the `super-sof/` GitLab group
- **10 Repos with source code** (ready for pipelines with varying levels of small changes)
- **6 Empty repos** (cloned but no source yet -- future development)
- **2 Shared libraries**: `sof-core` (gRPC stubs) + `shared-kernel` (Kafka + outbox + security)
- **Tech Stack**: Java 21, Spring Boot 3.x, Gradle, Oracle, gRPC, Kafka
- **Reference Pipeline**: [gitlab-ci-files/revamp-gw/.revamp-gw.gitlab-ci.yml](gitlab-ci-files/revamp-gw/.revamp-gw.gitlab-ci.yml)
- **Branch Strategy**: [Snippet 10 - 10/README.md](10/README.md)

---

## 0. Full Repo Inventory & Readiness Assessment

### 0.1. Repos WITH Source Code (10 repos)

#### Tier 1: Ready for pipeline NOW (standard services using `.super-sof.gitlab-ci.yml`)

| # | Repo | Spring Boot | gRPC | Kafka | sof-core dep | Ports | Small Changes Needed |
|---|------|-------------|------|-------|-------------|-------|---------------------|
| 1 | `merchant-configuration-service` | 3.4.3 | server | no | yes | 8080/9090 | build.gradle: version + Nexus repos |
| 2 | `account-management-service` | 3.4.3 | server | no | yes | 8081/9091 | build.gradle: version + Nexus repos (has includeBuild for sof-core -- OK, auto-disabled in CI) |
| 3 | `config-server` | 3.4.3 | no | yes (Redis+Kafka) | yes | 8080 | build.gradle: version + Nexus repos |
| 4 | `debit-transaction-service` | 3.4.3 | server+client | yes | yes | 8080/9090 | build.gradle: version + Nexus repos (has includeBuild for sof-core -- OK) |
| 5 | `payment-notification-service` | 3.4.3 | client | yes | yes | 8080 | build.gradle: version + Nexus repos |
| 6 | `ledger-service` | **3.2.2** | consumer | yes (Kafka consumer) | yes | 8082/9082 | build.gradle: version + Nexus repos. **Note**: Spring Boot 3.2.2 (older than others at 3.4.3) -- works fine, just flagging |

#### Tier 2: Ready but need special handling

| # | Repo | Type | Issue | Pipeline File |
|---|------|------|-------|---------------|
| 7 | `sof-api-gateway-transformers` | Spring Cloud Gateway app | Depends on `com.fawry.platform:fawry-api-gateway-starter:1.0.0` + `fawry-gateway-transformation-api:1.0.0` from `mavenLocal()`. **These need to be available in Nexus or another repo for CI to build.** | `.super-sof.gitlab-ci.yml` |
| 8 | `sof-ledger-test-producer` | Test utility | Internal test tool. Does it need a full pipeline (image + deploy) or just build/test? Does NOT depend on sof-core. | `.super-sof.gitlab-ci.yml` (if deploying) |

#### Tier 3: Shared Libraries (need library pipeline, NOT Docker image)

| # | Repo | Modules | Current Publishing | Pipeline File |
|---|------|---------|-------------------|---------------|
| 9 | `sof-core` | single module (`com.fawry.sof:sof-core`) | `publishToMavenLocal` only | `.sof-core.gitlab-ci.yml` |
| 10 | `shared-kernel` | multi-module: `core-security` + `core-message` (`com.fawry.shared.kernel:*`) | `publishToMavenLocal` only, no remote registry | **NEW**: `.shared-kernel.gitlab-ci.yml` |

### 0.2. Repos WITHOUT Source Code (6 repos -- empty clones)

These repos exist on GitLab but have no source code checked out. Pipelines cannot be written until code is pushed.

| # | Repo | Status |
|---|------|--------|
| 11 | `balance-and-financial-reporting-service` | empty clone (only `.git/`) |
| 12 | `payment-validation-service` | empty clone (only `.git/`) |
| 13 | `refund-service` | empty clone (only `.git/`) |
| 14 | `reversal-service` | empty clone (only `.git/`) |
| 15 | `settlement-and-reconciliation-service` | empty clone (only `.git/`) |
| 16 | `terminal-management-service` | empty clone (only `.git/`) |

### 0.3. Dependency Graph

```
                    Maven Central (proxy via Nexus)
                              |
                    +---------+---------+
                    |                   |
                sof-core          shared-kernel
              (gRPC stubs)      (Kafka + Outbox)
                    |                   |
        +-----------+-----------+       | (not yet consumed,
        |     |     |     |     |       |  but will be by
        v     v     v     v     v       |  services that use
       MCS   AMS   CS    DTS   PNS     |  Kafka outbox)
                                        |
                    +-------------------+
                    |
                ledger-service (likely first consumer)

    sof-api-gateway-transformers
        |
        +--- fawry-api-gateway-starter:1.0.0      (WHERE?)
        +--- fawry-gateway-transformation-api:1.0.0 (WHERE?)

    MCS  = merchant-configuration-service
    AMS  = account-management-service
    CS   = config-server
    DTS  = debit-transaction-service
    PNS  = payment-notification-service
```

---

## 0.4. Nexus Repository Setup

**User will create 2 Nexus repos:**

| Nexus Repo | Type | Purpose |
|---|---|---|
| `super-sof-proxy` (or similar) | **proxy** | Proxies Maven Central -- all services resolve external deps through this |
| `super-sof-releases` (or similar) | **hosted** | Upload `sof-core` (and eventually `shared-kernel`) -- consumed by services |

**Required `build.gradle` repository block for all services:**
```groovy
repositories {
    maven {
        name = 'SuperSofReleases'
        url = uri("https://nexus.zone10.fawry.io/repository/super-sof-releases/")
        credentials {
            username = findProperty('NexusUsername') ?: ''
            password = findProperty('NexusPassword') ?: ''
        }
    }
    maven {
        name = 'SuperSofProxy'
        url = uri("https://nexus.zone10.fawry.io/repository/super-sof-proxy/")
    }
    mavenLocal()  // keep for local dev, CI won't have ~/.m2
}
```

**Required `build.gradle` publishing block for sof-core + shared-kernel:**
```groovy
publishing {
    repositories {
        maven {
            name = 'SuperSofReleases'
            url = uri("https://nexus.zone10.fawry.io/repository/super-sof-releases/")
            credentials {
                username = findProperty('NexusUsername') ?: ''
                password = findProperty('NexusPassword') ?: ''
            }
        }
    }
}
```

CI passes credentials via: `-PNexusUsername=$NEXUS_USERNAME -PNexusPassword=$NEXUS_PASSWORD`

---

## 1. How the Pipeline Maps to the Branch Strategy

The strategy defines 5 branch types and 4 version stages (alpha, beta, rc, production). The pipeline enforces two core rules from section 3.4:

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

Per section 3.6.1, each version stage maps to specific environments:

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

**Pipeline jobs that run on feature branch push**: Prepare, Build only
**Optional manual job**: Publish Feature Image (SHA-tagged, for QA testing)

### 2.2. Release Promotion (Section 3.5.2)

This is the main flow, showing the full journey from alpha to production:

```
Step 1: Create release branch
     |
     Release Manager creates release/1.2 from main
     Push triggers: Prepare + Build + SAST (validates code compiles, no security issues)
     No publish (no tag yet)
     |
Step 2: Merge features
     |
     MR feature/STORY-123 --> release/1.2 (push triggers Build + SAST again)
     MR feature/STORY-456 --> release/1.2
     |
Step 3: Release cut -- declare alpha.1
     |
     Release Manager tags: git tag v1.2.0-alpha.1 && git push origin v1.2.0-alpha.1
     |
     +---> Prepare: VERSION=1.2.0-alpha.1
     +---> Build:   gradle bootJar -PbuildVersion=1.2.0-alpha.1
     +---> SAST:    static analysis
     +---> Publish: harbor99.fawry.io/super-sof/<service>/openshift:1.2.0-alpha.1
     +---> Container Scan: scans the published image
     +---> Notify IDP: [MANUAL] environments=["testing","regression"]
     |                  RM clicks --> IDP deploys 1.2.0-alpha.1 to testing + regression
     |
Step 4: Stabilize (bug fixes on release/1.2)
     |
     bugfix/BUG-789 --> MR into release/1.2
     More alpha tags as bugs are fixed: v1.2.0-alpha.2, v1.2.0-alpha.3, v1.2.0-alpha.4
     Each tag: Build + Publish + Notify(testing,regression)
     |
Step 5: Promote to Beta
     |
     QA + RM sign off alpha --> RM tags: v1.2.0-beta.1
     +---> Same pipeline: Build + Publish + Notify IDP [MANUAL] environments=["uat"]
     |                     RM clicks --> IDP deploys 1.2.0-beta.1 to UAT
     |
     Fix beta bugs --> v1.2.0-beta.2, v1.2.0-beta.3
     |
Step 6: Promote to RC
     |
     UAT team + RM sign off beta --> RM tags: v1.2.0-rc.1
     +---> Same pipeline: Build + Publish + Notify IDP [MANUAL] environments=["pilot"]
     |                     RM clicks --> IDP deploys 1.2.0-rc.1 to pilot/preprod
     |
     Fix critical issues --> v1.2.0-rc.2
     |
Step 7: Production release
     |
     UAT team + Product + RM sign off RC --> RM tags: v1.2.0 (on release/1.2 branch)
     +---> Same pipeline: Build + Publish + Notify IDP [MANUAL] environments=["production"]
     |                     RM clicks --> IDP deploys 1.2.0 to production
     |
Step 8: Merge release to main
     |
     MR release/1.2 --> main (no squash, no rebase)
     Back-merge main into any active release branches
     Delete release/1.2
```

### 2.3. Hotfix (Section 3.5.3)

```
Production issue detected (P0/critical)
     |
     v
Release Manager creates hotfix/1.2.1 from main (z = next patch)
     |
     +---> Push triggers: Prepare + Build (VERSION=0.0.0-dev.<SHA>)
     |
Developer applies minimal fix on hotfix/1.2.1
     |
     +---> Push triggers: Prepare + Build (code compiles, tests pass)
     |
Review + regression tests pass --> RM tags: v1.2.1
     |
     +---> Prepare: VERSION=1.2.1
     +---> Build:   gradle bootJar -PbuildVersion=1.2.1
     +---> Publish: harbor99.fawry.io/super-sof/<service>/openshift:1.2.1
     +---> Notify IDP: [MANUAL] environments=["production"]
     |                  RM clicks --> IDP deploys 1.2.1 to production
     |
MR hotfix/1.2.1 --> main
Back-merge to active release branches if needed
Delete hotfix/1.2.1
```

### 2.4. Bugfix on Release Branch (Section 3.5.4)

```
Bug found during alpha/beta testing on release/1.2
     |
     v
Developer creates bugfix/BUG-101-fix-null-pointer from release/1.2
     |
     +---> Push triggers: Prepare + Build (VERSION=0.0.0-dev.<SHA>)
     |
Fix the bug, open MR into release/1.2 (with root-cause summary + Azure link)
     |
     +---> MR pipeline: Prepare + Build
     |
Merge into release/1.2 --> RM tags next alpha/beta version
     (e.g. v1.2.0-alpha.5 which triggers full publish pipeline)
```

### 2.5. Release Train -- Multiple Services (Section 4)

When releasing multiple super-sof services together:

```
Release Train: RT-2026.04

release-manifest.yaml:
  release_id: "RT-2026.04"
  projects:
    - merchant-configuration-service: v1.2.0
    - account-management-service: v1.0.0
    - ledger-service: v1.1.0

Deploy order (dependency-aware):
  1. sof-core (if updated) -- shared proto stubs
  2. shared-kernel (if updated) -- Kafka + outbox
  3. merchant-configuration-service -- no service deps
  4. account-management-service -- depends on merchant-config via gRPC
  5. ledger-service -- depends on account-management via gRPC
```

Each service is tagged independently, each pipeline runs independently, but the Release Manager coordinates the train and deploys in dependency order.

---

## 3. Pipeline Stage Details

### 3.1. Prepare Stage

**File**: `01-prepare/prepare.yml`

Current bugs in the existing file:
- Reads `settings.gradle.kts` but ALL services use `settings.gradle` (Groovy syntax with single quotes)
- Reads version from `gradle.properties` but most services DON'T have `gradle.properties` -- and the strategy says version MUST come from Git tags
- No `build-info.json` generation

New logic:

```bash
# Version from Git tag (strip v prefix) or dev SHA for branches
if [ -n "$CI_COMMIT_TAG" ]; then
  VERSION=$(echo "$CI_COMMIT_TAG" | sed 's/^v//')
else
  VERSION="0.0.0-dev.${CI_COMMIT_SHORT_SHA}"
fi

# App name from settings.gradle (Groovy: rootProject.name = 'foo')
APPLICATION_NAME=$(grep "rootProject.name" settings.gradle | sed "s/.*'\\(.*\\)'.*/\\1/")

# Generate build-info.json (section 5.6 of strategy)
cat > build-info.json <<BUILDEOF
{
  "version": "${VERSION}",
  "git_commit": "${CI_COMMIT_SHA}",
  "git_branch": "${CI_COMMIT_BRANCH:-${CI_COMMIT_TAG}}",
  "build_id": "${CI_PIPELINE_ID}",
  "build_time": "$(date -u +%Y-%m-%dT%H:%M:%SZ)",
  "pipeline_url": "${CI_PIPELINE_URL}"
}
BUILDEOF
```

Exports as dotenv: `APPLICATION_NAME`, `VERSION`, `APPLICATION_VERSION`
Artifacts: `build-info.json`

### 3.2. Build Stage

**File**: `02-build/build.yml`

Current bugs in the existing file:
- Uses `gradlew` without `./` prefix
- No version injection via `-PbuildVersion`
- Missing `build-info.json` in artifacts

```yaml
script:
  - chmod +x ./gradlew
  - ./gradlew bootJar --no-daemon --stacktrace -PbuildVersion=${VERSION}
artifacts:
  paths:
    - build/libs/*.jar
    - build-info.json
```

The `-PbuildVersion=${VERSION}` injects the version into the JAR. This requires a small prerequisite change in each service's `build.gradle` (see section 5 below).

### 3.3. SAST

**File**: `03-security/sast.yml` -- **already correct**, no changes needed.

### 3.4. Publish OpenShift Image

**File**: `04-publish/publish_openshift_image.yml`

Two jobs:

**a) Publish Versioned Image (automatic on tags)**
- Rule: `$CI_COMMIT_TAG =~ /^v/`
- Image: `harbor99.fawry.io/super-sof/<service>/openshift:<VERSION>`
- Injects artifact metadata as Docker build args per strategy section 5.6:

```bash
docker build \
  --build-arg VERSION=${VERSION} \
  --build-arg GIT_COMMIT=${CI_COMMIT_SHA} \
  --build-arg BUILD_TIME=$(date -u +%Y-%m-%dT%H:%M:%SZ) \
  -t ${FULL_IMAGE}:${VERSION} .
```

**b) Publish Feature Image (manual on feature/bugfix/hotfix branches)**
- Rule: `$CI_COMMIT_BRANCH =~ /^(feature|bugfix|hotfix)\//` with `when: manual`
- Image: `harbor99.fawry.io/super-sof/<service>/openshift:sha-${CI_COMMIT_SHORT_SHA}`
- Purpose: allows developers to deploy to feature QA environments (section 3.5.1 step 3)

### 3.5. Container Scan

**File**: `03-security/container_scan.yml` -- **already correct**, no changes needed.

### 3.6. Notify IDP

**File**: `05-notify/notify_idp.yml` -- **DOES NOT EXIST YET** (referenced in `.super-sof.gitlab-ci.yml` but never created)

The core innovation vs revamp-gw: each tag pattern unlocks only the appropriate environments:

```yaml
rules:
  - if: $CI_COMMIT_TAG =~ /^v\d+\.\d+\.\d+-alpha\./
    variables: { ENVIRONMENTS: '["testing","regression"]' }
    when: manual
  - if: $CI_COMMIT_TAG =~ /^v\d+\.\d+\.\d+-beta\./
    variables: { ENVIRONMENTS: '["uat"]' }
    when: manual
  - if: $CI_COMMIT_TAG =~ /^v\d+\.\d+\.\d+-rc\./
    variables: { ENVIRONMENTS: '["pilot"]' }
    when: manual
  - if: $CI_COMMIT_TAG =~ /^v\d+\.\d+\.\d+$/
    variables: { ENVIRONMENTS: '["production"]' }
    when: manual
```

This enforces: "same artifact, new environment" and "Release Manager is accountable for the release gate."

### 3.7. Dockerfile

**File**: `Dockerfile` -- **already exists** and matches revamp-gw. Only addition: `build-info.json` copy + metadata ARGs.

Current Dockerfile is identical to revamp-gw. Updated version adds build metadata:

```dockerfile
FROM harbor99.fawry.io/devops/ubi9/openjdk-21-runtime:1.24-2.1771324986

ARG VERSION=0.0.0-SNAPSHOT
ARG GIT_COMMIT=unknown
ARG BUILD_TIME=unknown

ENV TZ="Africa/Cairo" \
    LANG="en_US.UTF-8" \
    APP_VERSION=${VERSION} \
    GIT_COMMIT=${GIT_COMMIT} \
    BUILD_TIME=${BUILD_TIME} \
    JAVA_OPTS="-XX:+UseG1GC -XX:MaxRAMPercentage=75.0 -XX:+UseContainerSupport -Djava.security.egd=file:/dev/./urandom -Doracle.jdbc.timezoneAsRegion=false"

USER root

RUN mkdir -p /app /data /var/log \
 && chgrp -R 0 /app /tmp /data /var/log \
 && chmod -R g=u /app /tmp \
 && chmod -R g+rwX /data /var/log

COPY build/libs/*.jar /app/app.jar
COPY build-info.json /app/build-info.json

RUN chgrp 0 /app/app.jar /app/build-info.json \
 && chmod g=u /app/app.jar /app/build-info.json

WORKDIR /app
USER 1001
EXPOSE 8080

ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/app.jar"]
```

This means every running container can report its version:
- `echo $APP_VERSION` --> `1.2.0-alpha.3`
- `cat /app/build-info.json` --> full build metadata

### 3.8. Publish Operator Image

**File**: `04-publish/publish_operator.yml` -- **should be REMOVED or disabled**. It was copied from revamp-gw and still references `billing-service` and `gateway/` image path. Super-sof services don't need operator images.

---

## 4. Key Differences from revamp-gw

| Aspect | revamp-gw | super-sof (new) |
|---|---|---|
| Version source | `gradle.properties` + branch suffix | Git tag (strip `v` prefix) -- per section 3.4.1 |
| Publish trigger | `release/*` branches + tags | Tags only (`v*`) -- per "deployment from tag" rule 3.4.2 |
| Feature image | Not supported | Manual publish with `sha-<SHA>` tag -- per promotion table 3.6.1 |
| Notify environments | All envs on tag, testing+regression on branch | Stage-aware: alpha/beta/rc/prod each unlock specific envs -- per 3.6.1 |
| Artifact metadata | None | VERSION, GIT_COMMIT, BUILD_TIME injected into image -- per 5.6 |
| build-info.json | None | Generated in Prepare, embedded in image -- per 5.6 |
| Operator image | Yes (billing-service) | Not needed |
| Settings file | `settings.gradle.kts` (Kotlin) | `settings.gradle` (Groovy) |
| Image path | `gateway/$CI_PROJECT_NAME` | `super-sof/$CI_PROJECT_NAME` |
| Dependencies | Nexus `Gateway` repo | Nexus `super-sof-releases` + `super-sof-proxy` |
| Shared libs | `fawry-gateway-platform` (1 lib) | `sof-core` + `shared-kernel` (2 libs) |
| Rollback | Not defined | Redeploy previous production tag -- per 3.4.3 |

---

## 5. Prerequisite: Service `build.gradle` Changes

### 5.1. Version Injection (ALL services)

Each service's `build.gradle` currently has:
```groovy
version = '1.0.0-SNAPSHOT'
```

This should become:
```groovy
version = findProperty('buildVersion') ?: '0.0.0-SNAPSHOT'
```

And the CI Build step passes `-PbuildVersion=${VERSION}`. This ensures:
- **Local dev**: version defaults to `0.0.0-SNAPSHOT` (placeholder, no version bumps in feature branches)
- **CI tag build**: version comes from Git tag via the Prepare stage (e.g. `1.2.0-alpha.1`)

### 5.2. Nexus Repository (ALL services that depend on sof-core)

Current (all services):
```groovy
repositories {
    mavenCentral()
    mavenLocal()
}
```

Updated:
```groovy
repositories {
    maven {
        name = 'SuperSofReleases'
        url = uri("https://nexus.zone10.fawry.io/repository/super-sof-releases/")
        credentials {
            username = findProperty('NexusUsername') ?: ''
            password = findProperty('NexusPassword') ?: ''
        }
    }
    maven {
        name = 'SuperSofProxy'
        url = uri("https://nexus.zone10.fawry.io/repository/super-sof-proxy/")
    }
    mavenLocal()
}
```

### 5.3. Services Requiring This Change

| Repo | version line | Has sof-core dep | Has gradle.properties |
|------|-------------|-------------------|----------------------|
| `merchant-configuration-service` | `version = '1.0.0-SNAPSHOT'` | yes | no |
| `account-management-service` | `version = '1.0.0-SNAPSHOT'` | yes | no |
| `config-server` | `version = '1.0.0-SNAPSHOT'` | yes | no |
| `debit-transaction-service` | `version = '1.0.0-SNAPSHOT'` | yes | yes (jvmargs only) |
| `payment-notification-service` | `version = '1.0.0-SNAPSHOT'` | yes | no |
| `ledger-service` | `version = '1.0.0-SNAPSHOT'` | yes | no |
| `sof-api-gateway-transformers` | `version = '1.0.0-SNAPSHOT'` | no (uses fawry-platform) | no |
| `sof-ledger-test-producer` | `version = '1.0.0-SNAPSHOT'` | no | no |

### 5.4. Library Publishing (sof-core)

`sof-core/build.gradle` currently publishes to `mavenLocal` only. Need to add Nexus publishing:

```groovy
publishing {
    publications {
        mavenJava(MavenPublication) {
            from components.java
            groupId = 'com.fawry.sof'
            artifactId = 'sof-core'
        }
    }
    repositories {
        maven {
            name = 'SuperSofReleases'
            url = uri("https://nexus.zone10.fawry.io/repository/super-sof-releases/")
            credentials {
                username = findProperty('NexusUsername') ?: ''
                password = findProperty('NexusPassword') ?: ''
            }
        }
    }
}
```

### 5.5. Library Publishing (shared-kernel)

`shared-kernel/build.gradle` currently has:
```groovy
publishing {
    // publishToMavenLocal only (per platform choice). No remote repo block by design.
}
```

Need to add the same Nexus repository block inside the `subprojects` publishing closure.

---

## 6. Pipeline Entry Points

### 6.1. Service Pipeline: `.super-sof.gitlab-ci.yml`

**Bug**: Current file says `superinclude:` instead of `include:` (typo)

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

Each service repo `.gitlab-ci.yml`:
```yaml
include:
  - project: 'devops/ci-cd/gitlab-ci-files'
    ref: main
    file: 'super-sof/.super-sof.gitlab-ci.yml'
```

### 6.2. sof-core Library Pipeline: `.sof-core.gitlab-ci.yml`

**Bug**: Current file doesn't include the Nexus publish step.

```yaml
include:
  - local: Common/variables.yml
  - local: 'super-sof/00-init/variables.yml'
  - local: 'super-sof/00-init/stages.yml'
  - local: 'super-sof/01-prepare/sof-core-prepare.yml'
  - local: 'super-sof/02-build/sof-core-build.yml'
  - local: 'super-sof/04-publish/sof-core-nexus-publish.yml'
```

### 6.3. shared-kernel Library Pipeline: `.shared-kernel.gitlab-ci.yml` (NEW)

```yaml
include:
  - local: Common/variables.yml
  - local: 'super-sof/00-init/variables.yml'
  - local: 'super-sof/00-init/stages.yml'
  - local: 'super-sof/01-prepare/shared-kernel-prepare.yml'
  - local: 'super-sof/02-build/shared-kernel-build.yml'
  - local: 'super-sof/04-publish/shared-kernel-nexus-publish.yml'
```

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

## 8. Existing Pipeline Files -- Bug Report

All files in `gitlab-ci-files/super-sof/` with current status:

| File | Current Status | Bugs / Issues |
|---|---|---|
| `00-init/stages.yml` | **OK** | No changes needed |
| `00-init/variables.yml` | **OK** | No changes needed |
| `.super-sof.gitlab-ci.yml` | **BUG** | Says `superinclude:` instead of `include:` (typo). Also includes `publish_operator.yml` which is wrong. |
| `.sof-core.gitlab-ci.yml` | **BUG** | Missing `sof-core-nexus-publish.yml` include. Only runs on `develop` branch (should also run on tags). |
| `01-prepare/prepare.yml` | **BUG** | 1) Reads `gradle.properties` for version -- most services don't have it. 2) Reads `settings.gradle.kts` -- services use `settings.gradle` (Groovy). 3) No `build-info.json`. |
| `01-prepare/sof-core-prepare.yml` | **BUG** | 1) VERSION hardcoded to `1.0.0-SNAPSHOT-${CI_PIPELINE_ID}` instead of from tags. 2) Only runs on `develop` branch. |
| `02-build/build.yml` | **BUG** | 1) Uses `gradlew` without `./` prefix. 2) No version injection via `-PbuildVersion`. 3) Missing `build-info.json` in artifacts. |
| `02-build/sof-core-build.yml` | **BUG** | Only runs on `develop` branch. No version injection. |
| `03-security/sast.yml` | **OK** | No changes needed |
| `03-security/container_scan.yml` | **OK** | No changes needed |
| `04-publish/publish_openshift_image.yml` | **OK-ish** | Works but doesn't pass build-arg metadata. Needs minor update. |
| `04-publish/publish_operator.yml` | **REMOVE** | Copied from revamp-gw, references `billing-service` and `gateway/` path. Not needed for super-sof. |
| `04-publish/sof-core-nexus-publish.yml` | **BUG** | 1) Publish command is **commented out**. 2) Module names in echo are wrong (says "shared-domain, shared-util" -- those are revamp-gw modules). 3) Rule uses `release/*` tag pattern -- need to align. |
| `Dockerfile` | **OK** | Same as revamp-gw, works. Can optionally add build-info.json COPY. |
| `05-notify/notify_idp.yml` | **MISSING** | Referenced in `.super-sof.gitlab-ci.yml` but file was never created. |

---

## 9. Files Summary -- Full Action List

### Existing files to FIX:

| File | Action | What to Fix |
|---|---|---|
| `.super-sof.gitlab-ci.yml` | **Fix** | `superinclude` → `include`, remove operator publish |
| `.sof-core.gitlab-ci.yml` | **Fix** | Add nexus publish include, fix branch rules |
| `01-prepare/prepare.yml` | **Fix** | Tag-based version, Groovy parsing, build-info.json |
| `01-prepare/sof-core-prepare.yml` | **Fix** | Tag-based version, remove develop-only |
| `02-build/build.yml` | **Fix** | `./gradlew`, `-PbuildVersion`, build-info.json artifact |
| `02-build/sof-core-build.yml` | **Fix** | Remove develop-only, add version injection |
| `04-publish/publish_openshift_image.yml` | **Fix** | Add `--build-arg` metadata |
| `04-publish/sof-core-nexus-publish.yml` | **Fix** | Uncomment publish, fix module names, fix credentials |

### New files to CREATE:

| File | Action | Purpose |
|---|---|---|
| `05-notify/notify_idp.yml` | **Create** | Stage-aware IDP notification (alpha/beta/rc/prod) |
| `.shared-kernel.gitlab-ci.yml` | **Create** | shared-kernel pipeline entry point |
| `01-prepare/shared-kernel-prepare.yml` | **Create** | Prepare for shared-kernel (multi-module) |
| `02-build/shared-kernel-build.yml` | **Create** | Build shared-kernel modules |
| `04-publish/shared-kernel-nexus-publish.yml` | **Create** | Publish shared-kernel to Nexus |

### Files to REMOVE:

| File | Action | Reason |
|---|---|---|
| `04-publish/publish_operator.yml` | **Remove** | Copied from revamp-gw, references billing-service, not applicable |

---

## 10. All Impacted Repos

### Service Repos (use `.super-sof.gitlab-ci.yml`)

| Repo | Pipeline File | Ports | Dependencies | Status |
|---|---|---|---|---|
| `super-sof/merchant-configuration-service` | `.super-sof.gitlab-ci.yml` | REST 8080 + gRPC 9090 | sof-core | **READY** -- needs build.gradle change |
| `super-sof/account-management-service` | `.super-sof.gitlab-ci.yml` | REST 8081 + gRPC 9091 | sof-core | **READY** -- needs build.gradle change |
| `super-sof/config-server` | `.super-sof.gitlab-ci.yml` | REST 8080 | sof-core, Redis | **READY** -- needs build.gradle change |
| `super-sof/debit-transaction-service` | `.super-sof.gitlab-ci.yml` | REST 8080 + gRPC 9090 | sof-core | **READY** -- needs build.gradle change |
| `super-sof/payment-notification-service` | `.super-sof.gitlab-ci.yml` | REST 8080 | sof-core | **READY** -- needs build.gradle change |
| `super-sof/ledger-service` | `.super-sof.gitlab-ci.yml` | REST 8082 + gRPC 9082 | sof-core, Kafka | **READY** -- needs build.gradle change (Spring Boot 3.2.2) |
| `super-sof/sof-api-gateway-transformers` | `.super-sof.gitlab-ci.yml` | REST 8080 | fawry-platform libs | **BLOCKED** -- needs fawry-platform deps in Nexus |
| `super-sof/sof-ledger-test-producer` | `.super-sof.gitlab-ci.yml` | REST 8099 | none | **READY** -- test utility, confirm if needs deploy pipeline |

### Library Repos (publish to Nexus, no Docker image)

| Repo | Pipeline File | Coordinates | Consumers | Status |
|---|---|---|---|---|
| `super-sof/sof-core` | `.sof-core.gitlab-ci.yml` | `com.fawry.sof:sof-core` | 6 services | **READY** -- needs Nexus publishing in build.gradle |
| `super-sof/shared-kernel` | `.shared-kernel.gitlab-ci.yml` | `com.fawry.shared.kernel:core-*` | none yet (future) | **READY** -- needs Nexus publishing + new pipeline files |

### Empty Repos (no source code, pipeline not possible yet)

| Repo | Status |
|---|---|
| `super-sof/balance-and-financial-reporting-service` | Empty clone |
| `super-sof/payment-validation-service` | Empty clone |
| `super-sof/refund-service` | Empty clone |
| `super-sof/reversal-service` | Empty clone |
| `super-sof/settlement-and-reconciliation-service` | Empty clone |
| `super-sof/terminal-management-service` | Empty clone |

