---
name: Super-SOF CI/CD Pipeline
overview: Complete GitLab CI/CD pipeline for super-sof microservices, fully aligned with the company branch/versioning/release strategy (Snippet 10). Includes service pipelines, sof-core platform pipeline, Dockerfile with artifact metadata, and stage-aware promotion to environments.
todos:
  - id: rework-prepare
    content: Rework `01-prepare/prepare.yml` - tag-based versioning, fix settings.gradle parsing (Groovy not Kotlin), add build-info.json generation
    status: pending
  - id: rework-platform-prepare
    content: Rework `01-prepare/platform-prepare.yml` - update to v* tag format, fix APPLICATION_NAME
    status: pending
  - id: create-build
    content: Create `02-build/build.yml` - Gradle bootJar with version injection via -Pversion
    status: pending
  - id: create-platform-build
    content: Create `02-build/platform-build.yml` - Gradle build for sof-core library
    status: pending
  - id: create-sast
    content: Create `03-security/sast.yml` - SAST scanning on main/release/tags
    status: pending
  - id: create-container-scan
    content: Create `03-security/container_scan.yml` - scan published image on tags only
    status: pending
  - id: create-publish
    content: Create `04-publish/publish_openshift_image.yml` - build Docker image with metadata ARGs, push on tags + optional SHA publish for feature branches
    status: pending
  - id: create-platform-nexus
    content: Create `04-publish/platform-nexus.yml` - publish sof-core to Nexus on tags
    status: pending
  - id: create-notify
    content: Create `05-notify/notify_idp.yml` - stage-aware IDP notification (alpha->testing/regression, beta->uat, rc->pilot, prod->production)
    status: pending
  - id: create-dockerfile
    content: Create `Dockerfile` - single-stage, UBI9 base, ARG/ENV for VERSION, GIT_COMMIT, BUILD_TIME per section 5.6
    status: pending
  - id: create-main-pipeline
    content: Create `.super-sof.gitlab-ci.yml` - main pipeline entry point for services
    status: pending
  - id: create-platform-pipeline
    content: Create `.platform-dep.gitlab-ci.yml` - pipeline entry point for sof-core
    status: pending
isProject: false
---

# Super-SOF CI/CD Pipeline

## Context

- **3 Ready Services**: `merchant-configuration-service`, `account-management-service`, `ledger-service`
- **Tech Stack**: Java 21, Spring Boot 3.x, Gradle, Oracle, gRPC, Kafka
- **Shared Dependency**: `sof-core` (gRPC proto stubs, published to Nexus)
- **Reference Pipeline**: [gitlab-ci-files/revamp-gw/.revamp-gw.gitlab-ci.yml](gitlab-ci-files/revamp-gw/.revamp-gw.gitlab-ci.yml)
- **Branch Strategy**: [Snippet 10 - 10/README.md](10/README.md)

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
     +---> Build:   gradle bootJar -Pversion=0.0.0-dev.a1b2c3d  --> build/libs/*.jar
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
     +---> Build:   gradle bootJar -Pversion=1.2.0-alpha.1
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
     +---> Build:   gradle bootJar -Pversion=1.2.1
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
  2. merchant-configuration-service -- no service deps
  3. account-management-service -- depends on merchant-config via gRPC
  4. ledger-service -- depends on account-management via gRPC
```

Each service is tagged independently, each pipeline runs independently, but the Release Manager coordinates the train and deploys in dependency order.

---

## 3. Pipeline Stage Details

### 3.1. Prepare Stage

**File**: `01-prepare/prepare.yml`

Current problems in the existing file:
- Reads `settings.gradle.kts` but services use `settings.gradle` (Groovy syntax with single quotes)
- Reads version from `gradle.properties` but services don't have it -- and the strategy says version MUST come from Git tags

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

```yaml
script:
  - gradle bootJar --no-daemon --stacktrace -Pversion=${VERSION}
artifacts:
  paths:
    - build/libs/*.jar
    - build-info.json
```

The `-Pversion=${VERSION}` injects the version into the JAR. This requires a small prerequisite change in each service's `build.gradle` (see section 5 below).

### 3.3. SAST

**File**: `03-security/sast.yml`

Includes `Common/Security/sast.yml`. Runs on `main`, `release/*`, and tags.
Feature/bugfix branches skip SAST (too noisy for WIP code).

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

**File**: `03-security/container_scan.yml`

Scans the published versioned image. Tags only (`v*`). `allow_failure: true`.

### 3.6. Notify IDP

**File**: `05-notify/notify_idp.yml`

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

**File**: `Dockerfile`

Single-stage (CI does the build), UBI9 base image (same as revamp-gw), with artifact metadata injection per strategy section 5.6:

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

# ... copy JAR and build-info.json, set permissions (OpenShift-compatible user 1001)
COPY build/libs/*.jar /app/app.jar
COPY build-info.json /app/build-info.json
```

This means every running container can report its version:
- `echo $APP_VERSION` --> `1.2.0-alpha.3`
- `cat /app/build-info.json` --> full build metadata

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
| Operator image | Yes (billing-service) | Not needed (Liquibase configured but no migrations yet) |
| Settings file | `settings.gradle.kts` (Kotlin) | `settings.gradle` (Groovy) |
| Image path | `gateway/$CI_PROJECT_NAME` | `super-sof/$CI_PROJECT_NAME` |
| Rollback | Not defined | Redeploy previous production tag -- per 3.4.3 |

---

## 5. Prerequisite: Service `build.gradle` Change

Per section 5.6: "Remove version from source code" and "Gradle: use a placeholder version and inject the real version at build time via `-Pversion=...`"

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

---

## 6. Pipeline Entry Points

### 6.1. Service Pipeline: `.super-sof.gitlab-ci.yml`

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

### 6.2. Platform Pipeline: `.platform-dep.gitlab-ci.yml`

For `sof-core` shared library: Prepare + Build + Publish to Nexus (tags only).

```yaml
include:
  - local: Common/variables.yml
  - local: 'super-sof/00-init/variables.yml'
  - local: 'super-sof/00-init/stages.yml'
  - local: 'super-sof/01-prepare/platform-prepare.yml'
  - local: 'super-sof/02-build/platform-build.yml'
  - local: 'super-sof/04-publish/platform-nexus.yml'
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

## 8. Files Summary

All files in `gitlab-ci-files/super-sof/`:

| File | Action | Purpose |
|---|---|---|
| `00-init/stages.yml` | Keep | Pipeline stages (already correct) |
| `00-init/variables.yml` | Keep | Shared variables (already correct) |
| `01-prepare/prepare.yml` | **Rework** | Tag-based versioning + build-info.json + fix Groovy parsing |
| `01-prepare/platform-prepare.yml` | **Rework** | Update to v* tag format for sof-core |
| `02-build/build.yml` | **Create** | Gradle bootJar with -Pversion injection |
| `02-build/platform-build.yml` | **Create** | Gradle build for sof-core library |
| `03-security/sast.yml` | **Create** | SAST on protected branches + tags |
| `03-security/container_scan.yml` | **Create** | Container scan on tags |
| `04-publish/publish_openshift_image.yml` | **Create** | Versioned image (tags) + SHA image (manual, feature branches) |
| `04-publish/platform-nexus.yml` | **Create** | Publish sof-core to Nexus on tags |
| `05-notify/notify_idp.yml` | **Create** | Stage-aware IDP notification |
| `Dockerfile` | **Create** | UBI9 base, artifact metadata injection |
| `.super-sof.gitlab-ci.yml` | **Create** | Service pipeline entry point |
| `.platform-dep.gitlab-ci.yml` | **Create** | sof-core pipeline entry point |

---

## 9. Impacted Repos

| Repo | Pipeline File | Notes |
|---|---|---|
| `super-sof/merchant-configuration-service` | `.super-sof.gitlab-ci.yml` | REST 8080 + gRPC 9090 |
| `super-sof/account-management-service` | `.super-sof.gitlab-ci.yml` | REST 8081 + gRPC 9091 |
| `super-sof/ledger-service` | `.super-sof.gitlab-ci.yml` | REST 8082 + gRPC 9082, Kafka consumer |
| `super-sof/sof-core` | `.platform-dep.gitlab-ci.yml` | Shared proto stubs, must be published first |

