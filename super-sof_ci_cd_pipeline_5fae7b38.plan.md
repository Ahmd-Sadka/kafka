---
name: Super-SOF CI/CD Pipeline
overview: Create a complete GitLab CI/CD pipeline for the 3 ready super-sof microservices (Merchant Configuration, Account Management, Ledger), modeled after the revamp-gw pipeline but fully aligned with the company branch/versioning strategy (Snippet 10). Also includes a sof-core platform dependency pipeline.
todos:
  - id: rework-prepare
    content: Rework `01-prepare/prepare.yml` - tag-based versioning, fix settings.gradle parsing (Groovy not Kotlin)
    status: pending
  - id: rework-platform-prepare
    content: Rework `01-prepare/platform-prepare.yml` - update to v* tag format
    status: pending
  - id: create-build
    content: Create `02-build/build.yml` - Gradle bootJar with version injection
    status: pending
  - id: create-platform-build
    content: Create `02-build/platform-build.yml` - Gradle build for sof-core library
    status: pending
  - id: create-sast
    content: Create `03-security/sast.yml` - SAST scanning on main/release/tags
    status: pending
  - id: create-container-scan
    content: Create `03-security/container_scan.yml` - scan published image on tags
    status: pending
  - id: create-publish
    content: Create `04-publish/publish_openshift_image.yml` - build and push Docker image on tags only
    status: pending
  - id: create-platform-nexus
    content: Create `04-publish/platform-nexus.yml` - publish sof-core to Nexus on tags
    status: pending
  - id: create-notify
    content: Create `05-notify/notify_idp.yml` - stage-aware IDP notification (alpha/beta/rc/prod environments)
    status: pending
  - id: create-dockerfile
    content: Create `Dockerfile` - single-stage, UBI9 base, artifact metadata injection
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
- **Reference Pipeline**: `[gitlab-ci-files/revamp-gw/](gitlab-ci-files/revamp-gw/.revamp-gw.gitlab-ci.yml)`
- **Branch Strategy**: [Snippet 10](10/README.md) - release-branch model with semver + stage-based promotion

## How the Pipeline Maps to the Branch Strategy

The branch strategy defines 5 branch types and 4 version stages. The pipeline must enforce that **versions come from Git tags** (never from source code) and that **artifacts are immutable** (build once, promote).

```mermaid
flowchart TB
    subgraph dev [Development - Build and Test Only]
        F["feature/* push"]
        BF["bugfix/* push"]
        HF["hotfix/* push"]
        RP["release/* push (no tag)"]
        MP["main push (merge only)"]
    end

    subgraph release [Release - Build, Publish, Scan, Notify]
        AT["Tag v*-alpha.N"]
        BT["Tag v*-beta.N"]
        RT["Tag v*-rc.N"]
        PT["Tag vX.Y.Z"]
    end

    AT -->|"testing, regression"| QA[QA Environments]
    BT -->|"uat"| UAT[UAT Environment]
    RT -->|"pilot"| PILOT[Pilot Environment]
    PT -->|"production"| PROD[Production]
```



### Trigger Matrix

- **Prepare + Build**: Every push on any branch or tag (always)
- **SAST**: `main`, `release/`*, and tags only
- **Publish OpenShift Image**: Tags only (`v`*)
- **Container Scan**: Tags only (after publish)
- **Notify IDP**: Tags only (manual), with **stage-aware environment mapping**:
  - `v*-alpha.`* --> `["testing","regression"]`
  - `v*-beta.*` --> `["uat"]`
  - `v*-rc.*` --> `["pilot"]`
  - `vX.Y.Z` (no suffix) --> `["production"]`

### Versioning Logic (Prepare Stage)

Per the strategy: "Version not part of source code — derived from Git tag."

- **Tag push** (`v1.2.0-alpha.3`): `VERSION=1.2.0-alpha.3` (strip `v` prefix)
- **Branch push** (any): `VERSION=0.0.0-dev.${CI_COMMIT_SHORT_SHA}` (for CI build purposes only, never published)

## Key Differences from revamp-gw


| Aspect              | revamp-gw                                             | super-sof (new)                                      |
| ------------------- | ----------------------------------------------------- | ---------------------------------------------------- |
| Version source      | `gradle.properties` + branch suffix                   | Git tag (strip `v` prefix)                           |
| Publish trigger     | `release/`* branches + tags                           | Tags only (`v*`)                                     |
| Notify environments | All envs on tag, testing/regression on release branch | Stage-aware: alpha/beta/rc/prod map to specific envs |
| Operator image      | Yes (billing-service)                                 | No (not needed yet)                                  |
| Settings file       | `settings.gradle.kts` (Kotlin)                        | `settings.gradle` (Groovy)                           |
| Image path          | `gateway/$CI_PROJECT_NAME`                            | `super-sof/$CI_PROJECT_NAME`                         |
| Dockerfile base     | Downloaded from CI repo at build time                 | Downloaded from CI repo at build time (same pattern) |


## Files to Create / Modify

All files live under `[gitlab-ci-files/super-sof/](gitlab-ci-files/super-sof/)`.

### Already Done (keep as-is)

- `[00-init/stages.yml](gitlab-ci-files/super-sof/00-init/stages.yml)` -- stages are correct
- `[00-init/variables.yml](gitlab-ci-files/super-sof/00-init/variables.yml)` -- variables are correct (IMAGE_PATH, NEXUS_URL already set for super-sof)

### 1. Rework: `01-prepare/prepare.yml` (service pipeline)

**Current problems:**

- Reads `settings.gradle.kts` but services use `settings.gradle` (Groovy syntax with single quotes)
- Reads version from `gradle.properties` but services have version in `build.gradle` -- the new strategy says version MUST come from Git tags

**New logic:**

```bash
# Version from tag or dev SHA
if [ -n "$CI_COMMIT_TAG" ]; then
  VERSION=$(echo "$CI_COMMIT_TAG" | sed 's/^v//')
else
  VERSION="0.0.0-dev.${CI_COMMIT_SHORT_SHA}"
fi
# App name from settings.gradle (Groovy: rootProject.name = 'foo')
APPLICATION_NAME=$(grep "rootProject.name" settings.gradle | sed "s/.*'\\(.*\\)'.*/\\1/")
```

### 2. Rework: `01-prepare/platform-prepare.yml` (sof-core pipeline)

**Current problem:** Reads version from `CI_COMMIT_TAG` with `cut -d'/' -f2-` (assumes `release/x.y` tag format), but new strategy uses `v`* tags.

**New logic:** Same as services -- strip `v` prefix from tag.

### 3. New: `02-build/build.yml`

Gradle bootJar with version injection from the Prepare stage:

```yaml
script:
  - gradle bootJar --no-daemon -Pversion=${VERSION}
artifacts:
  paths:
    - build/libs/*.jar
rules:
  - when: on_success
```

### 4. New: `02-build/platform-build.yml`

Gradle build for sof-core (no bootJar -- it's a library).

### 5. New: `03-security/sast.yml`

Include Common SAST. Runs on `main`, `release/*`, and tags. Same pattern as revamp-gw.

### 6. New: `03-security/container_scan.yml`

Scans published OpenShift image. Runs only on tags (`v*`). Same pattern as revamp-gw but with tag-only rules.

### 7. New: `04-publish/publish_openshift_image.yml`

Builds Docker image and pushes to Harbor. Key difference from revamp-gw: **tags only** (not release branches).

```yaml
rules:
  - if: $CI_COMMIT_TAG =~ /^v/
    when: on_success
```

Image: `${HARBOR_99_REPO}/super-sof/${CI_PROJECT_NAME}/openshift:${VERSION}`

### 8. New: `04-publish/platform-nexus.yml`

Publishes sof-core to Nexus. Runs on tags only.

### 9. New: `05-notify/notify_idp.yml`

Stage-aware environment mapping (the core innovation vs revamp-gw):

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

### 10. New: `Dockerfile`

Single-stage Dockerfile (build happens in CI). Uses the same Fawry UBI9 base image as revamp-gw. Injects artifact metadata per Snippet 10 requirements (VERSION, GIT_COMMIT, BUILD_TIME as ENV vars).

### 11. New: `.super-sof.gitlab-ci.yml` (main pipeline entry point)

Includes all the above files in order. This is what each service repo references:

```yaml
include:
  - local: Common/variables.yml
  - local: 'super-sof/00-init/variables.yml'
  - local: 'super-sof/01-prepare/prepare.yml'
  - local: 'super-sof/02-build/build.yml'
  - local: 'super-sof/03-security/sast.yml'
  - local: 'super-sof/04-publish/publish_openshift_image.yml'
  - local: 'super-sof/03-security/container_scan.yml'
  - local: 'super-sof/05-notify/notify_idp.yml'
  - local: 'super-sof/00-init/stages.yml'
```

### 12. New: `.platform-dep.gitlab-ci.yml` (sof-core pipeline entry point)

Separate pipeline for the sof-core shared library: Prepare + Build + Publish to Nexus.

## Prerequisite: Service `build.gradle` Change

Per Snippet 10: "Version not part of source code." Each service's `build.gradle` currently has a hardcoded version:

```groovy
version = '1.0.0-SNAPSHOT'
```

This should become:

```groovy
version = findProperty('buildVersion') ?: '0.0.0-SNAPSHOT'
```

And the CI Build step passes `-PbuildVersion=${VERSION}`. This ensures:

- Local dev: version defaults to `0.0.0-SNAPSHOT` (placeholder)
- CI: version comes from Git tag via the Prepare stage

## Pipeline Flow Visualization

```mermaid
flowchart LR
    subgraph always [All Branches and Tags]
        P[Prepare] --> B[Build]
    end

    subgraph protected [main + release + tags]
        B --> S[SAST]
    end

    subgraph tags_only [Tags Only - v*]
        B --> PUB[Publish Image]
        PUB --> CS[Container Scan]
        PUB --> N[Notify IDP - manual]
    end
```



## Impacted Services

Each of these 3 service repos will reference the pipeline via their `.gitlab-ci.yml`:

```yaml
include:
  - project: 'devops/ci-cd/gitlab-ci-files'
    ref: main
    file: 'super-sof/.super-sof.gitlab-ci.yml'
```

- `https://gitlab.fawry.io/super-sof/merchant-configuration-service`
- `https://gitlab.fawry.io/super-sof/account-management-service`
- `https://gitlab.fawry.io/super-sof/ledger-service`

And `sof-core` references the platform pipeline:

```yaml
include:
  - project: 'devops/ci-cd/gitlab-ci-files'
    ref: main
    file: 'super-sof/.platform-dep.gitlab-ci.yml'
```

