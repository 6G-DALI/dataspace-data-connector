# GitHub Actions Workflows

## 1. Deploy DALI Testbed Connector

**File:** `deploy-dali-testbed-connector.yml`

### Purpose
Builds and publishes the DALI Testbed Connector Docker image to GitHub Container Registry (ghcr.io).

### Trigger
- **Manual only** (`workflow_dispatch`) - Run on demand from the GitHub Actions UI

### What it does
1. Checks out the repository
2. Sets up Java 17 and Gradle
3. Builds the connector JAR using Gradle: `./gradlew :edc:assemble`
4. Builds Docker image using `connector.dockerfile` for `linux/amd64`
5. Pushes to GitHub Container Registry as `ghcr.io/<owner>/6gdali-testbed-connector`

### How to run
1. Go to the **Actions** tab in your GitHub repository
2. Select **Deploy DALI Testbed Connector** from the workflows list
3. Click **Run workflow** button
4. Select the branch you want to build from
5. Click **Run workflow**

### Output
Image tags:
- `ghcr.io/<owner>/6gdali-testbed-connector:latest`
- `ghcr.io/<owner>/6gdali-testbed-connector:<branch>`
- `ghcr.io/<owner>/6gdali-testbed-connector:<branch>-<sha>`

### Usage
```bash
# Pull the image
docker pull ghcr.io/<owner>/6gdali-testbed-connector:latest

# Run the connector
docker run -d \
  -v /path/to/data:/data \
  -e EDC_FS_CONFIG=connector.properties \
  ghcr.io/<owner>/6gdali-testbed-connector:latest
```

---

## 1b. Deploy DALI Facility Connector

**File:** `deploy-dali-facility-connector.yml`

### Purpose
Builds and publishes the DALI Facility Connector Docker image to GitHub Container Registry (ghcr.io). This is the
connector that serves the distributions registered in Piveau; see
`connector/edc/connectors/dali-facility-connector/README.md`.

### Trigger
- **Manual only** (`workflow_dispatch`). Unlike the testbed connector, a push to `master` does not publish it.

### What it does
Same steps as the testbed workflow, for `connector/edc/connectors/dali-facility-connector`, and pushes
`ghcr.io/<owner>/6gdali-facility-connector` as `latest`, `<branch>` and `<branch>-<sha>`.

### Usage
The image has no configuration in it: mount a `connector.properties` at `/usr/src/app/connector.properties`.
See the connector README.

---

## Notes

### Common to Both Workflows
- Requires `packages: write` permission (automatically granted to GITHUB_TOKEN)
- Images are built for `linux/amd64` platform only
- Uses GitHub Actions cache to speed up subsequent builds
- Automatically generates build summaries with pull/run commands

### Multi-Platform Support
To build for additional platforms (e.g., ARM), modify the `platforms` field:
```yaml
platforms: linux/amd64,linux/arm64,linux/arm/v7
```

### Accessing Published Images
Published images are available at:
- https://github.com/orgs/YOUR_ORG/packages