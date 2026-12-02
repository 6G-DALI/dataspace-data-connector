# EDC Connector - SparkWorks

Custom Eclipse Dataspace Connector (EDC) runtimes and extensions, built with Gradle on Java 17. The connectors
exchange data over the Dataspace Protocol (DSP) and are managed through the EDC Management API.

## Repository structure

```
connector/                       Gradle build (root project "connector")
├── edc/
│   ├── connectors/              Runnable connectors, one Gradle module each
│   │   ├── ac3-uc1/
│   │   └── dali-testbed-connector/
│   └── extensions/              Custom EDC extensions
│       ├── catalog-ui/
│       ├── health-endpoint/
│       ├── http-data-sink/
│       ├── local-files-datasource/
│       ├── minio-asset-transfer/
│       ├── minio-data-sink/
│       ├── minio-files-datasource/
│       ├── piveau-data-sink/
│       └── transfer-recovery/
├── gradle/libs.versions.toml    Dependency versions, including the EDC version
└── resources/                   Checkstyle configuration
devops/6gdali/                   Deployment files and helper scripts
.github/workflows/               CI/CD workflows (see .github/workflows/README.md)
```

## Prerequisites

- Java 17 or later
- Docker, only to build or run the container images

The Gradle wrapper is included, so no separate Gradle installation is needed.

## Build and test

Run all commands from the `connector` directory.

```bash
cd connector
./gradlew build                  # compile, test and check everything
./gradlew test                   # unit tests only
./gradlew checkstyleMain         # code style
./gradlew test --tests "ClassName"
```

Build one connector as a runnable fat jar (`build/libs/connector.jar` inside the connector module):

```bash
./gradlew :edc:connectors:dali-testbed-connector:assemble
```

The EDC version is set in `connector/gradle/libs.versions.toml`.

## Connectors

### dali-testbed-connector

The connector for the 6G-DALI testbed. It combines:

- DSP and the Management API, the latter protected by an API key (`web.http.management.auth.type=tokenbased`
  with `web.http.management.auth.key`).
- Control-plane stores in PostgreSQL (assets, contract definitions, contract negotiations, transfer processes,
  policy definitions, policy monitor).
- An embedded data plane with HTTP, local-file and MinIO data sources and HTTP, MinIO and Piveau data sinks.
- The extensions `transfer-recovery`, `local-files-datasource`, `minio-files-datasource`, `minio-asset-transfer`,
  `http-data-sink`, `catalog-ui`, `health-endpoint` and `piveau-data-sink`.

The image is built by `connector.dockerfile` in the module directory. It contains the jar only; mount a
`connector.properties` file at `/usr/src/app/connector.properties`. The container starts the jar with
`-Dedc.fs.config=connector.properties`.

### ac3-uc1

Connector for AC3 Use Case 1, with its own `connector.dockerfile`, `build.sh` and `provider.properties`.

## Extensions

| Module | Purpose |
|---|---|
| `transfer-recovery` | Recovers and resumes transfer processes after a connector restart. |
| `http-data-sink` | HTTP data sink that takes the part name into account; loads with a higher priority than the default HTTP sink. |
| `local-files-datasource` | Data source for files on the local file system. |
| `minio-files-datasource` | Streaming data source that polls a MinIO bucket for new objects. |
| `minio-data-sink` | Data sink for destination data addresses of type `MinioData`. |
| `minio-asset-transfer` | Provider-side transfer types `PresignedHttpData-PULL` and `PresignedUrl-PULL`, which hand the consumer a presigned download URL. The URL stays valid for 3600 s by default. |
| `piveau-data-sink` | Data sink for type `PiveauData`: writes files to the MinIO/S3 data lake and notifies RabbitMQ when a CSV file is stored. See `connector/edc/extensions/piveau-data-sink/README.md`. |
| `catalog-ui` | Web pages served by the connector for browsing the catalog, assets, contracts, agreements, negotiations and transfers. |
| `health-endpoint` | `GET /api/health`, which reports the build SHA and build time. |

### catalog-ui

The catalog page is at `http://<host>:<http-port>/api/catalog`. Two optional pages are off unless configured:

- `edc.catalog.ui.submit.enabled=true` enables the dataset submission page and its upload and validation endpoints.
- `edc.catalog.ui.asset.admin.key=<key>` enables the asset registration page; the key is sent as `X-Api-Key`.

## Configuration

Settings are read from system properties, environment variables (`EDC_PROPERTY_NAME`) and the properties file named
by `edc.fs.config`. See the [EDC documentation](https://eclipse-edc.github.io) for the core settings.

## CI/CD

`deploy-dali-testbed-connector.yml` builds and pushes `ghcr.io/<owner>/6gdali-testbed-connector` on every push to
`master` and `develop`. Only `master` builds also publish the `latest` tag. Details are in
`.github/workflows/README.md`.

## Security

- Set an API key on the Management API and keep it off the public internet.
- Use HTTPS in production.
- Restrict CORS origins to the ones that need access.
- Keep MinIO, database and RabbitMQ credentials in the mounted properties file or in environment variables, not in the image.

## Contributing

1. Create a feature branch.
2. Make the change and run `./gradlew build` from `connector`; tests and Checkstyle must pass.
3. Open a pull request.

## Resources

- [Eclipse EDC documentation](https://eclipse-edc.github.io)
- [EDC Connector repository](https://github.com/eclipse-edc/Connector)
- [Dataspace Protocol specification](https://docs.internationaldataspaces.org/)

## License

Apache License 2.0
