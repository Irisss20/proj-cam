# proj-cam

A service for taking attendance using camera-captured faces and face-recognition models. The intended workflow is to capture a face, match it against an enrolled identity, and record an attendance event. Recognition, enrollment, and attendance behavior are planned project goals; implementation details will be documented as they are decided.

## Status

This project is at an early stage. Local PostgreSQL and Flyway setup is documented in [LOCAL_SETUP.md](LOCAL_SETUP.md). Recognition and message consumers are not implemented yet.

## Technology

- Java 25
- Spring Boot 4.1.0
- JavaCV for camera and computer-vision integration
- Face-recognition models (model selection and integration are to be determined)

## Getting started

### Prerequisites

- Java 25
- Maven Wrapper (mvnw / mvnw.cmd)

### Build and run

Follow [LOCAL_SETUP.md](LOCAL_SETUP.md) to start PostgreSQL and load environment variables before running Maven.

```sh
./mvnw test
./mvnw spring-boot:run
```

## Configuration

See [.env.example](.env.example) and [LOCAL_SETUP.md](LOCAL_SETUP.md). Spring Boot does not load .env automatically.

| Variable | Purpose | Default |
| --- | --- | --- |
| DB_PASSWORD | PostgreSQL password | Required |

## Tests

The existing context test requires the local PostgreSQL container and environment variables from LOCAL_SETUP.md.

```sh
./mvnw test
```

## Project structure

Base package: com.eduops.beta2. Layers: config, listener, job, facade, service, repository, entity, dto, mapper.

## Privacy

Face images and recognition data can be sensitive. Before using this service with real people, document and implement the applicable consent, access-control, retention, and data-protection requirements.
