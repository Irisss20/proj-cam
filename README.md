# proj-cam

A service for taking attendance using camera-captured faces and face-recognition models. The intended workflow is to capture a face, match it against an enrolled identity, and record an attendance event. Recognition, enrollment, and attendance behavior are planned project goals; implementation details will be documented as they are decided.

## Status

This project is at an early stage. Setup instructions, supported workflows, and operational details will be added when the application structure is in place.

## Technology

- Java 25
- Spring Boot 4.1.0
- JavaCV for camera and computer-vision integration
- Face-recognition models (model selection and integration are to be determined)

## Getting started

### Prerequisites

- Java 25
- Build tool: TBD

### Build and run

Build and run commands will be added once the build tool and application entry point are established.

```sh
# TODO: Add build command
# TODO: Add run command
```

## Configuration

Configuration and test environment variables have not been defined yet.

| Variable | Purpose | Default |
| --- | --- | --- |
| TBD | TBD | TBD |

## Tests

Test instructions and required environment variables will be documented here when the test setup is available.

```sh
# TODO: Add test command
```

## Project structure

The project structure will be documented as application modules are added.

## Privacy

Face images and recognition data can be sensitive. Before using this service with real people, document and implement the applicable consent, access-control, retention, and data-protection requirements.
