# Contributing

Thank you for considering a contribution to `spring-ai-kafka-starter`. This guide covers everything you need to get started.

## Getting Started

1. Fork the repository on GitHub and clone your fork locally.
2. Ensure **Java 21** is installed (`java -version`).
3. Run the build to verify your setup:

```bash
./gradlew build
```

All tests should pass before you make any changes.

## Development Setup

Integration tests spin up real Kafka and supporting infrastructure via Docker Compose.

**Requirements:**
- Docker Desktop (or Docker Engine + Compose plugin)

**Start local infrastructure:**

```bash
docker compose -f docker/docker-compose.yml up -d
```

**Stop local infrastructure:**

```bash
docker compose -f docker/docker-compose.yml down
```

## Making Changes

1. Create a feature branch from `main`:
   ```bash
   git checkout -b feat/my-feature
   ```
2. Follow the existing code style (formatting, naming conventions, package structure).
3. Write tests. Integration tests are preferred over pure unit tests for glue/autoconfiguration code, as they test the full wiring.
4. Run the full build before committing:
   ```bash
   ./gradlew build
   ```

## Commit Messages

Follow the [Conventional Commits](https://www.conventionalcommits.org/) specification:

| Prefix | When to use |
|---|---|
| `feat:` | A new feature |
| `fix:` | A bug fix |
| `refactor:` | Code change that is neither a feature nor a bug fix |
| `test:` | Adding or updating tests |
| `docs:` | Documentation changes only |
| `chore:` | Build, tooling, or dependency updates |

**Examples:**

```
feat: add Redis-backed idempotency store
fix: correct backoff multiplier not applied on second retry
docs: add configuration reference for observability module
```

## Pull Requests

- **Open an issue first** for any non-trivial change (new feature, significant refactor, API change). This prevents duplicate effort and aligns the approach before coding begins.
- Keep PRs focused: one feature or fix per PR.
- Include tests that cover the changed behavior.
- Fill in the PR description: what changed, why, and how to test it.
- CI must be green before a PR can be merged.

## Project Structure

| Module | Purpose |
|---|---|
| `spring-ai-kafka-starter-core` | Core autoconfiguration — Kafka listener factories, error handling, idempotency, JSON serialization, and all `spring.ai-kafka.*` properties |
| `spring-ai-kafka-starter-observability` | Optional observability module — metrics, tracing, cost tracking, and `spring.ai-kafka.observability.*` properties |
| `spring-ai-kafka-demo` | Demo application showing end-to-end usage of both modules with Ollama/OpenAI |

## License

By contributing to this project, you agree that your contributions will be licensed under the **Apache License 2.0**, the same license that covers this project.
