# ArmoniK.Core — AI Agent Guide

> **Local overrides**: create `.agents-local.md` in the repo root for machine-specific notes (gitignored). Merge its guidance with this file when present.

## Project overview

ArmoniK.Core is a distributed task processing system. It exposes a gRPC API and uses a plugin/adapter architecture so queue, object storage, and database backends are interchangeable at deploy time. Three core services run in Docker containers orchestrated by Terraform:

- **PollingAgent** (`Compute/PollingAgent/`) — pulls tasks from the queue, dispatches them to workers
- **Submitter** (`Control/Submitter/`) — accepts task submissions from clients
- **Metrics** (`Control/Metrics/`) — collects and exposes Prometheus metrics

## Repository layout

```
Authorization/    Access model: permissions, grants, conditions, decision engine (no storage, no gRPC)
Common/           Core library: Pollster, gRPC services, storage abstractions, state machines
Adaptors/         Pluggable backends
  AMQP/           Queue — AMQP 1.0
  RabbitMQ/       Queue — RabbitMQ
  Nats/           Queue — NATS JetStream
  SQS/            Queue — AWS SQS
  PubSub/         Queue — Google Pub/Sub
  Broker/         Queue — ArmoniK Broker (client of the Broker/ server)
  Memory/         Queue — in-memory (testing)
  MongoDB/        Database — MongoDB
  Redis/          Object storage — Redis
  S3/             Object storage — AWS S3
  Gcs/            Object storage — Google Cloud Storage
  LocalStorage/   Object storage — local filesystem
  Embed/          Object storage — embedded
  NullStorage/    Object storage — no-op (testing)
Compute/          PollingAgent service
Control/          Submitter and Metrics services
Broker/           ArmoniK Broker queue server (Rust): fairness between sessions, data affinity
Tests/            Integration test workers: HtcMock, Bench, Stream, CrashingWorker, Graph, Connectivity
terraform/        Terraform modules for Docker-based deployment (no docker-compose)
tools/            Helper scripts: deployment, testing, monitoring, DB ops
.github/          CI/CD workflows
```

Each adapter lives under `Adaptors/<Name>/src/` with a sibling `Adaptors/<Name>/tests/` test project.

## Documentation

Full documentation lives in `.docs/content/` and is published at [armonikcore.readthedocs.io](https://armonikcore.readthedocs.io):

- **Installation & local deployment**: `.docs/content/0.installation/1.local-deployment.md`
- **Running tests**: `.docs/content/0.installation/2.tests.md`, `3.execute-tests.md`
- **Concepts** (components, tasks, auth, adapters, partitions, cache): `.docs/content/1.concepts/`
- **gRPC service APIs** (tasks, sessions, results): `.docs/content/services/`
- **Adapter guide**: `Adaptors/README.md`
- **Coding standards & naming conventions**: `CONTRIBUTING.md#coding-standards`

## Build

```bash
dotnet build                          # build entire solution
dotnet build ArmoniK.Core.sln -c Release   # release build with warnings-as-errors subset

just build-core                       # build core Docker images (PollingAgent, Submitter, Metrics)
just build-all                        # build all images including test workers
just tag=<tag> queue=<q> worker=<w> object=<o> build-deploy   # full build + deploy
just destroy                          # tear down the deployment
```

Justfile variables: `tag` (default `0.0.0.0-local`), `queue` (activemq|rabbitmq|artemis|pubsub|nats|sqs|broker), `worker` (htcmock|stream|bench|crashingworker), `object` (redis|seaweedfs|gcs|local|embed|null), `replicas`, `partitions`, `log_level`, `authz` (`Authorization__Authentication=Cert`, grants for the mTLS client certificate and the Keycloak role `modelling-team`), `keycloak` (deploy Keycloak and validate tokens: `Cert,Token`, requires `authz`), `proxy` (deploy oauth2-proxy behind the `ingress_proxy` ingress, which writes the user and groups of Keycloak tokens: `Cert,Token,Headers`, requires `keycloak`).

## Tests

```bash
dotnet test                           # run all unit tests
dotnet test Common/tests/             # Common library tests only
dotnet test Adaptors/<Name>/tests/    # specific adapter tests
```

The broker server is a Rust project with its own toolchain (`Broker/rust-toolchain.toml`); see `Broker/README.md`:

```bash
cd Broker && cargo test               # unit, property and protocol tests
cd Broker && cargo bench              # criterion benchmarks; CI floors in benches/floors.json
dotnet test Adaptors/Broker/tests/    # adapter tests, against the debug binary (BROKER_BINARY)
```

Test categories:
- **Unit** (no external services): Common, Memory, MongoDB (uses EphemeralMongo), Redis adapters
- **Partial** (need one service running): AMQP, RabbitMQ, S3, Gcs, LocalStorage adapters
- **Integration** (full deployment required): HtcMock, Stream, Bench, Connectivity

Integration tests run against a live deployment. Deploy first, then run the client:

```bash
# HtcMock — defaults: 100 tasks, 4 levels, 100ms total computation
just worker=htcmock build-deploy
just runHtcmock
just ntasks=1000 htcmock_levels=1 runHtcmock             # override any variable

# Bench — defaults: 100 tasks, 100ms each, payload 1KB, result 1KB
just worker=bench build-deploy
just runBench
just ntasks=1000 bench_duration_ms=100 runBench          # override any variable
```

Shared variables (apply to both `runHtcmock` and `runBench`): `ntasks` (default `100`) `partition` (default `""` = default partition) `endpoint` (default `http://armonik.control.submitter:1080`) `network` (default `armonik_network`)

Overridable variables for `runHtcmock`: `htcmock_time` `htcmock_datasize` `htcmock_memsize` `htcmock_levels` `htcmock_fast_compute` `htcmock_low_mem` `htcmock_small_output` `htcmock_purge_data` `htcmock_task_rpc_exception` `htcmock_task_error`

Overridable variables for `runBench`: `bench_duration_ms` `bench_payload_size` `bench_result_size` `bench_shared_data_count` `bench_shared_data_size` `bench_batch_size` `bench_max_retries` `bench_download_max_attempts` `bench_degree_of_parallelism` `bench_show_events` `bench_purge_data` `bench_download_results` `bench_exit_after_submission` `bench_pause_session` `bench_max_duration` `bench_priority` `bench_task_rpc_exception` `bench_task_error`

Test framework: **NUnit**. Mock library: **Moq**.

## Viewing logs

All containers ship logs to a **Fluent Bit** container named `fluentd` via the Docker `fluentd` log driver. Fluent Bit aggregates them into a single JSON-lines file and also forwards to Seq.

### All logs in one file (preferred)

```bash
# dump to stdout
docker cp fluentd:/armonik-logs.json -

# save to a local file
docker cp fluentd:/armonik-logs.json ./armonik-logs.json

# filter by level with jq
docker cp fluentd:/armonik-logs.json - | jq 'select(.@l == "Error")'

# grep for a keyword
docker cp fluentd:/armonik-logs.json - | grep "TaskId"

# extract a structured field with jq
docker cp fluentd:/armonik-logs.json - | jq '{time: .@t, msg: .@mt, task: .TaskId}'
```

The file format is CLEF (Compact Log Event Format) — one JSON object per line. Common fields: `@t` (timestamp), `@mt` (message template), `@l` (level, absent = Information), `@x` (exception).

### Per-container logs

```bash
docker logs <container-name>          # e.g. armonik.control.submitter
docker logs -f <container-name>       # follow
docker logs <container-name> 2>&1 | grep "ERROR"
```

### Seq UI

Seq is deployed alongside the stack (enabled by default via `seq=true`). Open **http://localhost:9080** in a browser for structured log search and filtering.

### Log verbosity

```bash
just log_level=Verbose build-deploy   # default is "Information"
```

## Code formatting

```bash
just cleanupcode          # formats all staged/modified .cs files (detected from git diff)
just cleanupcode <file>   # formats specific files
sh tools/applyformatpatch.sh   # apply the C# and Rust formatting patches of the last failed CI run
```

Internally uses JetBrains `jb cleanupcode --profile="Full Cleanup With Headers"`. CI checks formatting on every PR and uploads a patch artifact when it fails.

Rust code in `Broker/` is formatted with `cargo fmt` and linted with `cargo clippy --all-targets -- -D warnings`; CI checks both.

Pre-commit hooks (`.pre-commit-config.yaml`) enforce: Terraform format, YAML/XML validity, LF line endings, no large files.

## Architecture patterns

- **Adapter registration**: all adapters implement `IDependencyInjectionBuildable` and register services via `Build()`. Never bypass DI with `new ConcreteType()`.
- **Task lifecycle**: driven by a state machine in `Common/src/StateMachines/`. Do not mutate task status outside the state machine.
- **Authorization**: the decision model lives in `Authorization/src` (pure, tested in `Authorization/tests`); `Common/src/Enforcement` authenticates every control-plane call in `CallerAuthenticationMiddleware` (`app.UseCallerAuthentication()` after routing, so that the request of a caller without valid credentials is never read) and decides it in `AuthorizationInterceptor`, both registered only when `Authorization:Authentication` selects methods (`Cert`, `Token`, `Headers`, or several separated by commas such as `Cert,Token`; `None`, the default, allows every request). A new RPC needs a rule in `MethodAuthorization` (reflection tests fail otherwise). Handlers read what the decision left with `context.GetSessionAuthorship()` and `context.RestrictListing(...)`. See `.docs/content/1.concepts/3.authentication.md`.
- **Logging**: Serilog structured logging. Inject `ILogger<T>`; never use `Console.Write*`. Exception: a log category published to operators, such as `ArmoniK.Authorization.Audit`, is created from an injected `ILoggerFactory` so that it does not follow the class name.
- **Nullable**: `<Nullable>enable</Nullable>` is set project-wide. All new code must handle nullability correctly.
- **New adapters**: must include a `/tests/` sibling project with integration tests.

## Conventions

- Target framework for new projects: `net10.0`.
- Use NUnit + Moq for tests; match the style of the nearest existing `tests/` directory.
- Inter-service communication uses gRPC.
- Run `just cleanupcode` before committing C# changes.
- PRs go to `main`; follow the PR template at `.github/PULL_REQUEST_TEMPLATE.md`.
- Versioning is semantic and computed by CI — do not manually bump version files.
- Naming conventions and style rules: see `CONTRIBUTING.md#coding-standards`.

## Things to avoid

- Do not add `docker-compose.yml` — deployment is Terraform-managed.
- Do not bypass DI with `new ConcreteType()` for services.
- Do not use `Console.Write*` for logging.
- Do not target `net8.0` in new projects without an explicit reason.
- Do not push breaking changes to public adapter interfaces without a documented migration path.
- Do not run `just destroy` or other destructive Terraform operations without confirming with the user.
