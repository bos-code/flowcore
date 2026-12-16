# Durable background work and workflow engines
## Independent research for FlowCore — 16 December 2026

This report evaluates the problem category independently of any particular application. It does not assume Go, TypeScript, PostgreSQL, Redis, a single VPS, or a new custom engine is the correct answer.

The central finding is that the statement describes several established capabilities, spread across different product categories. A persistent task queue, a restartable batch framework, a durable workflow engine, a container orchestrator and an automation platform overlap, but they solve different problems. There is no defensible overall winner without a workload and an operating budget.

### Scope and evidence

- Checked metadata for 59 distinct GitHub repositories, retrieved 56 READMEs, and checked the newest returned release entry for 14 projects.
- Followed primary documentation for execution guarantees, database transactions, self-hosting, checkpointing, batch restart, messaging and upload resumption.
- Included current projects, explicit archives, explicit maintenance warnings, small evolving projects, historical upstreams and documentation-only showcases.
- The accompanying CSV contains every checked repository, its source URL, archive flag, last-push timestamp, available license metadata, release evidence where checked, category and questions to investigate.
- This is a documented research survey, not an exhaustive index of every repository or a production qualification of these systems. No competing engines were deployed or benchmarked in this research.
- GitHub activity is a snapshot. A recent push is not proof of support quality; an old push is not proof of abandonment. A published release is not proof that all advertised features are production-ready.
- Default-branch documentation can describe features newer than the latest stable package. Verify the exact release, SDK, backend and edition before making an implementation commitment.
- Documentation establishes what maintainers claim. Only an independently reproducible test establishes observed behavior in a particular configuration.

## 1. What the original statement actually promises

| Phrase | Technical meaning | Evidence needed |
|---|---|---|
| Self-hosted | The user can operate the necessary components on infrastructure they control | Reproducible installation; supported dependencies; license; upgrade/backup procedure; offline/cloud dependencies |
| Apps hand off slow work | A producer submits work and can stop waiting while another process executes it | Durable acceptance boundary; submission ID; task routing; overload response |
| Track progress | A later caller can query saved execution state and outcomes | Persistent status; attempt history; authenticated access; clear freshness and counting rules |
| Pick up unfinished tasks | Work becomes eligible again after an executor becomes unavailable | Failure detection; lease/reservation expiry; retry policy; recovery scheduling |
| After a crash | A specified class of failure does not permanently strand accepted work | Separate tests for worker, server, database, machine and storage failures |
| Close the page and return | The browser is an observer after durable acceptance | Server-owned execution; persistent query API; reconnect from saved state |
| See what was saved | Report business effects that actually committed | Effect receipt or business ledger; reconciliation with execution state |
| See what needs attention | Identify unresolved work with actionable reasons | Distinguish invalid input, retries, exhausted failures, cancellation and uncertain effects |

These promises do not automatically imply arbitrary instruction-level resumption, distributed transactions, disaster recovery, a visual workflow builder or general-purpose workflow orchestration.

A precise category-level description is:

> A self-hostable system for accepting background work durably, recording its execution state, and recovering interrupted execution under an explicit delivery and failure model.

This describes an intended contract. Whether any implementation meets it must be established separately.

## 2. The categories that should be compared separately

| Category | Primary unit | Representative projects | Main question |
|---|---|---|---|
| Background job queue | Job/task plus attempts | BullMQ, pg-boss, Graphile Worker, River, Sidekiq, Asynq, Hangfire, Oban | Can independent work be queued, retried and inspected reliably? |
| Restartable batch framework | Job, step, input cursor/chunk | Spring Batch | Can a large dataset be processed with restart, skip and commit rules? |
| Durable workflow runtime | Workflow plus recorded steps/history | Temporal, Cadence, DBOS, Restate, OpenWorkflow, go-workflows | Can a multi-step process recover its logical state across interruptions? |
| Workflow control plane | Tasks, dependencies and workers | Hatchet, Conductor, LittleHorse | How are distributed execution, policies and operations coordinated? |
| Data orchestration | DAG run, task or data asset | Airflow, Prefect, Dagster, DolphinScheduler | How are dependencies, partitions, backfills and data pipelines managed? |
| Container/operations workflows | Container, script or command | Argo Workflows, Tork, Dagu | How are existing executable workloads scheduled and supervised? |
| Integration/automation platform | Connector/node/flow | n8n, Windmill | How do users combine integrations, credentials, code and human actions? |
| Broker/event stream | Message, delivery or log record | RabbitMQ, NATS JetStream, Kafka, PGMQ | How is information transported and retained? |
| Clock scheduler | Scheduled invocation | gocron | When should an invocation be attempted? |

These are overlapping categories, not strict walls. A queue may add dependency graphs; a workflow platform may expose ordinary jobs. Evaluate the concrete feature and its failure semantics rather than relying on the category label.

A broker alone does not supply application authorization, per-operation results, a business progress model or a full operator workflow. A cron schedule alone does not establish durable recovery of an interrupted invocation.

Sources: [Spring Batch domain model](https://docs.spring.io/spring-batch/reference/domain.html), [Temporal execution](https://docs.temporal.io/workflow-execution), [Hangfire processing](https://docs.hangfire.io/en/latest/background-processing/processing-background-jobs.html), and the project READMEs linked in the catalog.

## 3. The mechanisms behind crash recovery

### Persistent queue and redelivery

The producer persists a task. A worker reserves or claims it, executes a handler, then acknowledges the outcome. If the worker disappears before acknowledgment, a timeout or lease expiry allows another attempt.

That attempt may restart the handler from its beginning. Internal progress survives only if the handler or framework saved a usable checkpoint.

Useful examples: [Faktory](https://github.com/contribsys/faktory), [Asynq](https://github.com/hibiken/asynq), [BullMQ stalled jobs](https://docs.bullmq.io/guide/jobs/stalled).

### Application checkpoints and chunked restart

The processor commits a portion of the input and saves its position or completed item identities. Recovery starts from a verified boundary.

This approach can be sufficient for imports, exports, indexing and backfills. It requires careful treatment of parallel processing: the largest observed item number is not necessarily a safe restart cursor if earlier items are still incomplete.

[Spring Batch](https://docs.spring.io/spring-batch/reference/domain.html) provides a long-established model of JobExecution, StepExecution, execution context and commit points. Its counters distinguish reading, writing, filtering, retries and skips. This is relevant beyond Java.

### Durable step results and replay

The runtime records results at designated boundaries. Recovery reconstructs control flow and uses recorded outcomes for completed steps.

[Temporal](https://docs.temporal.io/durable-execution) uses event history and replay. [DBOS](https://github.com/dbos-inc/dbos-transact-ts) uses database-backed workflow/step persistence. [Restate](https://github.com/restatedev/restate) provides journaled execution and durable service interactions. Their APIs and compatibility rules differ.

A saved result means the engine can avoid redoing a recorded step. It does not prove that an external operation was never performed twice in the interval before its result was recorded.

### Process snapshots

A platform can checkpoint process state rather than reconstructing all progress from a user-level step history. Evaluate supported operating systems, runtime/native dependencies, storage, restore behavior and edition availability.

[Trigger.dev's current self-hosting comparison](https://trigger.dev/docs/self-hosting/overview) explicitly excludes checkpoints, warm starts and automatic scaling from self-hosting. This is a concrete example of why cloud behavior cannot be assumed for a self-hosted installation.

### Transactionally coupled progress

Where business writes and execution progress share a supported transaction, they can commit together. This narrows the gap between “work happened” and “the runtime knows it happened.”

[River transactional completion](https://riverqueue.com/docs/transactional-job-completion) supports committing job completion with database effects. [DBOS transactions](https://docs.dbos.dev/typescript/tutorials/transaction-tutorial) atomically commit supported database changes and a checkpoint. Both guarantees have a transaction boundary. They should not be generalized to unrelated HTTP services or storage systems.

## 4. Exactly-once: ask “exactly once where?”

There are at least four different claims:

1. A submission key creates one logical execution.
2. A worker receives a task one time.
3. A runtime records one terminal outcome.
4. A business effect happens one time.

These are not equivalent.

Consider a worker that saves an invoice, loses its acknowledgment response, and then gets retried. The queue may correctly recover the task while the application incorrectly creates a second invoice. Conversely, a duplicate execution may safely return the original invoice because the application enforces a stable operation key.

Useful tools include database uniqueness, atomic effect-and-receipt transactions, provider-supported idempotency keys and reconciliation after an ambiguous timeout. A “check, then insert” performed without appropriate concurrency control is not sufficient by itself.

A lease token can reject stale updates to the execution engine. It cannot automatically stop a paused worker from performing an external side effect. External systems need their own applicable concurrency/idempotency contract. A random ownership token is also different from a monotonically ordered fencing token used by a cooperating resource.

[Temporal's activity guidance](https://docs.temporal.io/activity-definition) explains the commit-before-report crash interval. Its [failure detection documentation](https://docs.temporal.io/encyclopedia/detecting-activity-failures) also explains how timed-out attempts can overlap.

For a managed counterexample with explicitly different guarantees, [AWS Step Functions](https://docs.aws.amazon.com/step-functions/latest/dg/choosing-workflow-type.html) distinguishes Standard, asynchronous Express and synchronous Express execution semantics. Even a scoped exactly-once execution model should be evaluated alongside configured retries and downstream effects.

## 5. Comparative map: libraries, queues and work servers

The following is a reading map, not a ranking.

| Project | Model and environment | Worth examining | Tradeoff or unresolved check |
|---|---|---|---|
| [BullMQ](https://github.com/taskforcesh/bullmq) | Queue/worker ecosystem; current docs cover Redis and PostgreSQL | Stalled-task handling, flow dependencies, rate limiting, SDKs | Backend and SDK versions matter; older Redis-only comparisons are outdated |
| [pg-boss](https://github.com/timgit/pg-boss) | Node/Postgres jobs | Transactional enqueue, queue policies, cleanup, dashboard/proxy | Database contention, polling and commercial operator features need evaluation |
| [Graphile Worker](https://github.com/graphile/worker) | Node/Postgres worker library | SQL integration and a relatively focused worker model | Task handlers still own application effects and business progress |
| [River](https://github.com/riverqueue/river) | Transactional database queue; current project is polyglot | Atomic enqueue/completion and resumable jobs | Full workflow and some operational features have Pro distinctions |
| [Oban](https://github.com/oban-bg/oban) | Elixir database job library | Persistence, job lifecycle, telemetry, uniqueness | Inspect the selected database engine and core/Pro boundary |
| [Solid Queue](https://github.com/rails/solid_queue) | Active Job database backend | SQL claiming, concurrency and Rails integration | Active Job supplies retry/error policy; same versus separate database changes atomicity |
| [Sidekiq](https://github.com/sidekiq/sidekiq) | Ruby jobs on Redis-compatible storage | Simple worker interface and operational ecosystem | Check reliability features by edition and exact storage configuration |
| [Faktory](https://github.com/contribsys/faktory) | Language-neutral work server | Reservation timeout, ACK/FAIL protocol and UI | Multi-language clients do not remove application transaction boundaries |
| [Asynq](https://github.com/hibiken/asynq) | Go/Redis tasks | Handler design, crash recovery, scheduling and monitoring | README flags some Redis Cluster script compatibility concerns |
| [Hangfire](https://github.com/HangfireIO/Hangfire) | .NET background jobs with persistent storage | Retry lifecycle, recurring work, dashboard | Inspect storage adapter and commercial feature differences |
| [Celery](https://github.com/celery/celery) | Python distributed tasks with brokers | Acknowledgment configuration, worker pools and scheduling | Delivery behavior depends on broker, settings and task behavior |
| [Dramatiq](https://github.com/Bogdanp/dramatiq) | Python actors on RabbitMQ/Redis | Broker-backed tasks and middleware | Validate effect safety and middleware policies under failure |
| [RQ](https://github.com/rq/rq) | Python jobs on Redis/Valkey | Small conceptual surface and worker operation | Simplicity does not imply durable internal checkpoints |
| [Taskiq](https://github.com/taskiq-python/taskiq) | Async Python task system with broker plugins | Async handlers and integration flexibility | Broker plugins must be evaluated individually |
| [PGMQ](https://github.com/pgmq/pgmq) | SQL message queue | Visibility timeout, archive and SQL/extension deployment | It is a messaging primitive; consumer/business workflow still needs design |

A particularly important current correction: BullMQ's [PostgreSQL documentation](https://docs.bullmq.io/guide/postgresql) describes a datastore-neutral API and backend parity with specific Redis-only exceptions. Treating “uses Postgres instead of Redis” as a sufficient differentiator would ignore current alternatives.

## 6. Comparative map: durable workflows and control planes

| Project | Model | Worth examining | Main evaluation cost |
|---|---|---|---|
| [Temporal](https://github.com/temporalio/temporal) | Durable workflow history/replay plus activities | Timers, signals, activity semantics, code evolution | Replay compatibility, worker deployment and control-plane operations |
| [Cadence](https://github.com/cadence-workflow/cadence) | Distributed durable orchestration | Related lineage with its own ecosystem | Multi-service deployment and compatibility requirements |
| [DBOS](https://github.com/dbos-inc/dbos-transact-ts) | Embedded database-backed workflow library | Step persistence, transactional checkpoints, queues | Workflow integration and version changes; inspect commercial extensions separately |
| [Restate](https://github.com/restatedev/restate) | Durable service runtime | Journal, keyed state, invocation lifecycle | Runtime operations, replay constraints and server license |
| [Hatchet](https://github.com/hatchet-dev/hatchet) | External task/workflow control plane | Worker orchestration, policies and visibility | Engine/database operations and version-specific feature availability |
| [Inngest](https://github.com/inngest/inngest) | Event-triggered durable functions | Step API and concurrency/flow controls | Invocation architecture, self-host dependencies and server license |
| [Trigger.dev](https://github.com/triggerdotdev/trigger.dev) | TypeScript execution platform | Packaging/deploying tasks, runs and frontend visibility | Platform operations and concrete cloud/self-host gaps |
| [OpenWorkflow](https://github.com/openworkflowdev/openworkflow) | Embedded TypeScript workflows | PostgreSQL/SQLite backends and small integration surface | Young release line; test upgrades and recovery before relying on it |
| [go-workflows](https://github.com/cschleiden/go-workflows) | Temporal-inspired Go library | Readable event-backed workflow design and backend abstractions | Latest returned release was a nightly prerelease; assess stable support separately |
| [pgtask](https://github.com/Kludex/pgtask) | Python/Postgres durable tasks/workflows | Leases, persisted steps and minimal external infrastructure | Young release line; production suitability was not independently tested |
| [Conductor OSS](https://github.com/conductor-oss/conductor) | Workflow orchestration platform | Explicit workflow operations, workers, dependency handling | Backend choices, deployment footprint and upgrade practices |
| [LittleHorse](https://github.com/littlehorse-enterprises/littlehorse) | Kafka/Kafka Streams orchestration | Event-driven process state and worker coordination | Kafka operations and engine/SDK compatibility |
| [Durable Workflow](https://github.com/durable-workflow/workflow) | Laravel durable runtime | Embedded workflow APIs and framework integration | Existing durable histories may need version-specific migration treatment |
| [Durable Task Go](https://github.com/microsoft/durabletask-go) | SDK; current README targets Azure Durable Task Scheduler | Orchestration/activity interface and service boundary | Explicit beta; do not mistake an SDK/emulator for a qualified self-hosted engine |

Hatchet's [guarantees documentation](https://docs.hatchet.run/v1/architecture-and-guarantees) explicitly states at-least-once task execution and transactionally persisted workflow state. Its [Compose guide](https://docs.hatchet.run/self-hosting/docker-compose) describes Postgres and optional RabbitMQ. This shows that platform size and dependencies need release-specific checking rather than assumptions.

## 7. Other useful categories

- [Spring Batch](https://github.com/spring-projects/spring-batch): restartable data processing, chunk transactions and execution context. Especially useful when the core problem is finite input with partial validity.
- [Airflow](https://github.com/apache/airflow), [Prefect](https://github.com/PrefectHQ/prefect), [Dagster](https://github.com/dagster-io/dagster) and [DolphinScheduler](https://github.com/apache/dolphinscheduler): pipeline scheduling and data operations. Compare task orchestration, data assets, backfills and deployment models separately.
- [Argo Workflows](https://github.com/argoproj/argo-workflows): Kubernetes-native workflow execution and artifacts.
- [Tork](https://github.com/runabol/tork): Docker-executed tasks and REST-managed distributed workflows.
- [Dagu](https://github.com/dagucloud/dagu): script/operations workflows with a self-contained deployment model.
- [Windmill](https://github.com/windmill-labs/windmill): scripts, flows and internal applications.
- [n8n](https://github.com/n8n-io/n8n): integration automation through visual flows and code.
- [Dapr](https://github.com/dapr/dapr): a wider distributed application runtime including workflow and state capabilities.
- [RabbitMQ](https://github.com/rabbitmq/rabbitmq-server), [NATS/JetStream](https://github.com/nats-io/nats-server) and [Kafka](https://github.com/apache/kafka): adjacent infrastructure. Their transport guarantees must not be substituted for a complete business operation's guarantee.
- [gocron](https://github.com/go-co-op/gocron): scheduling. Evaluate durable execution separately.

For example, [NATS pull consumers](https://docs.nats.io/learn/jetstream/pull-consumers) expose explicit acknowledgment and bounded fetch/consume patterns. Core NATS and JetStream should not be treated as interchangeable persistence modes.

Managed systems are useful design references even where self-hosting is a hard requirement. [AWS Step Functions](https://docs.aws.amazon.com/step-functions/latest/dg/choosing-workflow-type.html) illustrates different workflow execution contracts; [Cloudflare Workflows](https://developers.cloudflare.com/workflows/) illustrates steps, persisted waits and external events. Their managed service behavior is not evidence that the complete service can be self-hosted.

## 8. Archived, older, experimental and documentation-only projects

“Completed versus uncompleted” is not a reliable binary for infrastructure projects. Use observable labels.

| Project | Verified observation | Safe interpretation |
|---|---|---|
| [Kue](https://github.com/Automattic/kue) | README explicitly says it is no longer maintained | Useful historical API/UI design; unsupported maintenance status is explicit |
| [Netflix Conductor](https://github.com/Netflix/conductor) | Archived; maintenance discontinuation notice | An archived upstream can have a maintained successor; examine Conductor OSS separately |
| [Temporalite](https://github.com/temporalio/temporalite-archived) | Archived, deprecated, README recommends Temporal CLI dev server | Tooling replacement, not evidence that Temporal itself failed |
| [js-ojus/flow](https://github.com/js-ojus/flow) | Archived; README explicitly says inactive development | Historical implementation, not a supported current foundation |
| [gocraft/work](https://github.com/gocraft/work) | Last returned push was 14 June 2024 | Older activity; no claim here that its maintainers abandoned it |
| [goflow](https://github.com/s8sg/goflow) | README warns of heavy development and frequent breaking API changes | Treat stability as unresolved; verify current APIs and tests |
| [go-workflows](https://github.com/cschleiden/go-workflows) | Latest returned release entry is a nightly prerelease | Do not present that entry as a stable production release |
| [Microsoft Durable Task Go](https://github.com/microsoft/durabletask-go) | README explicitly marks beta | SDK maturity and backend maturity require separate evaluation |
| [Bee-Queue](https://github.com/bee-queue/bee-queue) | Recent push; README says maintenance resumed; latest returned release is from December 2025 | Conflicting ecosystem summaries do not justify calling it abandoned |
| [mperham/faktory](https://github.com/mperham/faktory) | Old repository snapshot; active project exists at contribsys/faktory | Verify current upstream before measuring project health |
| [matfurrier/flowcoreapp](https://github.com/matfurrier/flowcoreapp) | README says application source is private; repository documents architecture | A showcase is not publicly auditable proof of the underlying implementation |

The lesson is methodological: archived does not mean unsuccessful; young does not mean unusable; active does not mean correct; documentation-only does not mean implementation complete or incomplete.

## 9. Naming and discovery

FlowCore is already used by unrelated projects:

- [Flowcore platform](https://flowcore.io/) describes an event-first platform.
- [RGLab/flowCore](https://github.com/RGLab/flowCore) provides flow-cytometry infrastructure.
- [mike-akdeniz/flowcore](https://github.com/mike-akdeniz/flowcore) is a Go approval-workflow library.
- [matfurrier/flowcoreapp](https://github.com/matfurrier/flowcoreapp) documents approval-workflow architecture.
- [rails-engine/flow_core](https://github.com/rails-engine/flow_core) surfaced in discovery as a Rails workflow engine; it was not included in the 59-repository metadata set.

This is a discoverability concern, not a trademark determination. A unique repository description, package namespace and explanatory subtitle can reduce confusion. Whether to rename requires separate availability and legal checks.

## 10. Requirements that change the right architecture

Before selecting a tool or implementing an engine, specify:

| Dimension | Questions |
|---|---|
| Work shape | Independent tasks, ordered steps, dynamic branching, DAGs, data partitions or human approvals? |
| Duration | Milliseconds, minutes, hours or months? Are waits mostly idle? |
| Effects | One database, multiple databases, HTTP services, files or irreversible physical actions? |
| Recovery boundary | Whole task, item, chunk, step, workflow history or process state? |
| Deployment | Existing framework, standalone server, containers, Kubernetes, edge or air-gapped? |
| Load | Arrival rate, bursts, backlog size, task duration distribution and tenant count? |
| Fairness | Can one producer occupy every worker or database connection? |
| Code evolution | What happens when old runs encounter new handler or schema versions? |
| Operators | Who retries, cancels, inspects payloads and resolves uncertain outcomes? |
| Data | Payload size, sensitive fields, retention, deletion, locality and backups? |
| Reliability | Which failures must be tolerated, and what recovery/data-loss window is acceptable? |
| Economics | Infrastructure, on-call effort, upgrades, egress, licenses and integration cost? |

Possible workload-dependent choices:

| Workload | Categories to compare | Why |
|---|---|---|
| Independent email/image/report tasks | Queue libraries or work servers | A full replay runtime may add little value |
| Finite file/dataset processing with bad records | Batch framework or queue plus item ledger | Restart boundaries and partial outcomes matter more than visual graphs |
| Weeks-long approval process | Durable workflow/runtime or process platform | Persistent waits, signals, versioning and audit matter |
| Data warehouse partitions and backfills | Data orchestrators | Data dependencies and historical reruns dominate |
| Existing scripts/containers across machines | Operations/container workflows | Reuse executables and isolate dependencies |
| Business-user integrations | Automation platforms | Connectors, credentials and user editing are central |
| Streaming events with consumer groups | Brokers/streams plus appropriate consumer runtime | Retention, ordering and delivery differ from job completion |

These are starting hypotheses. The actual choice should follow a representative proof of concept.

## 11. The critical failure intervals

~~~mermaid
flowchart TD
  A["Accept request"] --> B["Persist work"]
  B --> C["Claim attempt"]
  C --> D["Perform business effect"]
  D --> E["Record completion"]
  E --> F["Return observed outcome"]
  B --> R["Restart and reconciliation"]
  C --> R
  D --> R
  E --> R
  R --> C
~~~

The difficult intervals are between durable boundaries:

- Response lost after acceptance: producer retries; submission deduplication must return a consistent result.
- Claim recorded but worker crashes: reservation expires; recovery must avoid permanent stranding.
- Effect committed but completion not recorded: another attempt may repeat the effect.
- Completion committed but response lost: retrying the acknowledgment should not reverse or duplicate a terminal transition.
- Lease expires while old work continues: a new attempt can overlap with a stale worker.
- New code meets old execution state: replay, payload or handler compatibility can fail.
- Storage is lost: process recovery alone is insufficient.

When application state and queued work are written to separate systems, a durable handoff mechanism is required. The [transactional outbox pattern](https://microservices.io/patterns/data/transactional-outbox.html) commits application state and an outgoing record together, then relays it. The relay may publish more than once, so consumers still need an appropriate duplicate-handling contract.

Do not confuse an outbox with automatic atomicity across arbitrary databases.

## 12. Progress is a data model

Execution progress and business outcomes answer different questions:

- Execution: queued, leased, running, retrying, waiting, terminal.
- Business: accepted, saved, rejected, skipped, compensated, unresolved.
- Attempt: which worker tried, when, with which code version and what error.

A task can execute successfully and return “all records invalid.” A business effect can commit while the execution system temporarily shows a retry. A status UI needs a documented interpretation for both cases.

For fixed input, a possible accounting identity is:

    total = pending + active + succeeded + rejected + skipped + failed + canceled

Use mutually exclusive item outcomes and a consistent snapshot. Retrying is usually an execution state, not an extra item to add to the total. With dynamic fan-out or unknown input length, percentages may be approximate or unavailable; display counts and stage instead of inventing precision.

Persist the evidence used to reconstruct progress. WebSocket/SSE messages are delivery mechanisms for updates, not necessarily the authoritative record. After reconnect, query saved state and continue from a known position.

## 13. A neutral failure-test specification

The following tests are proposed evaluation criteria, not tests run in this survey.

| Test | Required observation |
|---|---|
| Kill worker before any effect | Accepted work eventually becomes retryable or terminal according to policy |
| Kill worker after effect commit, before acknowledgment | Effect is deduplicated or ambiguity is exposed and reconciled |
| Drop acknowledgment response | Repeated acknowledgment preserves the recorded outcome |
| Duplicate submission concurrently | Logical identity and payload conflict behavior match the documented contract |
| Expire a lease, then release the old worker | Stale engine mutations are rejected; downstream effect policy is verified |
| Lose database connectivity | No false success; bounded waiting/retry; useful operator signal |
| Restart coordinator | Accepted work and progress survive within the stated storage assumptions |
| Restart database | Recovery works with the actual configured persistence mode |
| Exhaust retries | Work reaches an inspectable terminal/dead-letter condition |
| Permanent invalid input | Futile retries do not consume unbounded capacity |
| Slow or blocked dependency | Timeouts, retry budgets and backpressure prevent uncontrolled accumulation |
| Cancel during an effect | Documented cooperative/forced semantics; no claim that already committed effects vanished |
| Deploy changed code during old runs | Supported replay/versioning/payload policy works |
| Flood from one tenant | Resource limits and any promised fairness remain effective |
| Cleanup old histories | Retention removes eligible data without losing active recovery or required deduplication evidence |
| Restore a backup | State and effects are reconciled after the restore point; duplicate risk is assessed |
| Close and reopen observer | State is reconstructed without relying on the previous browser process |
| Interrupt an upload | Upload recovery is tested separately from background execution |

For resumable file transfer, [tus](https://tus.io/faq) is a relevant building block. It solves a different boundary: transferring bytes. A job engine cannot process bytes that were never durably received.

## 14. How to benchmark without misleading yourself

A “jobs per second” number has little value without defining the job and the durability settings.

Use the same hardware, task bodies, payload sizes, worker limits, persistence guarantees, database/broker topology and failure injection across candidates. Include both warmed and cold runs.

Measure:

- Submission latency and durable acceptance throughput.
- Queue delay and time to start, with p50/p95/p99 distributions.
- End-to-end completion for realistic work.
- Recovery time after worker and coordinator failure.
- Duplicate attempts, duplicate effects and unresolved outcomes as separate counts.
- CPU, memory, connections, disk growth, database/WAL or broker write load.
- Progress-query latency while the queue is busy.
- Fairness and completion time for small producers behind a large producer.
- Retention/cleanup cost and the effect of large historical state.
- Upgrade and restore effort, including manual operator actions.

Do not compare a no-op in-memory queue with a durable task that performs multiple database transactions. Do not turn vendor-owned benchmarks into an independent leaderboard. This report makes no “fastest,” “cheapest” or “production proven by our testing” claim.

## 15. Self-hosting and licensing

A realistic self-hosting assessment includes installation, credentials, durable volumes, migrations, dependency updates, resource limits, retention, observability, backup/restore, upgrade compatibility and worker rollout.

“Single binary” and “uses your existing database” can lower one type of complexity while moving it elsewhere. A library can simplify deployment but couple application upgrades to execution history. A separate control plane can centralize operations but add another service to maintain. Kubernetes can help teams that already operate it and burden teams that do not. These are tradeoffs.

License facts checked in primary project materials:

| Project | Observed licensing distinction |
|---|---|
| Inngest | Server/CLI license describes SSPL with delayed Apache publication; SDKs are separately licensed |
| Restate | Server LICENSE is Business Source License 1.1 with a specific additional use grant |
| n8n | Sustainable Use License plus separately licensed enterprise portions |
| Windmill | README distinguishes the distributed Community Edition from a non-enterprise source build under AGPLv3; API clients/specification have separate terms |
| River | Repository metadata reports MPL-2.0; Pro features are distinct |
| Hatchet, Temporal, pg-boss, DBOS TypeScript, Graphile Worker | Repository metadata reports MIT; component/package licenses still warrant checking |
| Dagu | Current repository metadata reports GPL-3.0 |
| Hangfire | README identifies LGPLv3; commercial products are separate |

A GitHub “NOASSERTION” or empty metadata field means the API did not provide a definitive SPDX classification. It does not establish that software has no license. Public source availability does not itself establish unrestricted redistribution or hosted-service rights.

Operational trust also changes the design. A worker running trusted application code is different from a platform executing scripts supplied by other users. Evaluate who may submit task types, read payloads/results, change retry policy, cancel work and register workers. A shared worker credential is not tenant isolation. Container execution is not by itself proof of a secure sandbox. Scope these checks to the intended trust model and validate the actual deployment.

Primary license sources: [Inngest](https://github.com/inngest/inngest/blob/main/LICENSE.md), [Restate](https://github.com/restatedev/restate/blob/main/LICENSE), [n8n](https://github.com/n8n-io/n8n/blob/master/LICENSE.md), [Windmill](https://github.com/windmill-labs/windmill), and each repository's license file. This is a factual inventory, not a legal determination about a particular use.

## 16. What could make a new project relevant?

The broad category already exists. Persistence, retries, a progress API and PostgreSQL are established features across multiple alternatives.

Potential differentiation remains a hypothesis until users or measurements support it:

| Hypothesis | How to test it | What would weaken it |
|---|---|---|
| Easier self-hosting | Compare installation, upgrade and restore with several suitable alternatives | Existing tools are equally simple for the intended operators |
| Clearer partial outcomes | Observe users finding and resolving failed items | Existing dashboards or application code already solve this adequately |
| Better language-neutral protocol | Implement real workers in two unrelated languages | Integration remains more complex than existing work servers |
| Better failure visibility | Time incident diagnosis and reconciliation | It only exposes logs that existing tools already expose |
| Predictable operation on modest hardware | Publish reproducible busy-state, recovery and retention measurements | Performance advantage disappears with equivalent durability |
| Narrower, easier-to-understand contract | Users correctly explain retries, effects and recovery after reading the docs | Simplicity depends on hiding important limitations |
| Better portability | Move an application between deployment environments and restore its state | Hidden dependencies or execution history prevent migration |

The relevant question is not whether the idea has predecessors. It is which specific user problem remains insufficiently solved, and whether a new implementation improves that problem enough to justify adoption and maintenance.

Also compare three strategies: adopting an existing engine; composing an existing primitive with application logic; building a new engine. Evaluate all three against the same requirements. Do not treat custom infrastructure as the default.

## 17. A practical learning sequence

1. Study the commit-before-ack problem. Read Temporal activity semantics and River transactional completion. Write down which side effects lie inside each guarantee.
2. Study reservation/visibility timeouts. Compare Faktory, BullMQ, Asynq and JetStream.
3. Study restartable data processing. Read Spring Batch's execution context and skip/write counters.
4. Study durable workflows. Compare Temporal replay, DBOS steps, Restate journals and OpenWorkflow's embedded model.
5. Study control-plane operation. Compare Hatchet, Conductor and a platform from a different category.
6. Study code evolution. Ask how old executions behave after deployment, schema changes or renamed task types.
7. Study product operations. Compare failed-run inspection, retry/cancel behavior, retention and restore.
8. Design one common failure experiment and run it on a small set of workload-appropriate candidates before deciding.

Read code where the guarantees become real: claim/reservation, acknowledgment, lease expiry, transaction commit, recovery sweep, retention and upgrade handling. A README feature checklist cannot substitute for those paths.

## 18. Reusable research skill specification

Proposed name: durable-systems-research.

Purpose: research, compare and evaluate background jobs, restartable batch processing and durable workflow systems without anchoring on a particular application, stack, vendor or the user's own project.

The instructions below are ready as the core of a skill. They have not been installed. This environment could not write the normal personal-skills location, and the skill service was unreachable from the local execution environment. The research files remain independently usable.

### SKILL.md content

    ---
    name: durable-systems-research
    description: Research and compare background job systems, restartable batch frameworks and durable workflow engines. Use for evidence-based ecosystem surveys, delivery and recovery analysis, self-hosting evaluation and build-versus-adopt decisions.
    ---

    # Durable systems research

    Establish the research question and comparison dimensions before selecting
    candidates. Keep application-specific findings separate unless the user
    explicitly requests a workload-specific recommendation. Do not privilege
    the user's own implementation, a familiar language, storage system or vendor.

    Distinguish queues, batch restart, durable workflows, data orchestration,
    container orchestration, automation platforms, schedulers and brokers.
    Compare overlapping capabilities without treating all categories as substitutes.

    Use primary sources: repository code, license files, release records and
    official documentation. Discover current upstreams and renamed repositories.
    Record the checked date, exact version or commit where available, backend,
    SDK and edition. Separate vendor claims, code observations, executed tests,
    hypotheses and unknowns.

    Sample different architectures, languages, storage systems and maturity
    levels. Include archived or explicitly unmaintained projects where they
    explain a design or ecosystem transition. Do not infer abandonment from
    age, activity from stars, correctness from green CI, or stable support from
    a prerelease.

    Translate broad promises into testable contracts: durable acceptance,
    submission identity, execution/retry policy, progress persistence, recovery
    boundary, cancellation, code evolution, retention and disaster recovery.
    Distinguish worker, coordinator, database, host and storage failures.

    Scope every delivery guarantee. Separate logical submission, dispatch,
    terminal outcome and business effect. Examine the effect-commit-before-ack
    interval, ambiguous responses, concurrent duplicate execution and stale
    workers. Identify the exact transaction or external idempotency boundary.
    Do not erase a valid scoped exactly-once guarantee or extend it beyond
    the documented boundary.

    Compare core, commercial, managed and self-hosted features separately.
    Read actual licenses when classification matters; API metadata alone
    is insufficient. Do not give a legal conclusion about a proposed use.

    Recommend experiments with observable invariants and realistic failure
    injection. Do not invent benchmark results, completion percentages or
    universal rankings. Match benchmark durability, workload and hardware.
    Mark untested behavior as untested.

    For design work, compare adopting, composing and building against the
    same requirements. State differentiation as a falsifiable hypothesis.
    Preserve the user's scope and authorization; research does not authorize
    repository changes, publication or deployment.

    Return a concise findings summary with a sourced detailed report when
    useful, a comparison matrix, a dated repository catalog, limitations and
    the next evidence that would resolve important unknowns.

### Example uses

- “Compare durable workflow engines neutrally, including archived and early projects.”
- “Evaluate this engine's crash-recovery guarantee and identify its transaction boundary.”
- “Assess whether a proposed new job runtime offers anything meaningfully different.”
- “Design a fair comparison between a Redis queue, a SQL queue and a replay workflow engine.”

## 19. Boundaries and remaining unknowns

No application-specific ranking or architecture recommendation is made here. The earlier application-specific inspection is intentionally excluded from this neutral report.

The repository catalog is broad but bounded. Search results can omit private, unindexed or obscure implementations. No completeness claim is made about the entire internet or Git hosting ecosystem.

Most repository evidence was inspected at the default branch on the checked date; it is not a release compatibility guarantee. Fourteen release collections were sampled; the newest returned entry may be a prerelease or one SDK in a multi-component repository. A “Not checked” release cell is not evidence of no releases.

The survey did not execute each engine's test suite, simulate failures on installed deployments, inspect every open issue, qualify security isolation or validate every dependency. Those are follow-on investigations for a narrower candidate set.

Specific next evidence should follow the chosen research question: workload measurements for performance decisions; exact tagged code and fault tests for recovery guarantees; operator trials for usability; current release matrices for feature parity; and actual license interpretation for intended redistribution or hosted use.

