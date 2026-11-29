# REST API

Implemented: GET /health/live => 200 {"status":"alive"}; GET /health/ready => 503 {"status":"engine_not_configured"}.

Proposed: POST /v1/jobs, GET /v1/jobs/{id}, GET /v1/jobs/{id}/tasks, POST /v1/workers/claim, POST /v1/tasks/{id}/heartbeat, /complete and /fail. Job submission must commit before acceptance; conflicting idempotency key => 409. Worker updates require current lease/token. Limit request bodies, use paginated tasks and structured sanitized errors. No job routes are available yet; do not use this document as an active contract.
