# Goals and non-goals

Build independent, self-hostable Go execution infrastructure with durable acceptance, recoverable tasks, explicit failure outcomes and low operational cost. First validate it with synthetic workloads, then a controlled bulk-question import pilot. Study Pro retains validation, permissions and business writes. Do not claim the import problem is fixed without reproducing its baseline failure.

Non-goals: arbitrary untrusted code execution, universal HTTP proxy, application database ownership, AI dependency, mandatory cloud, Redis/Kafka/Kubernetes without measured need, premature dashboards or workflow DSL. No paid services.

The long-term [capacity target](../ROADMAP.md#capacity-goal-1000000-tasks) is 1,000,000 tasks across bounded jobs in a documented, reproducible qualification run. This does not change request limits or imply current support.
