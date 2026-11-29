# Goals and non-goals

Build independent, self-hostable Go execution infrastructure with durable acceptance, recoverable tasks, explicit failure outcomes and low operational cost. First validate it with synthetic workloads, then a controlled bulk-question import pilot. Study Pro retains validation, permissions and business writes. Do not claim the import problem is fixed without reproducing its baseline failure.

Non-goals: arbitrary untrusted code execution, universal HTTP proxy, application database ownership, AI dependency, mandatory cloud, Redis/Kafka/Kubernetes without measured need, premature dashboards or workflow DSL. No paid services.
