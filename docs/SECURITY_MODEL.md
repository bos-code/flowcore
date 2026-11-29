# Security model

Trust boundary: local trusted clients and workers only. No authentication yet; literal loopback addresses enforced and database host port local. Loopback is not sufficient for a hostile shared host. No production data, arbitrary callback URLs, shell execution or public exposure. Before real integration define API/worker credentials, tenant authorization, TLS, request and concurrency limits, retention and sanitized logs. CI should use minimal permissions. Review dependencies and container supply chain before distribution.
