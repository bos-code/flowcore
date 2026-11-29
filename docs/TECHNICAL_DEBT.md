# Technical debt

- Temporary Go 1.23 module minimum: raise before engine implementation and verify on supported pinned toolchain.
- PostgreSQL Compose and CI unverified: run on actual environment before claiming readiness.
- Authentication and tenant isolation deliberately deferred; no public exposure.
- License and supported toolchain selection remain open; no distribution release.
