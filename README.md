# rate-limit-go

`rate-limit-go` is a small library for request rate limiting at service boundaries.

It is intended for HTTP middleware, gRPC interceptors, gateway checks, and queue
consumer wrappers. It controls request speed, not business quota or paid API
usage.

## Scope

- Request rate limiting with window, limit, and burst semantics.
- Actor, IP, fingerprint, session, and global dimensions.
- Pluggable stores such as Redis or local memory.
- Optional framework adapters outside the core package.

## Non-goals

- Token, cost, or fixed-period quota accounting.
- Business database access.
- Zap, Gin, or project-specific logging dependencies.
- LLM, tool, or third-party API billing logic.

See [docs/design.md](docs/design.md) for the design.
