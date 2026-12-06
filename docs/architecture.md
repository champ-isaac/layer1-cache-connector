# Architecture and development

Part of the [layer1-cache-connector README](../README.md).

## Architecture

How the packages fit together. Backends depend on the root package, never the other way round, so the root stays free of backend code. A backend in another module registers itself the same way `inmemory` does.

```mermaid
flowchart TB
    app["Your program"]

    subgraph core["cache (root package, no backend imports)"]
        iface["Cache interface<br/>Get / Set / Delete / Ping / Close"]
        reg["Registry<br/>FromFile / FromConfig / Open / FromEnv<br/>Register / Backends"]
        lim["Limits<br/>max_memory + eviction_policy<br/>PolicySpec = Scope x Rank<br/>Evictable(hasTTL)"]
    end

    subgraph l1["layer1-cache-connector"]
        mem["inmemory<br/>inmemory:<br/>bounded store, sampled eviction"]
        ct["cachetest<br/>shared contract suite"]
    end

    subgraph l2["layer2-cache-connector (separate module)"]
        srv["redis, valkey, memcached<br/>register their own schemes"]
    end

    heap[("process memory")]
    servers[("Redis, Valkey and Memcached servers")]

    cfg[/"cache.yaml<br/>driver: inmemory"/]
    cfg -->|"read at start-up"| reg
    app -->|"cache.FromFile(path), Open(dsn) or FromEnv()"| reg
    mem -->|"Register(scheme, factory)"| reg
    srv -.->|"Register(scheme, factory)"| reg
    mem -->|"implements"| iface
    srv -.->|"implements"| iface
    reg -->|"validates, then passes max_memory and eviction_policy as DSN query"| mem
    mem -->|"read with LimitsFromQuery"| lim
    ct -.->|"run by each backend's tests"| mem
    ct -.->|"run by each backend's tests"| srv

    mem -->|"enforces the limit"| heap
    srv -.-> servers
```

### Memory limits and eviction: design

One typed model sits in the root package (`limits.go`). Each of the eighteen policies is a row of a table, a `PolicySpec` with a **scope** (all keys, or only keys with a TTL) and a **rank** (none, least recently used, least frequently used, random, shortest TTL, or local). The ten local policies share the rank `local`, which says that a server cannot apply them. Outside `inmemory` there is no `switch` over policy names. The one rule that decides whether a key may be evicted is `PolicySpec.Evictable(hasTTL)`: a volatile scope only admits a key that has a TTL, and there is no fallback to the all-keys scope.

The settings cross two boundaries, and each is checked once. At the config boundary (`ReadConfig`, `FromConfig`, `FromEnv`) the text is parsed into typed `Limits`, a bad value fails before any backend is opened, and the values are merged into the DSN query, so the config file, the DSN and the environment all reach a backend the same way. At the backend boundary each factory reads `Limits` with `LimitsFromQuery` and acts on it. The root package never imports a backend.

The in-memory backend keeps its map and adds, only when a limit is set, two index slices (every entry, and the entries that have a TTL), a running byte count, a write counter, and a per-entry recency stamp and use counter. A write that does not fit evicts under the same write lock that already guards the map. `Get` still takes only the read lock. A read copies the write counter into the key's stamp and raises its use counter with atomics, and only a write advances the counter, so concurrent readers never write to a shared word. A local policy replaces the sampling with an unexported `evictor` of four calls (`add`, `hit`, `remove`, `victim`), one file per algorithm. The limiter calls `remove` from the one place every removal goes through, so an evictor cannot fall out of step with the map. With `max_memory: 0` none of this exists, which keeps the unlimited path as it was. Without that setting, the default limit makes it exist.

## Development

### Tests

```
go test -race -coverpkg=./... -cover ./...   # unit tests; CI fails below 90% total coverage
```

No server or Docker is needed. `-coverpkg=./...` counts the shared `cachetest` package, which `inmemory` exercises.

The verification skills run the real code a second way. `.claude/skills/verify-layer1-cache-connector/scripts/verify.sh all` drives the public API the way a consumer does. `.claude/skills/formal-verify-ttl/scripts/verify.sh check` checks the TTL rule and the memory-limit path over every case in a stated bound.

`go.mod` is vendored locally (`vendor/` is not committed). Run `go mod vendor` after changing dependencies.
