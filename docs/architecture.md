# Architecture and development

Part of the [layer1-cache-connector README](../README.md).

## Architecture

How the packages fit together. Backends depend on the root package, never the other way round, so the root stays free of backend code. A backend in another module registers itself the same way `inmemory` does. Redis, Valkey and Memcached are such backends: they live in [layer2-cache-connector](https://github.com/champ-isaac/layer2-cache-connector), not here.

```mermaid
flowchart TB
    app["Your program"]

    subgraph core["cache (root package, no backend imports)"]
        iface["Cache interface<br/>Get / Set / Delete / Ping / Close"]
        reg["Registry<br/>FromFile / FromConfig / Open / FromEnv<br/>Register / Backends"]
        lim["Limits<br/>max_memory + eviction_policy<br/>PolicySpec = Scope x Rank<br/>Evictable(hasTTL)"]
    end

    subgraph l1["layer1-cache-connector"]
        mem["inmemory<br/>inmemory:<br/>bounded store, eighteen eviction policies"]
        ct["cachetest<br/>shared contract suite"]
    end

    subgraph l2["layer2-cache-connector (separate module, not in this repo)"]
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
    mem -->|"read with LimitsWithDefault"| lim
    ct -.->|"run by each backend's tests"| mem
    ct -.->|"run by each backend's tests"| srv

    mem -->|"enforces the limit"| heap
    srv -.-> servers
```

### Package layout

The root package is four files: `cache.go` (the `Cache` interface and `ErrNotFound`), `json.go` (`SetJSON`, `GetJSON`), `limits.go` (the memory limit types and `LimitsFromQuery`, `LimitsWithDefault`) and `registry.go` (`Register`, `Open`, the config loaders). It imports no other package of this module. `inmemory` is split by what each file does, and its eviction policies sit under `inmemory/internal`, so only `inmemory` can import them.

```mermaid
flowchart LR
    root["cache (root)"]

    subgraph im["inmemory"]
        reg["factory.go, adapter.go<br/>registers the scheme, wraps Client as cache.Cache"]
        cl["client.go, options.go, janitor.go<br/>the map, ttl, sweep, Close"]
        lm["limited_set.go, limiter.go, ranking.go<br/>byte count, evict on write, sampling"]
        ev["evictor.go<br/>evictor interface, newEvictor"]
    end

    subgraph in["inmemory/internal"]
        pol["evict/…<br/>one package per policy: fifo, lru, clock, sieve, lfu, slru, twoQ, s3fifo, arc"]
        gh["evict/ghost<br/>names of evicted keys"]
        core["core<br/>Entry, List, Bucket"]
    end

    reg -->|"Register, LimitsWithDefault"| root
    reg --> cl
    cl --> lm
    lm --> ev
    ev -->|"newEvictor builds one"| pol
    cl --> core
    pol --> core
    pol -->|"arc, twoQ, s3fifo"| gh
```

`inmemory/tests` holds the tests that use only the public API. The tests that use unexported names (`entry`, the limiter, the clock) stay in package `inmemory`.

### Memory limits and eviction: design

One typed model sits in the root package (`limits.go`). Each of the eighteen policies is a row of a table, a `PolicySpec` with a **scope** (all keys, or only keys with a TTL) and a **rank** (none, least recently used, least frequently used, random, shortest TTL, or local). The ten local policies share the rank `local`, which says that a server cannot apply them. Outside `inmemory` there is no `switch` over policy names. The one rule that decides whether a key may be evicted is `PolicySpec.Evictable(hasTTL)`: a volatile scope only admits a key that has a TTL, and there is no fallback to the all-keys scope.

The settings cross two boundaries, and each is checked once. At the config boundary (`ReadConfig`, `FromConfig`, `FromEnv`) the text is parsed into typed `Limits`, a bad value fails before any backend is opened, and the values are merged into the DSN query, so the config file, the DSN and the environment all reach a backend the same way. At the backend boundary each factory reads `Limits` from the DSN query with `LimitsFromQuery` and acts on it. The `inmemory` factory uses `LimitsWithDefault`, which is `LimitsFromQuery` plus the default limit of 256 MB and the `allkeys-lru` policy when `max_memory` is not set. The root package never imports a backend.

The in-memory backend keeps its map and adds, only when a limit is set, two index slices (every entry, and the entries that have a TTL), a running byte count, a write counter, and a per-entry recency stamp and use counter. A write that does not fit evicts under the same write lock that already guards the map. `Get` still takes only the read lock. A read copies the write counter into the key's stamp and raises its use counter with atomics, and only a write advances the counter, so concurrent readers never write to a shared word. A local policy replaces the sampling with an `evictor` (an unexported interface in `inmemory/evictor.go`) of four calls (`Add`, `Hit`, `Remove`, `Victim`), one package per algorithm under `inmemory/internal/evict/<policy>`. The methods are exported because the policy packages are separate packages. A policy may also take `Announce` (a key is about to be added) and `Resized` (an overwrite changed the size). The limiter calls `Remove` from `limiter.unlink`, the one place every removal goes through, so an evictor cannot fall out of step with the map. With `max_memory: 0` none of this exists, which keeps the unlimited path as it was. Without that setting, the default limit makes it exist.

## Development

### Tests

```
go test -race -coverpkg=./... -cover ./...   # unit tests; CI fails below 90% total coverage
```

No server or Docker is needed. `-coverpkg=./...` counts the shared `cachetest` package and the policy packages under `inmemory/internal`, which `inmemory` exercises. The policy packages have no tests of their own.

The verification skills run the real code a second way. `.claude/skills/verify-layer1-cache-connector/scripts/verify.sh all` drives the public API the way a consumer does. `.claude/skills/formal-verify-ttl/scripts/verify.sh check` checks the TTL rule and the memory-limit path over every case in a stated bound.

`go.mod` is vendored locally (`vendor/` is not committed). Run `go mod vendor` after changing dependencies.
