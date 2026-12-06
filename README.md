# layer1-cache-connector

layer1-cache-connector is a Go module that puts one small interface, `cache.Cache` (`Get`, `Set`, `Delete`, `Ping`, `Close`), in front of a cache, and ships one backend, a bounded **in-memory** store. You write your code once against the interface. A YAML file, a DSN or an environment variable picks the backend when the program starts.

This module is layer 1 of two. It holds the interface, the registry that picks a backend by name, the memory limits and eviction policies, the contract test suite, and the in-memory cache with its eviction algorithms. The server backends (Redis, Valkey and Memcached) live in [layer2-cache-connector](https://github.com/champ-isaac/layer2-cache-connector). They register into this module's registry, so the same config file and the same `cache.Cache` code work with them.

## What it does for your project

- **One interface for tests and production.** Use the in-memory backend in tests and local development. A backend from layer 2 can take its place in production without a code change.
- **A cache that cannot grow without a bound.** The in-memory backend has a default limit of 256 MB with the `allkeys-lru` policy. Eighteen eviction policies are available through two settings, `max_memory` and `eviction_policy`. Eight are the Redis policies. Ten are exact algorithms that only this module runs (see [Local policies](#local-policies)). A write that does not fit returns `cache.ErrOutOfMemory`.
- **One place for connection settings.** Other programs load them through this module and do not define their own.
- **Mistakes show up at start-up.** The config file is strict, so a typo or a bad value fails before the first request. Errors never contain the DSN, so a password does not reach your logs.
- **One TTL rule.** A positive ttl expires the value and a ttl of zero or less never does.
- **A contract suite for new backends.** `cachetest` runs the same behaviour tests against any `cache.Cache`, so a backend written elsewhere can prove it behaves like this one.

Two things to know first. The in-memory backend is per process, so it is not for sharing between replicas. And switching drivers in a running system is a data migration, not a toggle (see [Before you switch drivers](#before-you-switch-drivers)).

Module path `github.com/champ-isaac/layer1-cache-connector`. Requires Go 1.26.0 or newer.

## Quick start

```go
import (
    "github.com/champ-isaac/layer1-cache-connector"
    _ "github.com/champ-isaac/layer1-cache-connector/inmemory" // registers the in-memory backend
)
```

Name the backend in a file:

```yaml
# cache.yaml
driver: inmemory
```

Open it and use it:

```go
c, err := cache.FromFile(ctx, "cache.yaml")
if err != nil { return err }
defer c.Close()

err = c.Set(ctx, "user:42", []byte("ada"), time.Hour) // ttl 0 or less means no expiry
v, err := c.Get(ctx, "user:42")
if errors.Is(err, cache.ErrNotFound) { /* a miss */ }
fmt.Println(string(v)) // ada
```

To run on Redis, Valkey or Memcached, import the layer 2 module's package for that backend and change the file to `driver: redis` with a `url:`. See the [layer2-cache-connector](https://github.com/champ-isaac/layer2-cache-connector) README. Nothing else in your code changes.

Jump to: [Packages](#packages) · [Use](#use) · [Config file](#choosing-the-driver-from-a-config-file) · [Memory limits](#memory-limits-and-eviction) · [Extending](#extending) · [Architecture](#architecture) · [Development](#development)

## Packages

| Package | What it does |
|---|---|
| `cache` (root) | The `Cache` interface (`Get`, `Set`, `Delete`, `Ping`, `Close`), `ErrNotFound`, and the registry: `FromFile(ctx, path)`, `ReadConfig(path)`, `FromConfig(ctx, Config)`, `Config.DriverName()`, `Open(ctx, dsn)`, `FromEnv(ctx)`, `Register`, `Backends`, and the memory limit types `Limits`, `EvictionPolicy`, `ErrOutOfMemory`. Also `SetJSON` and `GetJSON` |
| `inmemory` | Process-local map with TTL, swept in the background, with an optional memory limit and eighteen eviction policies. Scheme `inmemory` |
| `cachetest` | The behaviour every backend must have, run from each backend's tests |

The root package has no backend dependency. Each backend registers itself in `init`, like a `database/sql` driver. Import the backend package to compile it in and choose it at run time:

```go
import (
    "github.com/champ-isaac/layer1-cache-connector"
    _ "github.com/champ-isaac/layer1-cache-connector/inmemory"
)
```

## Use

```go
c, err := cache.Open(ctx, "inmemory:?max_memory=64mb")
// or let a config file decide (see below), or the environment:
c, err = cache.FromFile(ctx, "cache.yaml")
c, err = cache.FromEnv(ctx)
if err != nil { return err }
defer c.Close()

err = c.Set(ctx, "key", []byte("value"), time.Hour) // ttl 0 or less means no expiry
v, err := c.Get(ctx, "key")                         // cache.ErrNotFound on a miss, for every backend
fmt.Println(string(v))
err = c.Delete(ctx, "key")                          // deleting a missing key is not an error
```

To store a struct, map or slice, use `cache.SetJSON` and `cache.GetJSON`. They wrap `Set` and `Get` with `encoding/json`, on every backend:

```go
type User struct{ Name string `json:"name"` }

err = cache.SetJSON(ctx, c, "user:42", User{Name: "ada"}, time.Hour)
u, err := cache.GetJSON[User](ctx, c, "user:42") // cache.ErrNotFound on a miss, a JSON error if the stored bytes are not a User
fmt.Println(u.Name)
```

`SetJSON` returns the encoding error and does not call `Set` when the value cannot be encoded. `GetJSON` returns the zero value with any error.

Values are `[]byte`. A returned slice is yours to modify. Every backend passes the same tests (`cachetest`), so code written against `cache.Cache` behaves the same on all of them.

### DSNs

| Backend | DSN |
|---|---|
| in-memory | `inmemory:` or `inmemory:?cleanup_interval=30s` or `inmemory:?max_memory=64mb&eviction_policy=allkeys-lru` |

An error from `Open` never contains the DSN, because it can hold a password. A backend from layer 2 defines its own DSN format. The registry passes `max_memory` and `eviction_policy` to it as query parameters.

### Environment

`cache.FromEnv` is the same lookup with the values taken from the environment instead of a file. It opens `CACHE_URL` if it is set. Otherwise it opens the backend named by `CACHE_BACKEND` (default `inmemory`). Unset or empty keeps the default.

| Variable | Meaning | Default |
|---|---|---|
| `CACHE_URL` | a DSN; wins over `CACHE_BACKEND` | none |
| `CACHE_BACKEND` | the name of a registered backend, `inmemory` here | `inmemory` |
| `CACHE_MAX_MEMORY` | memory limit, for example `64mb`; same meaning as `max_memory` in the config file | `256mb` on `inmemory` |
| `CACHE_EVICTION_POLICY` | one of the eighteen policies; same meaning as `eviction_policy` | `allkeys-lru` with the default limit, `noeviction` with a `max_memory` you set |

Values are trimmed. A backend from layer 2 reads further variables of its own, such as the server address.

### Backend differences

- **In-memory** is per process. It is for tests, local development and single-instance use, not for sharing between replicas. It enforces the memory limit and the eviction policy itself.
- Backends from layer 2 differ in details such as key rules and TTL rounding. Their README lists them.
- Anything beyond the five methods is on the backend's own client type.

## Choosing the driver from a config file

The usual way to use the module. Import the backends you want, name the driver in a YAML file, and read it at start-up:

```yaml
# cache.yaml
driver: inmemory                       # a registered backend; inmemory is the one in this module
url: "inmemory:?cleanup_interval=30s"  # optional DSN. Its scheme must agree with driver
max_memory: 256mb                      # optional memory limit. 0 means no limit. Unset: 256mb on inmemory
eviction_policy: allkeys-lru           # optional. Unset: allkeys-lru with the default limit, noeviction with a max_memory you set. See Memory limits and eviction
```

Set `driver`, `url`, or both. A file that sets neither is an error. `max_memory` and `eviction_policy` are optional and are explained in [Memory limits and eviction](#memory-limits-and-eviction).

```go
c, err := cache.FromFile(ctx, "cache.yaml")
```

To use another driver, change `driver:` and restart the process. Nothing is recompiled, because `FromFile` only looks the name up in the registry. The driver's package must be compiled in.

### What the file may contain

- **Neither `driver` nor `url` is an error.** An empty file, a file with only comments, and blank values all fail with `cache: config <path> sets neither driver nor url`. Nothing silently falls back to `inmemory`.
- **`driver` and `url` must agree.** If both are set, the `url` scheme must be the driver name or its TLS variant. A backend declares its own TLS pair when it registers (see "Adding a backend"). Anything else is an error, for example `driver: inmemory` with `url: other://host` fails with `cache: driver "inmemory" does not match the url scheme "other"`. The error never prints the URL.
- **One YAML document only.** A file with a second document that has content (after a `---` line) is rejected with `cache: config <path> has more than one YAML document`, so the second one is never ignored silently. Empty documents (nothing in them, or only a comment) are skipped wherever they are, so a stray `---` before the config or after it is accepted. A file that has only empty documents fails with the neither-`driver`-nor-`url` error above. A syntax error in a later document is reported as a syntax error (see "YAML errors" below).
- **Quote the DSN.** Some DSNs are not valid as plain YAML. For example `url: inmemory:` fails to parse with a YAML syntax error, so write `url: "inmemory:"`.

### When it fails

- Unknown keys are an error, so a typo such as `drivr:` fails at start-up instead of silently selecting a default. The error does not name the key (see "YAML errors" below).
- **Unknown driver error.** A name that is not registered fails with this text (the list is what your program has imported):

  ```
  cache: unknown backend "nope" (registered: inmemory); did you import its package?
  ```

  It names the driver you wrote and lists the registered drivers. It never echoes a DSN or URL: a value that is not a plain name, such as a DSN put in `driver:` by mistake, is shown as `(not a valid name)`, so a password in it does not reach logs. A DSN in `url:` with an unknown scheme is reported by its scheme only.
- **YAML errors name the file and the stage, never the parser's message**, because that message can quote text from the file, such as a password. The two forms are `cache: parse config <path>: YAML syntax error` (the file is not valid YAML) and:

  ```
  cache: parse config <path>: invalid YAML content (expected one mapping with only the keys "driver", "url", "max_memory" and "eviction_policy", each set once, and text values)
  ```

  The second form is valid YAML that this config does not accept. One message covers every such case: an unknown key (such as `drivr:`), a duplicate key (`driver:` twice), a document that is not a mapping (a plain scalar such as `inmemory`, or a list), and a value that is not text (such as `driver: [inmemory]`). To find the problem, check the file yourself; the error gives no line number.

### In your own program

- If your program already has its own config struct, embed `cache.Config` (it has the same `driver` and `url` yaml keys) and call `cache.FromConfig(ctx, cfg.Cache)`. The file is then read by your loader, not by this module. `FromConfig` checks that `driver` and `url` agree, as above. Only `FromFile` rejects a config that sets neither; `FromConfig` with both empty opens `inmemory`.
- **Which driver is running.** `Cache` has no name method. Read the resolved driver from the config instead. `Config.DriverName()` returns the backend name that `FromConfig` opens: the `url` scheme if `url` is set, else `driver`, else `inmemory`, in lower case. `FromFile` is `ReadConfig` followed by `FromConfig`, so to log the driver, call those two yourself:

  ```go
  cfg, err := cache.ReadConfig("cache.yaml")   // reads and checks the file, opens nothing
  if err != nil { ... }
  log.Printf("cache driver: %s", cfg.DriverName())
  c, err := cache.FromConfig(ctx, cfg)         // same as cache.FromFile(ctx, "cache.yaml")
  ```

  With an embedded `cache.Config`, call `cfg.Cache.DriverName()` the same way. This is better than logging `cfg.Driver`, which is empty when the default applies and is overridden by `url`. `DriverName` does not check that the backend is registered or that `url` and `driver` agree; `FromConfig` does that. It returns `""` when the value is not a plain name or `url` does not parse, so a DSN never ends up in a log line. The `Cache` interface is unchanged, and the value returned by `FromFile` and `FromConfig` is the backend's own type, not a wrapper.
- `FromEnv` does not use the agreement check: `CACHE_URL` still wins over `CACHE_BACKEND` (see Environment).

### The driver is fixed at start-up

The driver is chosen once, when the program starts. Changing the file while the process runs has no effect.

### Before you switch drivers

- **Switching is a data migration, not a toggle.** In a rolling restart, replicas on `inmemory` and replicas on a server backend do not share deletes, so reads can be stale for up to the TTL. The new driver also starts empty, so the origin of the data can see a burst of load, and this module has no protection against that. Try a rolling restart in staging first.
- **The drivers are not fully interchangeable.** A server backend can reject keys that `inmemory` accepts, such as the empty key or a very long key, and it can round a TTL. A switch can start fine and then fail at the first `Set` with such a key, not at start-up. Test the switch in staging.

## Memory limits and eviction

A cache that only grows is a memory leak with a nice name. Two optional settings bound it. Both can be set in the config file, in the DSN (`?max_memory=...&eviction_policy=...`), or in the environment (`CACHE_MAX_MEMORY`, `CACHE_EVICTION_POLICY`).

```yaml
driver: inmemory
max_memory: 64mb              # bytes, or a whole number with b, kb, mb or gb (powers of 1024). 0: no limit. Unset: 256mb on inmemory
eviction_policy: allkeys-lru  # one of the policies below. Unset: allkeys-lru with the default limit, noeviction with a max_memory you set
```

- Set a value in one place only. A value in both the config and the `url` is an error, so the winner is never a guess.
- A bad size or an unknown policy name fails at start-up, before any backend is opened, and the error lists the valid names.
- With no `max_memory` the `inmemory` backend uses the default limit of 256 MB and the `allkeys-lru` policy (see below), so it is never unlimited unless you write `max_memory: 0`. With no limit at all, the policy has no effect (as in Redis).

| Policy | Behaviour when the limit is reached | Typical use |
|---|---|---|
| `noeviction` | Rejects the write. Reads and deletes still work | Persistent data |
| `allkeys-lru` | Evicts the least recently used key, from all keys | General-purpose cache |
| `allkeys-lfu` | Evicts the least frequently used key, from all keys | Frequently accessed data |
| `allkeys-random` | Evicts any key at random | Access pattern does not matter |
| `volatile-lru` | Evicts the least recently used key **that has a TTL** | Mixed persistent and cached data |
| `volatile-lfu` | Evicts the least frequently used key that has a TTL | Mixed workloads with hot cached keys |
| `volatile-random` | Evicts a random key that has a TTL | Simple TTL-based caching |
| `volatile-ttl` | Evicts the key with the shortest remaining TTL | Expiration-priority workloads |
| `fifo` | Evicts the key that was stored first. A read changes nothing | Cheapest bookkeeping, scan-heavy data |
| `lru` | Evicts the least recently used key, exactly | General-purpose cache that needs a precise order |
| `clock` | Second chance. Skips a key that was read since the hand last passed | LRU-like hit ratio with cheap reads |
| `sieve` | Evicts a key that was not read since the hand last passed, and leaves read keys in place | Skewed traffic with scans |
| `lfu` | Evicts the least used key, exactly, and the oldest among equals. Counts never age | Stable hot set |
| `lfu-aging` | Like `lfu`, but every 16,384 writes it halves every key's count, so old popularity fades | Hot set that changes over time |
| `slru` | Two segments. A key read once is promoted to a protected segment, and probation is evicted first | Scans that must not push out hot keys |
| `2q` | A new key waits in a FIFO. Only a key that comes back after being evicted is kept in the LRU | Scan-heavy traffic |
| `s3-fifo` | Three FIFO queues and a ghost list. A read costs one atomic increment | High read concurrency |
| `arc` | Two LRU lists and two ghost lists, with a target that adapts to the workload | Workloads that shift between recency and frequency |

A write the cache cannot make room for returns an error that satisfies `errors.Is(err, cache.ErrOutOfMemory)`. The old value of the key, if there was one, is kept.

### Local policies

`fifo`, `lru`, `clock`, `sieve`, `lfu`, `lfu-aging`, `slru`, `2q`, `s3-fifo` and `arc` are exact algorithms that only `inmemory` runs. A server cannot apply them, so a layer 2 backend rejects them when it opens, and `cache.EvictionPolicy.Local()` tells you which names those are. They differ from the sampled `allkeys-*` policies in three ways.

- They are exact. `lru` always evicts the oldest use. `allkeys-lru` picks the oldest of a sample of 5 keys, and it also counts the keys used between two writes as equally recent (see [How `inmemory` enforces the limit](#how-inmemory-enforces-the-limit)).
- They evict any key, as an `allkeys-*` policy does. Every one of them takes a write that fits once all other keys are gone.
- An expired key is removed before a live one is evicted.

| Policy | A read | Cost of a read | Keeps |
|---|---|---|---|
| `fifo` | does nothing | none, read lock only | nothing it has not stored last |
| `lru` | moves the key to the front | one short lock shared by readers | the keys used most recently |
| `clock` | sets a mark | one atomic store, read lock only | keys read since the hand passed |
| `sieve` | sets a mark | one atomic store, read lock only | keys read since the hand passed, in place |
| `lfu` | raises the key's count and moves it | one short lock shared by readers | the keys used most often |
| `lfu-aging` | raises the key's count and moves it | one short lock shared by readers | the keys used most often lately |
| `slru` | promotes a probationary key, or moves a protected one to the front | one short lock shared by readers | keys that were read twice, in a segment of 80% of `max_memory` |
| `2q` | nothing for a new key, moves a key in the LRU to the front | a short lock for a key in the LRU, none otherwise | keys that came back after being evicted |
| `s3-fifo` | raises a count from 0 to 3 | one atomic compare-and-swap, read lock only | keys read twice, and keys that were evicted and came back |
| `arc` | moves the key to the front of the list of keys seen twice | one short lock shared by readers | keys seen twice, in a share that adapts |

An overwrite counts as a read. A key is never evicted by the write that replaces it.

`lfu-aging` is `lfu` with a decay. Every 16,384 writes it halves the count of every key, rounding down and never below 1, so a key that was hot long ago fades unless it keeps being used. A write is a new key or an overwrite, and one that is refused does not count. The interval is the constant `lfuAgingInterval` in `inmemory`. It is the same for every cache and is not a setting. When two counts meet after a halving, the keys that had the higher count are treated as the newer, so among equals they are evicted last. The aging halves one count for each group of keys that share a count, so a pass costs as much as the number of distinct counts and not the number of keys. On a laptop one pass took 0.4 to 25 µs on caches of 100,000 to 1,000,000 keys with 7 to 1,000 distinct counts. Visiting every key took 1 to 100 ms on the same caches. A pass would approach the number of keys only if nearly every key had a different count. It still runs under the write lock, so it pauses reads and writes, but for microseconds.

`2q`, `s3-fifo` and `arc` remember the names of keys they evicted, in ghost lists. A ghost holds a key and its size and no value, so it is not counted against `max_memory`. Each policy bounds its ghosts by the number of keys in the cache. The sizes used for the shares (`slru` 80%, `2q` 25%, `s3-fifo` 10%) are bytes of `max_memory`. The first queue of `2q` and of `s3-fifo` always holds at least one key, even when its share is smaller than that.

### Volatile policies and keys without a TTL

A `volatile-*` policy only ever evicts a key that has a TTL. It does not look at the other keys. If a write needs room and **no key has a TTL**, the write is **rejected** with `ErrOutOfMemory`. It does **not** fall back to the matching `allkeys-*` policy, because that would evict the persistent keys the policy exists to protect, and the data loss would be silent. The error says that no key has a TTL, so the cause is visible. A key whose TTL has already passed does not count: it is removed before the write is rejected.

The rule is one pure function, `cache.PolicySpec.Evictable(hasTTL)`, so every backend that enforces a policy applies the same rule. If you want a full cache to always accept writes, use an `allkeys-*` policy, or give every key a TTL.

### The default limit

`inmemory` applies a default limit when `max_memory` is not set anywhere (config file, DSN or `CACHE_MAX_MEMORY`). The default is **256 MB, which is 256 × 1024 × 1024 = 268,435,456 bytes**, the same as writing `max_memory: 256mb`. It is a limit on the size counted for entries (see below), not on process memory.

- A limit you set, in any of the three places, replaces the default. It can be smaller or larger. `max_memory: 0` still means no limit, so that is how a single cache opts out.
- The policy is `allkeys-lru` unless you set `eviction_policy`. When the 256 MB is full, the least recently used key is evicted and the write is accepted, so the cache keeps working. An evicted key then reads as a miss. To refuse writes instead, set `eviction_policy: noeviction`, and a full cache returns `ErrOutOfMemory`. A policy you set is never replaced. A limit you set yourself with `max_memory` and no policy keeps `noeviction`: the `allkeys-lru` default goes with the default limit only.
- An `eviction_policy` with no `max_memory` acts on the default limit.
- The default applies to `inmemory` only. A backend from layer 2 does not get a default limit, because that would change a server it does not own. `inmemory.New()` called directly in Go code stays unlimited unless you pass `inmemory.WithMaxMemory`.

A program can change the default for every cache it creates after that. Call this once at start-up, before opening a cache:

```go
cache.SetDefaultMaxMemory(512 << 20) // 512 MB for caches that set no max_memory
cache.SetDefaultMaxMemory(0)         // no default: an unset max_memory is unlimited again
n := cache.DefaultMaxMemory()        // the current default, in bytes
```

`SetDefaultMaxMemory` panics on a negative value, as `Register` panics on a bad argument. It does not change a cache that is already open.

### How `inmemory` enforces the limit

The size counted for an entry is `len(key) + len(value) + 180` bytes, which is an estimate of what the cache holds and not the process's resident memory. The 180 is 128 bytes for the entry struct, about 44 for its slot in the key map and 8 for its pointer in the key list. It leaves out the pointer for a key's ttl, the rounding of the key and value strings, and the ghost keys of `arc`, `2q` and `s3-fifo`. A test fails if the entry struct grows past its 128 bytes, so the 180 cannot drift away from the code. The victim is chosen from a sample of up to 5 keys, as Redis does, so `lru`, `lfu` and `ttl` are approximate when more than 5 keys qualify. Recency in `allkeys-lru`, `volatile-lru` and the tie-break of `allkeys-lfu` and `volatile-lfu` is approximate in a second way: recency ties are broken per write interval. Recency is the number of writes that came before a key's last use. A read does not advance anything shared, so the keys used between the same two writes tie, and the sample may evict any of them first. A key used after a write is always more recent than a key last used before it. If you need the exact order of reads, use the `lru` policy, which pays for it with one short lock per read. An expired key in the sample is always evicted first. `lfu` counts accesses and does not age them. An entry larger than the whole limit is rejected without evicting anything. Expired keys that the background sweep has not removed yet do not block a write. When no key can be evicted (`noeviction`, or a `volatile-*` policy with no other key to choose), the cache removes every expired key first and rejects the write only if that frees nothing.

The local policies do not sample. See [Local policies](#local-policies).

A backend from layer 2 passes the limit and policy to its server, or refuses them when the server cannot take them. Its README says which.

## Extending

### Adding a backend

Write a type that implements `cache.Cache` and register a factory in `init`. This is how layer2-cache-connector adds Redis, Valkey and Memcached:

```go
func init() { cache.Register("mystore", func(ctx context.Context, u *url.URL) (cache.Cache, error) { ... }) }
```

If the backend also has a TLS scheme, register that scheme too and name it with `cache.WithTLS` on the plain one:

```go
func init() {
    cache.Register("mystore", factory, cache.WithTLS("mystores")) // declares the pair
    cache.Register("mystores", tlsFactory)                        // the TLS scheme still needs its own Register
}
```

`WithTLS` only records that `mystores` is the TLS variant of `mystore`. With it, a config file with `driver: mystore` accepts `url: "mystores://…"` as well as `url: "mystore://…"`. Without it, a driver and a `url` with a different scheme are an error, because `driver` and `url` must agree. `Register` panics, and leaves the registry unchanged, if the `WithTLS` scheme is empty or the same as the scheme, or if the scheme is registered twice. A call with no option works as before. The root package holds no TLS pair of its own. (It still names `inmemory`, as the default when nothing else is set.)

Read the memory settings from the DSN with `cache.LimitsFromQuery(u.Query())`. Then run the backend through `cachetest.Run(t, newCache, advance)` in its tests. That is what keeps the backends interchangeable.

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
