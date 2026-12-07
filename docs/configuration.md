# Configuration and use

Part of the [layer1-cache-connector README](../README.md).

## What it does for your project

- **One interface for tests and production.** Use the in-memory backend in tests and local development. A backend from layer 2 ([layer2-cache-connector](https://github.com/champ-isaac/layer2-cache-connector): Redis, Valkey and Memcached) can take its place in production without a code change.
- **A cache that cannot grow without a bound.** The in-memory backend has a default limit of 256 MB with the `allkeys-lru` policy. Eighteen eviction policies are available through two settings, `max_memory` and `eviction_policy`. Eight are the Redis policies. Ten are exact algorithms that only this module runs (see [Local policies](eviction.md#local-policies)). A write that does not fit returns `cache.ErrOutOfMemory`.
- **One place for connection settings.** Other programs load them through this module and do not define their own.
- **Mistakes show up at start-up.** The config file is strict, so a typo or a bad value fails before the first request. Errors never contain the DSN, so a password does not reach your logs.
- **One TTL rule.** A positive ttl expires the value and a ttl of zero or less never does.
- **A contract suite for new backends.** `cachetest` runs the same behaviour tests against any `cache.Cache`, so a backend written elsewhere can prove it behaves like this one.

Two things to know first. The in-memory backend is per process, so it is not for sharing between replicas. And switching drivers in a running system is a data migration, not a toggle (see [Before you switch drivers](#before-you-switch-drivers)).

## Packages

| Package | What it does |
|---|---|
| `cache` (root) | The `Cache` interface (`Get`, `Set`, `Delete`, `Ping`, `Close`), `ErrNotFound`, and the registry: `FromFile(ctx, path)`, `ReadConfig(path)`, `FromConfig(ctx, Config)`, `Config.DriverName()`, `Open(ctx, dsn)`, `FromEnv(ctx)`, `Register`, `Backends`, and the memory limit types `Limits`, `EvictionPolicy`, `ErrOutOfMemory`. Also `SetJSON` and `GetJSON` |
| `inmemory` | Process-local map with TTL, swept in the background, with an optional memory limit and eighteen eviction policies. Scheme `inmemory` |
| `inmemory/internal/core`, `inmemory/internal/evict/<policy>` | The entry types and one package for each local eviction policy. They are `internal`, so no code outside `inmemory` can import them. You choose a policy with `eviction_policy`, not by import |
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

An error from `Open` never contains the DSN, because it can hold a password. The Redis, Valkey and Memcached DSNs are defined and documented in [layer2-cache-connector](https://github.com/champ-isaac/layer2-cache-connector), not here. The registry passes `max_memory` and `eviction_policy` to it as query parameters.

### Environment

`cache.FromEnv` is the same lookup with the values taken from the environment instead of a file. It opens `CACHE_URL` if it is set. Otherwise it opens the backend named by `CACHE_BACKEND` (default `inmemory`). Unset or empty keeps the default.

| Variable | Meaning | Default |
|---|---|---|
| `CACHE_URL` | a DSN; wins over `CACHE_BACKEND` | none |
| `CACHE_BACKEND` | the name of a registered backend, `inmemory` here | `inmemory` |
| `CACHE_MAX_MEMORY` | memory limit, for example `64mb`; same meaning as `max_memory` in the config file | `256mb` on `inmemory` |
| `CACHE_EVICTION_POLICY` | one of the eighteen policies; same meaning as `eviction_policy` | `allkeys-lru` with the default limit, `noeviction` with a `max_memory` you set |

Values are trimmed. A backend from layer 2 reads further variables of its own, such as the server address. See [layer2-cache-connector](https://github.com/champ-isaac/layer2-cache-connector).

### Backend differences

- **In-memory** is per process. It is for tests, local development and single-instance use, not for sharing between replicas. It enforces the memory limit and the eviction policy itself.
- Backends from layer 2 differ in details such as key rules and TTL rounding. The README of [layer2-cache-connector](https://github.com/champ-isaac/layer2-cache-connector) lists them.
- Anything beyond the five methods is on the backend's own client type.

## Choosing the driver from a config file

The usual way to use the module. Import the backends you want, name the driver in a YAML file, and read it at start-up:

```yaml
# cache.yaml
driver: inmemory                       # a registered backend; inmemory is the one in this module
url: "inmemory:?cleanup_interval=30s"  # optional DSN. Its scheme must agree with driver
max_memory: 256mb                      # optional memory limit. 0 means no limit. Unset: 256mb on inmemory
eviction_policy: allkeys-lru           # optional. Unset: allkeys-lru with the default limit, noeviction with a max_memory you set. See [Memory limits and eviction](eviction.md)
```

Set `driver`, `url`, or both. A file that sets neither is an error. `max_memory` and `eviction_policy` are optional and are explained in [Memory limits and eviction](eviction.md).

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

## Extending

### Adding a backend

Write a type that implements `cache.Cache` and register a factory in `init`. This is how [layer2-cache-connector](https://github.com/champ-isaac/layer2-cache-connector) adds Redis, Valkey and Memcached:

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
