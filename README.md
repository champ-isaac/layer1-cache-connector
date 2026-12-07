# layer1-cache-connector

One small Go interface, `cache.Cache` (`Get`, `Set`, `Delete`, `Ping`, `Close`), in front of a cache, and a bounded in-memory backend. A YAML file, a DSN or an environment variable picks the backend at start-up. Redis, Valkey and Memcached live in [layer2-cache-connector](https://github.com/champ-isaac/layer2-cache-connector) and register into the same registry. The in-memory backend lives inside one process, so use it for tests and single-instance setups, not for sharing between replicas.

## Install

`go get github.com/champ-isaac/layer1-cache-connector` (Go 1.26.0 or newer)

## Quick start

```yaml
# cache.yaml
driver: inmemory
max_memory: 64mb              # unset: 256mb. 0: no limit
eviction_policy: allkeys-lru  # see Eviction
```

```go
import (
    "github.com/champ-isaac/layer1-cache-connector"
    _ "github.com/champ-isaac/layer1-cache-connector/inmemory" // registers the backend
)

c, err := cache.FromFile(ctx, "cache.yaml")
if err != nil { return err }
defer c.Close()
err = c.Set(ctx, "user:42", []byte("ada"), time.Hour) // ttl 0 or less: no expiry
v, err := c.Get(ctx, "user:42")                       // cache.ErrNotFound on a miss
```

## Configuration

`cache.Open(ctx, "inmemory:?max_memory=64mb")` and `cache.FromEnv(ctx)` (`CACHE_URL`, `CACHE_BACKEND`, `CACHE_MAX_MEMORY`, `CACHE_EVICTION_POLICY`) work too. A typo in the file fails at start-up, and errors never contain the DSN. More: [configuration](docs/configuration.md), [architecture](docs/architecture.md).

## Eviction

The default is 256 MB with `allkeys-lru`. An entry counts `len(key)+len(value)+180` bytes. A write that does not fit returns `cache.ErrOutOfMemory` and keeps the old value. The sequence is for a local policy. More: [eviction](docs/eviction.md).

```mermaid
sequenceDiagram
    App->>Client: Set(key, value, ttl)
    Client->>Client: write lock
    loop while the entry does not fit
        Client->>Evictor: Victim(keep), expired keys first
        alt no victim
            Client-->>App: ErrOutOfMemory, old value kept
        else a key
            Client->>Evictor: Remove(key)
        end
    end
    Client->>Evictor: Add (new key) or Hit (overwrite)
    App->>Client: Get(key)
    Client->>Evictor: Hit(key) under the read lock, if a limit is set
```

`inmemory` runs the eight policies that Redis names (`noeviction`, `allkeys-` and `volatile-` with `lru`, `lfu`, `random`, and `volatile-ttl`) by sampling. How the Redis, Valkey and Memcached backends treat these settings is documented in [layer2-cache-connector](https://github.com/champ-isaac/layer2-cache-connector). The sampling:

```mermaid
flowchart LR
S[no room] --> P{policy}
P -- noeviction --> O[ErrOutOfMemory]
P -- allkeys --> K[sample up to 5 keys]
P -- volatile --> T[sample up to 5 keys with a ttl]
T -- none --> O
K & T --> X{expired in sample?}
X -- yes --> E[evict it]
X -- no --> R[evict best by rank]
```

Ten more policies are exact and run only in `inmemory`. Each is one package under `inmemory/internal/evict/<policy>` behind this seam (`fifo.Ev`, `lru.Ev`, and so on):

```mermaid
classDiagram
class evictor{<<interface>> Add Hit Remove Victim}
class fifoEv["fifo.Ev"]
class lruEv["lru.Ev"]
class clockEv["clock.Ev"]
class sieveEv["sieve.Ev"]
class lfuEv["lfu.Ev"]
class lfuAgingEv["lfu.AgingEv"]
class slruEv["slru.Ev"]
class twoQEv["twoQ.Ev"]
class s3Ev["s3fifo.Ev"]
class arcEv["arc.Ev"]
evictor <|.. fifoEv
evictor <|.. lruEv
evictor <|.. clockEv
evictor <|.. sieveEv
evictor <|.. lfuEv
lfuEv <|-- lfuAgingEv
evictor <|.. slruEv
evictor <|.. twoQEv
evictor <|.. s3Ev
evictor <|.. arcEv
```

`fifo`, a read changes nothing:

```mermaid
flowchart LR
A[add] --> Q[front] --> V[victim: back]
```

`lru`, a read moves the key to the front:

```mermaid
flowchart LR
A[add, hit] --> F[front] --> V[victim: back]
```

`clock`:

```mermaid
flowchart LR
A[add: behind hand] --> K[hand key]
H[hit: mark] -.-> M
K --> M{marked?}
M -- yes --> C[clear, hand moves on] --> K
M -- no --> E[evict]
```

`sieve`:

```mermaid
flowchart LR
A[add: front] --> K[hand, from back]
H[hit: mark] -.-> M
K --> M{marked?}
M -- yes --> C[clear, key stays, hand moves up] --> K
M -- no --> E[evict, hand rests on next]
```

`lfu`, count never ages:

```mermaid
flowchart LR
A[add: count 1] --> B1[count 1] --> B2[count 2] --> B3[count n]
H[hit: key moves up one count] -.-> B2
V[victim: oldest of lowest count] -.-> B1
```

`lfu-aging`:

```mermaid
flowchart LR
W[write] --> N{16,384th?}
N -- no --> L[as lfu]
N -- yes --> H[halve each count, min 1] --> J[join equal counts, higher old count in front]
```

`slru`:

```mermaid
flowchart LR
A[add] --> P[probation] -- hit --> T[protected, 80%]
T -- over 80% --> P
P -- oldest --> E[evict]
T -. probation empty .-> E
```

`2q`:

```mermaid
flowchart LR
A[add] --> I[A1in FIFO, 25%] -- evicted --> G[ghost]
A -- is a ghost --> M[Am LRU]
G -- written again --> M
I -- over 25% --> E[evict oldest]
M -- else --> E
```

`s3-fifo`, small is evicted while over 10%, else main:

```mermaid
flowchart LR
A[add] --> S[small, 10%] -- count over 1 --> M[main]
A -- is a ghost --> M
S -- else --> G[evict, ghost]
M -- count over 0: front, count-1 --> M
M -- else --> E[evict]
```

`arc`:

```mermaid
flowchart LR
A[add] --> T1[T1 once] -- hit --> T2[T2 twice]
T1 -- evicted --> B1[B1 ghost] -- written again, p up --> T2
T2 -- evicted --> B2[B2 ghost] -- written again, p down --> T2
```

Ghosts hold names, not values.
