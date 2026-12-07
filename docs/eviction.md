# Memory limits and eviction

Part of the [layer1-cache-connector README](../README.md), which draws each policy.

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

`fifo`, `lru`, `clock`, `sieve`, `lfu`, `lfu-aging`, `slru`, `2q`, `s3-fifo` and `arc` are exact algorithms that only `inmemory` runs. A server cannot apply them, so a layer 2 backend ([layer2-cache-connector](https://github.com/champ-isaac/layer2-cache-connector)) rejects them when it opens, and `cache.EvictionPolicy.Local()` tells you which names those are. They differ from the sampled `allkeys-*` policies in three ways.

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

`lfu-aging` is `lfu` with a decay. Every 16,384 writes it halves the count of every key, rounding down and never below 1, so a key that was hot long ago fades unless it keeps being used. A write is a new key or an overwrite, and one that is refused does not count. The interval is the constant `AgingInterval` in `inmemory/internal/evict/lfu`. It is the same for every cache and is not a setting. When two counts meet after a halving, the keys that had the higher count are treated as the newer, so among equals they are evicted last. The aging halves one count for each group of keys that share a count, so a pass costs as much as the number of distinct counts and not the number of keys. On a laptop one pass took 0.4 to 25 µs on caches of 100,000 to 1,000,000 keys with 7 to 1,000 distinct counts. Visiting every key took 1 to 100 ms on the same caches. A pass would approach the number of keys only if nearly every key had a different count. It still runs under the write lock, so it pauses reads and writes, but for microseconds.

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

The size counted for an entry is `len(key) + len(value) + 180` bytes, which is an estimate of what the cache holds and not the process's resident memory. The 180 is 128 bytes for the entry struct (`core.Entry` in `inmemory/internal/core`), about 44 for its slot in the key map and 8 for its pointer in the key list. It leaves out the pointer for a key's ttl, the rounding of the key and value strings, and the ghost keys of `arc`, `2q` and `s3-fifo`. A test fails if the entry struct grows past its 128 bytes, so the 180 cannot drift away from the code. The victim is chosen from a sample of up to 5 keys, as Redis does, so `lru`, `lfu` and `ttl` are approximate when more than 5 keys qualify. Recency in `allkeys-lru`, `volatile-lru` and the tie-break of `allkeys-lfu` and `volatile-lfu` is approximate in a second way: recency ties are broken per write interval. Recency is the number of writes that came before a key's last use. A read does not advance anything shared, so the keys used between the same two writes tie, and the sample may evict any of them first. A key used after a write is always more recent than a key last used before it. If you need the exact order of reads, use the `lru` policy, which pays for it with one short lock per read. An expired key in the sample is always evicted first. `lfu` counts accesses and does not age them. An entry larger than the whole limit is rejected without evicting anything. Expired keys that the background sweep has not removed yet do not block a write. When no key can be evicted (`noeviction`, or a `volatile-*` policy with no other key to choose), the cache removes every expired key first and rejects the write only if that frees nothing.

The local policies do not sample. See [Local policies](#local-policies).

A backend from layer 2 passes the limit and policy to its server, or refuses them when the server cannot take them. The README of [layer2-cache-connector](https://github.com/champ-isaac/layer2-cache-connector) says which.
