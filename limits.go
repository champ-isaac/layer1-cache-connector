package cache

import (
	"errors"
	"fmt"
	"math"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
)

const (
	QueryMaxMemory      = "max_memory"
	QueryEvictionPolicy = "eviction_policy"

	EnvMaxMemory      = "CACHE_MAX_MEMORY"
	EnvEvictionPolicy = "CACHE_EVICTION_POLICY"
)

var ErrOutOfMemory = errors.New("cache: out of memory")

const (
	BuiltinMaxMemory      int64          = 256 << 20
	BuiltinEvictionPolicy EvictionPolicy = AllKeysLRU
)

var defaultMaxMemory atomic.Int64

func init() { defaultMaxMemory.Store(BuiltinMaxMemory) }

// DefaultMaxMemory is the limit in bytes that a backend which enforces limits
// itself applies when max_memory is not set. It starts at BuiltinMaxMemory,
// 256 MB, counted as 256 * 1024 * 1024 bytes like the mb unit of ParseSize.
// Zero means unlimited. Redis, Valkey and Memcached own their memory and ignore it.
func DefaultMaxMemory() int64 { return defaultMaxMemory.Load() }

// SetDefaultMaxMemory changes DefaultMaxMemory for caches created after the
// call. Call it once at start-up, before opening a cache. It panics on a
// negative n, as Register does on a bad argument. Zero turns the default off.
func SetDefaultMaxMemory(n int64) {
	if n < 0 {
		panic("cache: SetDefaultMaxMemory needs zero or more bytes")
	}
	defaultMaxMemory.Store(n)
}

type EvictionPolicy string

const (
	NoEviction     EvictionPolicy = "noeviction"
	AllKeysLRU     EvictionPolicy = "allkeys-lru"
	AllKeysLFU     EvictionPolicy = "allkeys-lfu"
	AllKeysRandom  EvictionPolicy = "allkeys-random"
	VolatileLRU    EvictionPolicy = "volatile-lru"
	VolatileLFU    EvictionPolicy = "volatile-lfu"
	VolatileRandom EvictionPolicy = "volatile-random"
	VolatileTTL    EvictionPolicy = "volatile-ttl"
)

// The local policies are exact algorithms that only the inmemory backend runs.
// A server backend cannot apply them and must reject them (see Local). They
// evict any key, like the allkeys policies, and a write that does not fit
// evicts until it does.
const (
	FIFO  EvictionPolicy = "fifo"
	LRU   EvictionPolicy = "lru"
	Clock EvictionPolicy = "clock"
	Sieve EvictionPolicy = "sieve"

	LFU      EvictionPolicy = "lfu"
	LFUAging EvictionPolicy = "lfu-aging"
	SLRU     EvictionPolicy = "slru"
	TwoQ     EvictionPolicy = "2q"
	S3FIFO   EvictionPolicy = "s3-fifo"
	ARC      EvictionPolicy = "arc"
)

type Scope uint8

const (
	AllKeys Scope = iota
	VolatileKeys
)

type Rank uint8

const (
	RankNone Rank = iota
	RankLRU
	RankLFU
	RankRandom
	RankTTL
	RankLocal
)

type PolicySpec struct {
	Scope Scope
	Rank  Rank
}

var specs = map[EvictionPolicy]PolicySpec{
	NoEviction:     {AllKeys, RankNone},
	AllKeysLRU:     {AllKeys, RankLRU},
	AllKeysLFU:     {AllKeys, RankLFU},
	AllKeysRandom:  {AllKeys, RankRandom},
	VolatileLRU:    {VolatileKeys, RankLRU},
	VolatileLFU:    {VolatileKeys, RankLFU},
	VolatileRandom: {VolatileKeys, RankRandom},
	VolatileTTL:    {VolatileKeys, RankTTL},
	FIFO:           {AllKeys, RankLocal},
	LRU:            {AllKeys, RankLocal},
	Clock:          {AllKeys, RankLocal},
	Sieve:          {AllKeys, RankLocal},
	LFU:            {AllKeys, RankLocal},
	LFUAging:       {AllKeys, RankLocal},
	SLRU:           {AllKeys, RankLocal},
	TwoQ:           {AllKeys, RankLocal},
	S3FIFO:         {AllKeys, RankLocal},
	ARC:            {AllKeys, RankLocal},
}

// Evictable reports whether a key may be evicted under the policy. A volatile
// policy only ever evicts a key that has a TTL. It never falls back to the
// all-keys equivalent, because that would evict the keys the policy protects.
// When no key is evictable, the write that needed room is rejected.
func (s PolicySpec) Evictable(hasTTL bool) bool {
	return s.Rank != RankNone && (s.Scope == AllKeys || hasTTL)
}

func (p EvictionPolicy) Valid() bool {
	_, ok := specs[p]
	return ok
}

func (p EvictionPolicy) Spec() PolicySpec { return specs[p] }

// Local reports whether only the inmemory backend can run the policy. A
// backend whose server owns eviction must reject a local policy when it opens.
func (p EvictionPolicy) Local() bool { return specs[p].Rank == RankLocal }

func EvictionPolicies() []EvictionPolicy {
	names := make([]EvictionPolicy, 0, len(specs))
	for p := range specs {
		names = append(names, p)
	}
	sort.Slice(names, func(i, j int) bool { return names[i] < names[j] })
	return names
}

func ParseEvictionPolicy(s string) (EvictionPolicy, error) {
	p := EvictionPolicy(strings.ToLower(strings.TrimSpace(s)))
	if !p.Valid() {
		names := make([]string, 0, len(specs))
		for _, n := range EvictionPolicies() {
			names = append(names, string(n))
		}
		return "", fmt.Errorf("cache: unknown %s %s (one of: %s)", QueryEvictionPolicy, strconv.Quote(strings.TrimSpace(s)), strings.Join(names, ", "))
	}
	return p, nil
}

var sizeUnits = []struct {
	suffix string
	mult   int64
}{{"kb", 1 << 10}, {"mb", 1 << 20}, {"gb", 1 << 30}, {"b", 1}}

// ParseSize reads a byte count: a whole number of bytes, or a whole number
// with the unit b, kb, mb or gb (powers of 1024, as Redis reads them). Zero
// means no limit.
func ParseSize(s string) (int64, error) {
	raw := strings.ToLower(strings.TrimSpace(s))
	mult := int64(1)
	for _, u := range sizeUnits {
		if strings.HasSuffix(raw, u.suffix) {
			raw, mult = strings.TrimSpace(strings.TrimSuffix(raw, u.suffix)), u.mult
			break
		}
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n < 0 || n > math.MaxInt64/mult {
		return 0, fmt.Errorf("bad size %s (use whole bytes, or a whole number with b, kb, mb or gb)", strconv.Quote(strings.TrimSpace(s)))
	}
	return n * mult, nil
}

type Limits struct {
	MaxMemory int64
	Policy    EvictionPolicy
}

func (l Limits) Enabled() bool { return l.MaxMemory > 0 }

// LimitsFromQuery reads max_memory and eviction_policy. With no max_memory
// there is no limit and the policy has no effect. With a limit and no policy,
// the policy is noeviction, the default of Redis.
func LimitsFromQuery(q url.Values) (Limits, error) {
	l := Limits{Policy: NoEviction}
	if s := q.Get(QueryMaxMemory); s != "" {
		n, err := ParseSize(s)
		if err != nil {
			return Limits{}, fmt.Errorf("cache: %s: %w", QueryMaxMemory, err)
		}
		l.MaxMemory = n
	}
	if s := q.Get(QueryEvictionPolicy); s != "" {
		p, err := ParseEvictionPolicy(s)
		if err != nil {
			return Limits{}, err
		}
		l.Policy = p
	}
	return l, nil
}

// LimitsWithDefault is LimitsFromQuery for a backend that enforces limits
// itself. A max_memory that is absent or empty gets DefaultMaxMemory, and then
// an absent eviction_policy gets BuiltinEvictionPolicy, so that a full cache
// keeps accepting writes. A limit you set yourself keeps the noeviction
// default, and a policy you set is never replaced. An explicit max_memory of 0
// still means unlimited.
func LimitsWithDefault(q url.Values) (Limits, error) {
	l, err := LimitsFromQuery(q)
	if err != nil {
		return Limits{}, err
	}
	if q.Get(QueryMaxMemory) == "" {
		l.MaxMemory = DefaultMaxMemory()
		if l.Enabled() && q.Get(QueryEvictionPolicy) == "" {
			l.Policy = BuiltinEvictionPolicy
		}
	}
	return l, nil
}

func (c Config) Limits() (Limits, error) {
	q := url.Values{}
	if s := strings.TrimSpace(c.MaxMemory); s != "" {
		q.Set(QueryMaxMemory, s)
	}
	if s := strings.TrimSpace(c.EvictionPolicy); s != "" {
		q.Set(QueryEvictionPolicy, s)
	}
	return LimitsFromQuery(q)
}

func (c Config) withLimits(u *url.URL) (*url.URL, error) {
	set := map[string]string{
		QueryMaxMemory:      strings.TrimSpace(c.MaxMemory),
		QueryEvictionPolicy: strings.TrimSpace(c.EvictionPolicy),
	}
	q := u.Query()
	changed := false
	for _, key := range []string{QueryMaxMemory, QueryEvictionPolicy} {
		if set[key] == "" {
			continue
		}
		if q.Has(key) {
			return nil, fmt.Errorf("cache: %s is set in both the config and the url, set it in one place", key)
		}
		q.Set(key, set[key])
		changed = true
	}
	if !changed {
		return u, nil
	}
	merged := *u
	merged.RawQuery = q.Encode()
	return &merged, nil
}
