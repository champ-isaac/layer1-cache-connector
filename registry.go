package cache

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	"gopkg.in/yaml.v3"
)

const (
	EnvBackend = "CACHE_BACKEND"

	EnvURL = "CACHE_URL"

	defaultBackend = "inmemory"
)

// Factory opens a Cache from a DSN whose scheme is the name the backend
// registered under. The DSN carries max_memory and eviction_policy as query
// parameters when the config sets them.
type Factory func(ctx context.Context, u *url.URL) (Cache, error)

// backend is what Register stores: the factory and, when the backend has one,
// the scheme of its TLS variant ("" when it has none).
type backend struct {
	factory Factory
	tls     string
}

var (
	registryMu sync.RWMutex
	registry   = map[string]backend{}
)

type Option func(*registration)

type registration struct {
	tlsScheme string
	hasTLS    bool
}

// WithTLS declares scheme as the TLS variant of the backend being registered,
// such as rediss for redis. A config may then pair driver: redis with a url of
// either scheme.
func WithTLS(scheme string) Option {
	return func(r *registration) { r.tlsScheme, r.hasTLS = strings.ToLower(scheme), true }
}

// Register makes a backend available to Open and the config loaders under
// scheme, which is case-insensitive. Call it from the backend package's init.
// It panics on an empty scheme, a nil factory, a scheme registered before, or a
// WithTLS scheme that is empty or the same as scheme.
func Register(scheme string, f Factory, opts ...Option) {
	scheme = strings.ToLower(scheme)
	if scheme == "" || f == nil {
		panic("cache: Register needs a scheme and a factory")
	}
	var r registration
	for _, o := range opts {
		o(&r)
	}
	if r.hasTLS && (r.tlsScheme == "" || r.tlsScheme == scheme) {
		panic("cache: WithTLS needs a scheme different from " + scheme)
	}
	registryMu.Lock()
	defer registryMu.Unlock()
	if _, dup := registry[scheme]; dup {
		panic("cache: Register called twice for scheme " + scheme)
	}
	registry[scheme] = backend{factory: f, tls: r.tlsScheme}
}

// Backends returns the registered scheme names in sorted order.
func Backends() []string {
	registryMu.RLock()
	defer registryMu.RUnlock()
	names := make([]string, 0, len(registry))
	for name := range registry {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// Open opens the backend named by the scheme of dsn. An error never contains the
// DSN, because it can hold a password.
func Open(ctx context.Context, dsn string) (Cache, error) {
	u, err := url.Parse(dsn)
	if err != nil {
		return nil, fmt.Errorf("cache: invalid DSN: %w", redactURLError(err))
	}
	return openURL(ctx, u)
}

// Config picks a backend. Set Driver, URL or both. With both, the URL scheme
// must be the driver or its TLS variant. With neither, FromConfig opens
// inmemory. The yaml tags are the keys of the config file that FromFile reads.
type Config struct {
	Driver         string `yaml:"driver"`
	URL            string `yaml:"url"`
	MaxMemory      string `yaml:"max_memory"`
	EvictionPolicy string `yaml:"eviction_policy"`
}

// DriverName is the name of the backend that FromConfig opens for c, or "" when
// c holds no usable name. It never returns text from a DSN that is not a plain
// scheme, so it is safe to log.
func (c Config) DriverName() string {
	name := c.driver()
	if dsn := strings.TrimSpace(c.URL); dsn != "" {
		u, err := url.Parse(dsn)
		if err != nil || u.Opaque != "" {
			return ""
		}
		name = strings.ToLower(u.Scheme)
	} else if name == "" {
		name = defaultBackend
	}
	if !plainName(name) {
		return ""
	}
	return name
}

// driver is the Driver field, trimmed and lower-cased. It is empty when unset.
func (c Config) driver() string { return strings.ToLower(strings.TrimSpace(c.Driver)) }

// FromConfig opens the backend that c names, with its memory limits. When Driver
// and URL are both set and the URL scheme is neither the driver nor its TLS
// variant, it fails before any backend runs.
func FromConfig(ctx context.Context, c Config) (Cache, error) {
	if dsn, name := strings.TrimSpace(c.URL), c.driver(); dsn != "" && name != "" {
		if u, err := url.Parse(dsn); err == nil {
			registryMu.RLock()
			tlsScheme := registry[name].tls
			registryMu.RUnlock()
			// tlsScheme is "" for a driver with no TLS variant, which must not
			// accept a url with an empty scheme.
			if scheme := strings.ToLower(u.Scheme); scheme != name && (tlsScheme == "" || scheme != tlsScheme) {
				return nil, fmt.Errorf("cache: driver %s does not match the url scheme %s", safeName(name), safeScheme(u))
			}
		}
	}
	return openConfig(ctx, c)
}

func openConfig(ctx context.Context, c Config) (Cache, error) {
	if _, err := c.Limits(); err != nil {
		return nil, err
	}
	if dsn := strings.TrimSpace(c.URL); dsn != "" {
		u, err := url.Parse(dsn)
		if err != nil {
			return nil, fmt.Errorf("cache: invalid DSN: %w", redactURLError(err))
		}
		if u, err = c.withLimits(u); err != nil {
			return nil, err
		}
		return openURL(ctx, u)
	}
	name := c.driver()
	if name == "" {
		name = defaultBackend
	}
	u, err := c.withLimits(&url.URL{Scheme: name})
	if err != nil {
		return nil, err
	}
	return openURL(ctx, u)
}

// FromFile reads the config file at path and opens the backend it names.
func FromFile(ctx context.Context, path string) (Cache, error) {
	c, err := ReadConfig(path)
	if err != nil {
		return nil, err
	}
	return FromConfig(ctx, c)
}

// ReadConfig parses and checks the config file at path without opening a
// backend. The file holds one YAML mapping with only the known keys, and sets
// driver, url or both. An error names the file and never repeats its text.
func ReadConfig(path string) (Config, error) {
	b, err := os.ReadFile(filepath.Clean(path)) // #nosec G304 -- trusted config path
	if err != nil {
		return Config{}, fmt.Errorf("cache: read config: %w", err)
	}
	var c Config
	dec := yaml.NewDecoder(bytes.NewReader(b))
	dec.KnownFields(true)
	for i := countLeadingEmptyDocs(b); i > 0; i-- {
		var skip yaml.Node
		_ = dec.Decode(&skip)
	}
	switch err := dec.Decode(&c); {
	case errors.Is(err, io.EOF):
	case err != nil:
		return Config{}, yamlError(path, err)
	default:
		for {
			var extra yaml.Node
			err := dec.Decode(&extra)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return Config{}, yamlError(path, err)
			}
			if !emptyDocument(&extra) {
				return Config{}, fmt.Errorf("cache: config %s has more than one YAML document", path)
			}
		}
	}
	if strings.TrimSpace(c.Driver) == "" && strings.TrimSpace(c.URL) == "" {
		return Config{}, fmt.Errorf("cache: config %s sets neither driver nor url", path)
	}
	if _, err := c.Limits(); err != nil {
		return Config{}, fmt.Errorf("cache: config %s: %w", path, err)
	}
	return c, nil
}

// FromEnv opens the backend that the environment names: CACHE_URL when set,
// otherwise CACHE_BACKEND, otherwise inmemory. Unlike FromConfig it lets
// CACHE_URL win over CACHE_BACKEND instead of requiring them to agree.
func FromEnv(ctx context.Context) (Cache, error) {
	return openConfig(ctx, Config{
		Driver:         os.Getenv(EnvBackend),
		URL:            os.Getenv(EnvURL),
		MaxMemory:      os.Getenv(EnvMaxMemory),
		EvictionPolicy: os.Getenv(EnvEvictionPolicy),
	})
}

func openURL(ctx context.Context, u *url.URL) (Cache, error) {
	scheme := strings.ToLower(u.Scheme)
	registryMu.RLock()
	b, ok := registry[scheme]
	registryMu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("cache: unknown backend %s (registered: %s); did you import its package?",
			safeScheme(u), strings.Join(Backends(), ", "))
	}
	return b.factory(ctx, u)
}

func countLeadingEmptyDocs(b []byte) int {
	dec := yaml.NewDecoder(bytes.NewReader(b))
	n := 0
	for {
		var d yaml.Node
		if dec.Decode(&d) != nil || !emptyDocument(&d) {
			return n
		}
		n++
	}
}

func yamlError(path string, err error) error {
	var te *yaml.TypeError
	if errors.As(err, &te) {
		return fmt.Errorf("cache: parse config %s: invalid YAML content (expected one mapping with only the keys \"driver\", \"url\", \"max_memory\" and \"eviction_policy\", each set once, and text values)", path)
	}
	return fmt.Errorf("cache: parse config %s: YAML syntax error", path)
}

func emptyDocument(n *yaml.Node) bool {
	if n.Kind != yaml.DocumentNode || len(n.Content) != 1 {
		return false
	}
	v := n.Content[0]
	return v.Kind == yaml.ScalarNode && v.Tag == "!!null" && v.Value == ""
}

func safeName(name string) string {
	if !plainName(name) {
		return notAName
	}
	return strconv.Quote(name)
}

const notAName = "(not a valid name)"

func safeScheme(u *url.URL) string {
	if u.Opaque != "" {
		return notAName
	}
	return safeName(strings.ToLower(u.Scheme))
}

func plainName(name string) bool {
	for _, r := range name {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9', r == '+', r == '-', r == '.', r == '_':
		default:
			return false
		}
	}
	return true
}

func redactURLError(err error) error {
	if ue, ok := err.(*url.Error); ok {
		return ue.Err
	}
	return err
}
