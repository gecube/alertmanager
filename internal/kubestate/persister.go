// Copyright The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package kubestate keeps Alertmanager's state (silences, notification log
// and firing alerts) in a Kubernetes Secret or ConfigMap instead of on a
// volume.
//
// All replicas of one Alertmanager share one object. Each replica owns its
// own keys in it and writes them with server-side apply under its own field
// manager, so replicas never overwrite each other and keys written by anyone
// else are left alone. On start a replica reads the object, merges the
// silences and the notification log of every replica (both are CRDTs: the
// newest entry per key wins) and restores the firing alerts of the freshest
// snapshot.
//
// Nothing in this package may keep Alertmanager from starting or from
// delivering notifications: every failure is logged, counted and skipped.
package kubestate

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"regexp"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Data keys. In the object they are prefixed with the replica:
// "<namespace>.<pod>.nflog".
const (
	KeyNflog    = "nflog"
	KeySilences = "silences"
	KeyAlerts   = "alerts"

	keyMeta       = "meta"
	formatVersion = 1

	// MaxPayloadBytes is what one replica may write. A Secret or ConfigMap
	// holds at most 1MiB in total, shared by all replicas and anything else
	// in it.
	MaxPayloadBytes = 400 << 10
)

// Config configures the persister.
type Config struct {
	// Resource, Namespace and Name locate the object that holds the state.
	Resource  Resource
	Namespace string
	Name      string
	// PodNamespace and Replica identify this replica (the pod). Together
	// they prefix its keys, so Alertmanagers from different namespaces
	// cannot collide even if they share an object.
	PodNamespace string
	Replica      string
	// Group is shared by all replicas of one Alertmanager (the StatefulSet
	// name). Snapshots of other groups in the same object are ignored.
	Group string

	// FlushDelay batches changes that arrive close together.
	FlushDelay time.Duration
	// CheckInterval is how often alerts, which have no change signal, are
	// compared with the last write.
	CheckInterval time.Duration
	// ResyncInterval rewrites the state even if it did not change, so that
	// an object deleted or emptied by someone else is repaired.
	ResyncInterval time.Duration
	// RestoreGrace is how long a restored firing alert waits for its sender
	// to refresh it before it counts as resolved.
	RestoreGrace time.Duration
	// MaxAge skips restoring alerts from a snapshot older than this. Zero
	// keeps all. Silences and the notification log expire by their own
	// timestamps and are always restored.
	MaxAge time.Duration
	// LoadTimeout bounds the read on start.
	LoadTimeout time.Duration

	// APIURL overrides in-cluster discovery and talks to this URL without
	// authentication. For tests only.
	APIURL string
}

var ordinalSuffix = regexp.MustCompile(`-[0-9]+$`)

// GroupFromPodName strips the StatefulSet ordinal: am-main-1 -> am-main.
func GroupFromPodName(pod string) string {
	return ordinalSuffix.ReplaceAllString(pod, "")
}

// DefaultName is the object name used when none is configured.
func DefaultName(group string) string {
	return group + "-state"
}

var keyName = regexp.MustCompile(`^[-._a-zA-Z0-9]+$`)

// Validate fills defaults for zero values and rejects what cannot work.
func (c *Config) Validate() error {
	if c.Namespace == "" {
		return errors.New("namespace is empty")
	}
	if c.Replica == "" {
		return errors.New("replica name is empty")
	}
	if c.Resource == "" {
		c.Resource = Secrets
	}
	if c.Resource != Secrets && c.Resource != ConfigMaps {
		return fmt.Errorf("unknown resource %q", c.Resource)
	}
	if c.PodNamespace == "" {
		c.PodNamespace = c.Namespace
	}
	if c.Group == "" {
		c.Group = GroupFromPodName(c.Replica)
	}
	if c.Name == "" {
		c.Name = DefaultName(c.Group)
	}
	for what, v := range map[string]string{"replica name": c.Replica, "pod namespace": c.PodNamespace} {
		if !keyName.MatchString(v) || len(v) > 120 {
			return fmt.Errorf("%s %q cannot prefix object keys", what, v)
		}
	}
	def := func(d *time.Duration, v time.Duration) {
		if *d <= 0 {
			*d = v
		}
	}
	def(&c.FlushDelay, time.Second)
	def(&c.CheckInterval, 5*time.Second)
	def(&c.ResyncInterval, 5*time.Minute)
	def(&c.RestoreGrace, 5*time.Minute)
	def(&c.LoadTimeout, 5*time.Second)
	if c.MaxAge < 0 {
		c.MaxAge = 0
	}
	return nil
}

func (c Config) ref() Ref { return Ref{Resource: c.Resource, Namespace: c.Namespace, Name: c.Name} }

func (c Config) prefix() string { return c.PodNamespace + "." + c.Replica }

// fieldManager is unique per replica and at most 128 characters long.
func (c Config) fieldManager() string {
	fm := "alertmanager-" + c.prefix()
	if len(fm) <= 128 {
		return fm
	}
	sum := sha256.Sum256([]byte(c.prefix()))
	return "alertmanager-" + hex.EncodeToString(sum[:16])
}

type meta struct {
	Version   int       `json:"version"`
	Namespace string    `json:"namespace"`
	Group     string    `json:"group"`
	Replica   string    `json:"replica"`
	SavedAt   time.Time `json:"savedAt"`
	Keys      []string  `json:"keys"`
}

// ReplicaState is one replica's snapshot.
type ReplicaState struct {
	Replica string
	SavedAt time.Time
	Data    map[string][]byte
}

type source struct {
	key string
	// priority decides what is dropped first when the snapshot does not
	// fit: the highest number goes first.
	priority int
	// polled sources have no change signal and are re-read on every check.
	polled bool
	fn     func() ([]byte, error)

	dirty atomic.Bool // set by MarkDirty, without taking the persister lock
	cache []byte
	valid bool
}

// Persister writes this replica's state.
type Persister struct {
	cfg    Config
	client *Client
	logger *slog.Logger

	// srcMtx guards the sources slice only. MarkDirty takes it for reading
	// and nothing else is held while it is: callers hold the nflog or
	// silence locks, which a flush also needs.
	srcMtx  sync.RWMutex
	sources []*source

	mtx        sync.Mutex // serialises flushes and guards the fields below
	lastDigest [sha256.Size]byte
	written    bool
	dropped    map[string]bool
	failing    bool
	lastErrLog time.Time

	wake chan struct{}

	writes       prometheus.Counter
	failures     prometheus.Counter
	lastWrite    prometheus.Gauge
	payloadBytes prometheus.Gauge
	droppedKeys  prometheus.Gauge
}

// New returns a Persister. The config must have passed Validate; the
// registerer may be nil.
func New(cfg Config, client *Client, logger *slog.Logger, reg prometheus.Registerer) *Persister {
	f := promauto.With(reg)
	return &Persister{
		cfg:     cfg,
		client:  client,
		logger:  logger,
		dropped: map[string]bool{},
		wake:    make(chan struct{}, 1),
		writes: f.NewCounter(prometheus.CounterOpts{
			Name: "alertmanager_kubestate_writes_total",
			Help: "State snapshots written to the Kubernetes API.",
		}),
		failures: f.NewCounter(prometheus.CounterOpts{
			Name: "alertmanager_kubestate_write_failures_total",
			Help: "State snapshots that could not be written to the Kubernetes API.",
		}),
		lastWrite: f.NewGauge(prometheus.GaugeOpts{
			Name: "alertmanager_kubestate_last_write_timestamp_seconds",
			Help: "Time of the last successful state write.",
		}),
		payloadBytes: f.NewGauge(prometheus.GaugeOpts{
			Name: "alertmanager_kubestate_payload_bytes",
			Help: "Compressed size of this replica's last written state.",
		}),
		droppedKeys: f.NewGauge(prometheus.GaugeOpts{
			Name: "alertmanager_kubestate_dropped_keys",
			Help: "State keys left out of the last write because the snapshot did not fit. Non-zero means degraded persistence.",
		}),
	}
}

// Config returns the validated configuration.
func (p *Persister) Config() Config { return p.cfg }

// AddSource registers a snapshot function. The function must return the same
// bytes for the same state, so that unchanged state is not rewritten. A
// source that is not polled is only read again after MarkDirty with its key
// (or on resync). When the snapshot does not fit, sources with the highest
// priority number are left out first.
func (p *Persister) AddSource(key string, priority int, polled bool, fn func() ([]byte, error)) {
	p.srcMtx.Lock()
	defer p.srcMtx.Unlock()
	sources := append(append([]*source(nil), p.sources...), &source{key: key, priority: priority, polled: polled, fn: fn})
	sort.SliceStable(sources, func(i, j int) bool { return sources[i].priority < sources[j].priority })
	p.sources = sources
}

func (p *Persister) sourceList() []*source {
	p.srcMtx.RLock()
	defer p.srcMtx.RUnlock()
	return p.sources
}

// MarkDirty records that the source with this key changed and schedules a
// write after FlushDelay. It never blocks and takes no lock, so it is safe
// to call from inside the nflog and silence locks.
func (p *Persister) MarkDirty(key string) {
	for _, s := range p.sourceList() {
		if s.key == key {
			s.dirty.Store(true)
		}
	}
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

// Load returns the usable snapshots of this group, freshest first. A missing
// object is not an error. Unreadable parts are logged and skipped.
func (p *Persister) Load(ctx context.Context) ([]ReplicaState, error) {
	data, err := p.client.Get(ctx, p.cfg.ref())
	if errors.Is(err, ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return parseStates(data, p.cfg, p.logger), nil
}

func parseStates(data map[string][]byte, cfg Config, logger *slog.Logger) []ReplicaState {
	var out []ReplicaState
	for k, v := range data {
		prefix, ok := strings.CutSuffix(k, "."+keyMeta)
		if !ok {
			continue
		}
		var m meta
		if err := json.Unmarshal(v, &m); err != nil {
			logger.Warn("skipping snapshot with unreadable metadata", "key", k, "err", err)
			continue
		}
		switch {
		case m.Version != formatVersion:
			logger.Warn("skipping snapshot with an unknown format version", "key", k, "version", m.Version)
			continue
		case m.Namespace+"."+m.Replica != prefix:
			logger.Warn("skipping snapshot whose metadata does not match its key", "key", k, "namespace", m.Namespace, "replica", m.Replica)
			continue
		case m.Namespace != cfg.PodNamespace || m.Group != cfg.Group:
			logger.Debug("ignoring snapshot of another Alertmanager", "key", k, "namespace", m.Namespace, "group", m.Group)
			continue
		}
		rs := ReplicaState{Replica: m.Replica, SavedAt: m.SavedAt, Data: map[string][]byte{}}
		for _, dk := range m.Keys {
			raw, ok := data[prefix+"."+dk]
			if !ok {
				logger.Warn("snapshot key listed in metadata is missing", "replica", m.Replica, "key", dk)
				continue
			}
			b, err := gunzip(raw)
			if err != nil {
				logger.Warn("skipping unreadable snapshot key", "replica", m.Replica, "key", dk, "err", err)
				continue
			}
			rs.Data[dk] = b
		}
		out = append(out, rs)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if !out[i].SavedAt.Equal(out[j].SavedAt) {
			return out[i].SavedAt.After(out[j].SavedAt)
		}
		return out[i].Replica < out[j].Replica
	})
	return out
}

// Run writes state until ctx is done. A panic inside is logged and the loop
// goes on: losing persistence must not take Alertmanager down.
func (p *Persister) Run(ctx context.Context) {
	check := time.NewTicker(p.cfg.CheckInterval)
	defer check.Stop()
	resync := time.NewTicker(p.cfg.ResyncInterval)
	defer resync.Stop()
	var delay <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-p.wake:
			if delay == nil {
				delay = time.After(p.cfg.FlushDelay)
			}
		case <-delay:
			delay = nil
			p.safeFlush(ctx, false)
		case <-check.C:
			p.safeFlush(ctx, false)
		case <-resync.C:
			p.safeFlush(ctx, true)
		}
	}
}

func (p *Persister) safeFlush(ctx context.Context, force bool) {
	defer func() {
		if r := recover(); r != nil {
			p.failures.Inc()
			p.logger.Error("panic while writing state", "panic", r, "stack", string(debug.Stack()))
		}
	}()
	p.reportResult(p.flush(ctx, force))
}

// reportResult logs the first failure, then at most once a minute, and the
// recovery, so that an API outage does not flood the log.
func (p *Persister) reportResult(err error) {
	p.mtx.Lock()
	defer p.mtx.Unlock()
	now := time.Now()
	if err == nil {
		if p.failing {
			p.logger.Info("writing state works again")
		}
		p.failing = false
		return
	}
	if !p.failing || now.Sub(p.lastErrLog) >= time.Minute {
		p.logger.Warn("writing state failed; notifications are not affected", "err", err, "hint", hint(err, p.cfg))
		p.lastErrLog = now
	}
	p.failing = true
}

func hint(err error, cfg Config) string {
	var ae *APIError
	if !errors.As(err, &ae) {
		return ""
	}
	switch ae.StatusCode {
	case 401:
		return "the service account token was rejected"
	case 403:
		return fmt.Sprintf("RBAC: the service account needs get and patch on %s/%s in namespace %s, and create if the %s is not created in advance",
			cfg.Resource, cfg.Name, cfg.Namespace, cfg.Resource.singular())
	case 404:
		return fmt.Sprintf("namespace %s does not exist", cfg.Namespace)
	}
	return ""
}

// Flush writes the current state if it differs from the last write.
func (p *Persister) Flush(ctx context.Context) error {
	err := p.flush(ctx, false)
	p.reportResult(err)
	return err
}

type part struct {
	key    string
	raw    []byte
	zipped []byte
}

// snapshot reads the sources that may have changed and returns the parts to
// write, most important first. A polled source that did not fit last time is
// only read again on resync, so a state that cannot be stored does not cost
// an encoding every few seconds.
func (p *Persister) snapshot(force bool) ([]part, error) {
	sources := p.sourceList()
	parts := make([]part, 0, len(sources))
	for _, s := range sources {
		if s.polled && p.dropped[s.key] && !force {
			continue
		}
		// Clear the flag before reading, so that a change made while
		// reading is picked up by the next flush.
		dirty := s.dirty.Swap(false)
		if s.polled || force || dirty || !s.valid {
			b, err := s.fn()
			if err != nil {
				s.valid = false
				return nil, fmt.Errorf("snapshot %s: %w", s.key, err)
			}
			s.cache, s.valid = b, true
		}
		parts = append(parts, part{key: s.key, raw: s.cache})
	}
	return parts, nil
}

func (p *Persister) flush(ctx context.Context, force bool) error {
	p.mtx.Lock()
	defer p.mtx.Unlock()

	parts, err := p.snapshot(force)
	if err != nil {
		p.failures.Inc()
		return err
	}
	h := sha256.New()
	for _, pt := range parts {
		fmt.Fprintf(h, "%s:%d:", pt.key, len(pt.raw))
		h.Write(pt.raw)
	}
	var digest [sha256.Size]byte
	copy(digest[:], h.Sum(nil))
	if !force && p.written && digest == p.lastDigest {
		return nil
	}
	for i := range parts {
		z, err := gzipBytes(parts[i].raw)
		if err != nil {
			p.failures.Inc()
			return err
		}
		parts[i].zipped = z
	}

	// Try everything, then drop the least important parts until the write
	// fits. Parts are sorted by priority, most important first.
	prefix := p.cfg.prefix()
	var lastErr error
	for n := len(parts); n >= 0; n-- {
		size := 0
		for _, pt := range parts[:n] {
			size += len(pt.zipped)
		}
		if size > MaxPayloadBytes && n > 0 {
			lastErr = fmt.Errorf("state is %d bytes compressed, over the %d byte limit", size, MaxPayloadBytes)
			continue
		}
		data := make(map[string][]byte, n+1)
		m := meta{
			Version: formatVersion, Namespace: p.cfg.PodNamespace, Group: p.cfg.Group, Replica: p.cfg.Replica,
			SavedAt: time.Now().UTC(), Keys: []string{},
		}
		for _, pt := range parts[:n] {
			data[prefix+"."+pt.key] = pt.zipped
			m.Keys = append(m.Keys, pt.key)
		}
		mb, err := json.Marshal(m)
		if err != nil {
			p.failures.Inc()
			return err
		}
		data[prefix+"."+keyMeta] = mb

		err = p.client.Apply(ctx, p.cfg.ref(), data, p.cfg.fieldManager())
		if err == nil {
			p.recordWrite(digest, parts, n, size+len(mb), lastErr)
			return nil
		}
		if !IsTooLarge(err) {
			p.failures.Inc()
			return err
		}
		lastErr = err
	}
	p.failures.Inc()
	return lastErr
}

func (p *Persister) recordWrite(digest [sha256.Size]byte, parts []part, written, size int, reason error) {
	p.lastDigest, p.written = digest, true
	p.writes.Inc()
	p.lastWrite.SetToCurrentTime()
	p.payloadBytes.Set(float64(size))
	// A polled source that snapshot skipped keeps its dropped mark.
	for _, pt := range parts[:written] {
		p.dropped[pt.key] = false
	}
	var dropped []string
	for _, pt := range parts[written:] {
		p.dropped[pt.key] = true
		dropped = append(dropped, pt.key)
	}
	n := 0
	for _, d := range p.dropped {
		if d {
			n++
		}
	}
	p.droppedKeys.Set(float64(n))
	if len(dropped) > 0 {
		p.logger.Warn("state did not fit, wrote it without some keys", "dropped", dropped, "reason", reason)
	}
}

func gzipBytes(b []byte) ([]byte, error) {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(b); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// gunzip refuses to inflate more than 64MiB, so a hostile object cannot
// exhaust memory.
func gunzip(b []byte) ([]byte, error) {
	zr, err := gzip.NewReader(bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	defer zr.Close()
	const limit = 64 << 20
	out, err := io.ReadAll(io.LimitReader(zr, limit+1))
	if err != nil {
		return nil, err
	}
	if len(out) > limit {
		return nil, errors.New("decompressed snapshot is larger than 64MiB")
	}
	return out, nil
}
