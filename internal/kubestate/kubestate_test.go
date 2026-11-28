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

package kubestate_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/model"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/prometheus/alertmanager/alert"
	"github.com/prometheus/alertmanager/internal/kubestate"
	"github.com/prometheus/alertmanager/internal/kubestate/kubestatetest"
	"github.com/prometheus/alertmanager/nflog"
	"github.com/prometheus/alertmanager/nflog/nflogpb"
	"github.com/prometheus/alertmanager/silence"
	pbsilence "github.com/prometheus/alertmanager/silence/silencepb"
)

const ns = "monitoring"

var discard = slog.New(slog.DiscardHandler)

func newFakeAPI(t *testing.T) (*kubestatetest.API, *kubestate.Client) {
	t.Helper()
	api, srv := kubestatetest.NewServer()
	t.Cleanup(srv.Close)
	return api, &kubestate.Client{BaseURL: srv.URL, HTTP: srv.Client()}
}

func testConfig(t *testing.T, replica string) kubestate.Config {
	t.Helper()
	cfg := kubestate.Config{
		Namespace:      ns,
		Replica:        replica,
		FlushDelay:     10 * time.Millisecond,
		CheckInterval:  time.Hour,
		ResyncInterval: time.Hour,
		RestoreGrace:   2 * time.Minute,
		LoadTimeout:    time.Second,
	}
	require.NoError(t, cfg.Validate())
	return cfg
}

func newPersister(t *testing.T, client *kubestate.Client, replica string) (*kubestate.Persister, *prometheus.Registry) {
	t.Helper()
	reg := prometheus.NewRegistry()
	return kubestate.New(testConfig(t, replica), client, discard, reg), reg
}

func newLog(t *testing.T) *nflog.Log {
	t.Helper()
	l, err := nflog.New(nflog.Options{Retention: time.Hour, Logger: discard, Metrics: prometheus.NewRegistry()})
	require.NoError(t, err)
	return l
}

func newSilences(t *testing.T) *silence.Silences {
	t.Helper()
	s, err := silence.New(silence.Options{Retention: time.Hour, Logger: discard, Metrics: prometheus.NewRegistry()})
	require.NoError(t, err)
	return s
}

func addSilence(t *testing.T, s *silence.Silences, alertname, comment string) {
	t.Helper()
	now := time.Now()
	require.NoError(t, s.Set(context.Background(), &pbsilence.Silence{
		Matchers:  []*pbsilence.Matcher{{Name: "alertname", Pattern: alertname, Type: pbsilence.Matcher_EQUAL}},
		StartsAt:  timestamppb.New(now),
		EndsAt:    timestamppb.New(now.Add(time.Hour)),
		CreatedBy: "test",
		Comment:   comment,
	}))
}

func nflogSource(l *nflog.Log) func() ([]byte, error) {
	return func() ([]byte, error) {
		b, err := l.MarshalBinary()
		if err != nil {
			return nil, err
		}
		return kubestate.CanonicalNflog(b)
	}
}

func silenceSource(s *silence.Silences) func() ([]byte, error) {
	return func() ([]byte, error) {
		b, err := s.MarshalBinary()
		if err != nil {
			return nil, err
		}
		return kubestate.CanonicalSilences(b)
	}
}

func static(b []byte) func() ([]byte, error) { return func() ([]byte, error) { return b, nil } }

func randomBytes(n int) []byte {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return b
}

func gz(t *testing.T, b []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	_, err := zw.Write(b)
	require.NoError(t, err)
	require.NoError(t, zw.Close())
	return buf.Bytes()
}

func metaJSON(t *testing.T, version int, namespace, group, replica string, savedAt time.Time, keys ...string) []byte {
	t.Helper()
	if keys == nil {
		keys = []string{}
	}
	b, err := json.Marshal(map[string]any{"version": version, "namespace": namespace, "group": group, "replica": replica, "savedAt": savedAt, "keys": keys})
	require.NoError(t, err)
	return b
}

func TestGroupFromPodName(t *testing.T) {
	t.Parallel()
	require.Equal(t, "vmalertmanager-team-a", kubestate.GroupFromPodName("vmalertmanager-team-a-1"))
	require.Equal(t, "am", kubestate.GroupFromPodName("am-12"))
	require.Equal(t, "am", kubestate.GroupFromPodName("am"))
	require.Equal(t, "am-x", kubestate.GroupFromPodName("am-x"))
}

func TestConfigValidateDefaults(t *testing.T) {
	t.Parallel()
	c := kubestate.Config{Namespace: ns, Replica: "am-main-1", MaxAge: -time.Hour}
	require.NoError(t, c.Validate())
	require.Equal(t, kubestate.Secrets, c.Resource)
	require.Equal(t, ns, c.PodNamespace)
	require.Equal(t, "am-main", c.Group)
	require.Equal(t, "am-main-state", c.Name)
	require.Equal(t, time.Second, c.FlushDelay)
	require.Equal(t, 5*time.Second, c.CheckInterval)
	require.Equal(t, 5*time.Minute, c.ResyncInterval)
	require.Equal(t, 5*time.Minute, c.RestoreGrace)
	require.Equal(t, 5*time.Second, c.LoadTimeout)
	require.Zero(t, c.MaxAge)

	c = kubestate.Config{Namespace: ns, Replica: "r", Group: "g", Name: "cm", Resource: kubestate.ConfigMaps, PodNamespace: "apps", FlushDelay: -1}
	require.NoError(t, c.Validate())
	require.Equal(t, "g", c.Group)
	require.Equal(t, "cm", c.Name)
	require.Equal(t, kubestate.ConfigMaps, c.Resource)
	require.Equal(t, "apps", c.PodNamespace)
	require.Equal(t, time.Second, c.FlushDelay)
}

func TestConfigValidateRejects(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]kubestate.Config{
		"no namespace":       {Replica: "am-0"},
		"no replica":         {Namespace: ns},
		"slash in replica":   {Namespace: ns, Replica: "am/0"},
		"space in replica":   {Namespace: ns, Replica: "am 0"},
		"replica too long":   {Namespace: ns, Replica: strings.Repeat("a", 121)},
		"bad pod namespace":  {Namespace: ns, Replica: "am-0", PodNamespace: "a/b"},
		"unknown resource":   {Namespace: ns, Replica: "am-0", Resource: "pods"},
		"unicode in replica": {Namespace: ns, Replica: "ам-0"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.Error(t, c.Validate())
		})
	}
}

func TestCanonicalNflogIsStable(t *testing.T) {
	t.Parallel()
	l := newLog(t)
	recv := &nflogpb.Receiver{GroupName: "g", Integration: "slack"}
	for i := range 20 {
		st := nflog.NewStore(nil)
		st.SetStr("x", "1")
		st.SetStr("y", "2")
		st.SetInt("z", int64(i))
		require.NoError(t, l.Log(recv, string(rune('a'+i)), []uint64{uint64(i)}, nil, nil, st, time.Hour))
	}
	want, err := nflogSource(l)()
	require.NoError(t, err)
	for range 20 {
		got, err := nflogSource(l)()
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	n, err := kubestate.MergeAll([]kubestate.ReplicaState{{Data: map[string][]byte{kubestate.KeyNflog: want}}}, kubestate.KeyNflog, newLog(t))
	require.NoError(t, err)
	require.Equal(t, 20, n, "the canonical form is still a valid snapshot")
}

func TestCanonicalSilencesIsStable(t *testing.T) {
	t.Parallel()
	s := newSilences(t)
	for i := range 20 {
		addSilence(t, s, string(rune('A'+i)), "c")
	}
	want, err := silenceSource(s)()
	require.NoError(t, err)
	for range 20 {
		got, err := silenceSource(s)()
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	empty, err := kubestate.CanonicalSilences(nil)
	require.NoError(t, err)
	require.Empty(t, empty)
	_, err = kubestate.CanonicalSilences([]byte{0x05, 0xff})
	require.Error(t, err)
}

func TestRoundTripAcrossReplicas(t *testing.T) {
	t.Parallel()
	_, client := newFakeAPI(t)
	ctx := context.Background()
	recv := &nflogpb.Receiver{GroupName: "g", Integration: "slack"}

	l0, s0 := newLog(t), newSilences(t)
	require.NoError(t, l0.Log(recv, "gk-0", []uint64{1}, nil, nil, nil, time.Hour))
	addSilence(t, s0, "A", "from am-0")
	p0, _ := newPersister(t, client, "am-0")
	p0.AddSource(kubestate.KeySilences, 0, false, silenceSource(s0))
	p0.AddSource(kubestate.KeyNflog, 1, false, nflogSource(l0))
	require.NoError(t, p0.Flush(ctx))

	l1, s1 := newLog(t), newSilences(t)
	require.NoError(t, l1.Log(recv, "gk-1", []uint64{2}, nil, nil, nil, time.Hour))
	addSilence(t, s1, "B", "from am-1")
	p1, _ := newPersister(t, client, "am-1")
	p1.AddSource(kubestate.KeySilences, 0, false, silenceSource(s1))
	p1.AddSource(kubestate.KeyNflog, 1, false, nflogSource(l1))
	require.NoError(t, p1.Flush(ctx))

	// A third replica restores the union.
	p2, _ := newPersister(t, client, "am-2")
	states, err := p2.Load(ctx)
	require.NoError(t, err)
	require.Len(t, states, 2)
	l2, s2 := newLog(t), newSilences(t)
	_, err = kubestate.MergeAll(states, kubestate.KeyNflog, l2)
	require.NoError(t, err)
	_, err = kubestate.MergeAll(states, kubestate.KeySilences, s2)
	require.NoError(t, err)

	for _, gk := range []string{"gk-0", "gk-1"} {
		e, err := l2.Query(nflog.QGroupKey(gk), nflog.QReceiver(recv))
		require.NoError(t, err)
		require.Len(t, e, 1, gk)
	}
	sils, _, err := s2.Query(ctx, silence.QState(silence.SilenceStateActive))
	require.NoError(t, err)
	require.Len(t, sils, 2)
}

func TestUnchangedStateIsNotRewritten(t *testing.T) {
	t.Parallel()
	api, client := newFakeAPI(t)
	p, reg := newPersister(t, client, "am-0")
	var mtx sync.Mutex
	val := []byte("1")
	p.AddSource(kubestate.KeyAlerts, 2, true, func() ([]byte, error) { mtx.Lock(); defer mtx.Unlock(); return val, nil })
	ctx := context.Background()
	require.NoError(t, p.Flush(ctx))
	require.NoError(t, p.Flush(ctx))
	require.Equal(t, 1, api.ApplyCount())
	mtx.Lock()
	val = []byte("2")
	mtx.Unlock()
	require.NoError(t, p.Flush(ctx))
	require.Equal(t, 2, api.ApplyCount())
	require.InDelta(t, 2, testutil.ToFloat64(metric(t, reg, "alertmanager_kubestate_writes_total")), 0)
}

func TestReplicasAndOthersKeepTheirKeys(t *testing.T) {
	t.Parallel()
	api, client := newFakeAPI(t)
	api.Put(kubestatetest.Object{
		Resource: kubestate.Secrets, Namespace: ns, Name: "am-state",
		Strings: map[string]string{"README": "managed by alertmanager"},
		Binary:  map[string][]byte{"something-else": []byte("x")},
	})
	ctx := context.Background()
	p0, _ := newPersister(t, client, "am-0")
	p0.AddSource(kubestate.KeySilences, 0, false, static([]byte("s0")))
	p1, _ := newPersister(t, client, "am-1")
	p1.AddSource(kubestate.KeySilences, 0, false, static([]byte("s1")))
	require.NoError(t, p0.Flush(ctx))
	require.NoError(t, p1.Flush(ctx))
	require.NoError(t, p0.Flush(ctx))

	cm, ok := api.Get(kubestate.Secrets, ns, "am-state")
	require.True(t, ok)
	require.Equal(t, "managed by alertmanager", cm.Strings["README"])
	require.Equal(t, []byte("x"), cm.Binary["something-else"])
	for _, k := range []string{"monitoring.am-0.meta", "monitoring.am-0.silences", "monitoring.am-1.meta", "monitoring.am-1.silences"} {
		require.Contains(t, cm.Binary, k)
	}
}

func TestLoadMissingObject(t *testing.T) {
	t.Parallel()
	_, client := newFakeAPI(t)
	p, _ := newPersister(t, client, "am-0")
	states, err := p.Load(context.Background())
	require.NoError(t, err)
	require.Empty(t, states)
}

func TestLoadAPIErrorAndTimeout(t *testing.T) {
	t.Parallel()
	api, client := newFakeAPI(t)
	p, _ := newPersister(t, client, "am-0")
	api.SetFailStatus(http.StatusInternalServerError)
	_, err := p.Load(context.Background())
	require.Error(t, err)

	api.SetFailStatus(0)
	api.SetDelay(2 * time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = p.Load(ctx)
	require.Error(t, err)
	require.Less(t, time.Since(start), time.Second, "a hanging API server must not hold up the start")
}

func TestLoadSkipsWhatItCannotUse(t *testing.T) {
	t.Parallel()
	api, client := newFakeAPI(t)
	now := time.Now().UTC()
	api.Put(kubestatetest.Object{
		Resource: kubestate.Secrets, Namespace: ns, Name: "am-state",
		Binary: map[string][]byte{
			// Usable, with one unreadable key.
			"monitoring.am-0.meta":     metaJSON(t, 1, ns, "am", "am-0", now, "silences", "nflog"),
			"monitoring.am-0.silences": gz(t, []byte("s0")),
			"monitoring.am-0.nflog":    []byte("not gzip"),
			// Unreadable metadata.
			"monitoring.am-1.meta": []byte("{"),
			// A future format.
			"monitoring.am-2.meta":     metaJSON(t, 2, ns, "am", "am-2", now, "silences"),
			"monitoring.am-2.silences": gz(t, []byte("s2")),
			// Metadata naming another replica.
			"monitoring.am-3.meta": metaJSON(t, 1, ns, "am", "am-9", now),
			// Another Alertmanager pointed at the same object: another
			// group, or the same names in another namespace.
			"monitoring.other-0.meta":     metaJSON(t, 1, ns, "other", "other-0", now, "silences"),
			"monitoring.other-0.silences": gz(t, []byte("foreign")),
			"apps.am-0.meta":              metaJSON(t, 1, "apps", "am", "am-0", now, "silences"),
			"apps.am-0.silences":          gz(t, []byte("foreign")),
			// Old: still used, silences and the notification log expire
			// by their own timestamps.
			"monitoring.am-4.meta":     metaJSON(t, 1, ns, "am", "am-4", now.Add(-200*time.Hour), "silences"),
			"monitoring.am-4.silences": gz(t, []byte("old")),
			// A listed key is missing.
			"monitoring.am-5.meta": metaJSON(t, 1, ns, "am", "am-5", now.Add(-time.Minute), "silences"),
			// Not ours at all.
			"README": []byte("hello"),
		},
	})
	cfg := testConfig(t, "am-0")
	cfg.MaxAge = 120 * time.Hour
	states, err := kubestate.New(cfg, client, discard, nil).Load(context.Background())
	require.NoError(t, err)
	require.Len(t, states, 3)
	require.Equal(t, "am-0", states[0].Replica)
	require.Equal(t, map[string][]byte{"silences": []byte("s0")}, states[0].Data)
	require.Equal(t, "am-5", states[1].Replica)
	require.Empty(t, states[1].Data)
	require.Equal(t, "am-4", states[2].Replica)
	require.Equal(t, map[string][]byte{"silences": []byte("old")}, states[2].Data)
}

func TestLoadRefusesDecompressionBomb(t *testing.T) {
	t.Parallel()
	if testing.Short() {
		t.Skip("allocates 64MiB")
	}
	api, client := newFakeAPI(t)
	api.Put(kubestatetest.Object{
		Resource: kubestate.Secrets, Namespace: ns, Name: "am-state",
		Binary: map[string][]byte{
			"monitoring.am-0.meta":     metaJSON(t, 1, ns, "am", "am-0", time.Now(), "silences"),
			"monitoring.am-0.silences": gz(t, make([]byte, 65<<20)),
		},
	})
	p, _ := newPersister(t, client, "am-1")
	states, err := p.Load(context.Background())
	require.NoError(t, err)
	require.Len(t, states, 1)
	require.Empty(t, states[0].Data)
}

func TestLoadOrdersFreshestFirst(t *testing.T) {
	t.Parallel()
	_, client := newFakeAPI(t)
	ctx := context.Background()
	for _, r := range []string{"am-0", "am-1", "am-2"} {
		p, _ := newPersister(t, client, r)
		p.AddSource(kubestate.KeyAlerts, 2, true, static([]byte("[]")))
		require.NoError(t, p.Flush(ctx))
		time.Sleep(5 * time.Millisecond)
	}
	p, _ := newPersister(t, client, "am-0")
	states, err := p.Load(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"am-2", "am-1", "am-0"}, []string{states[0].Replica, states[1].Replica, states[2].Replica})
}

func TestDegradesWhenOverOwnLimit(t *testing.T) {
	t.Parallel()
	api, client := newFakeAPI(t)
	p, reg := newPersister(t, client, "am-0")
	p.AddSource(kubestate.KeyAlerts, 2, true, static(randomBytes(kubestate.MaxPayloadBytes+1024))) // random data does not compress
	p.AddSource(kubestate.KeySilences, 0, false, static([]byte("silences")))
	p.AddSource(kubestate.KeyNflog, 1, false, static([]byte("nflog")))
	require.NoError(t, p.Flush(context.Background()))

	cm, _ := api.Get(kubestate.Secrets, ns, "am-state")
	require.NotContains(t, cm.Binary, "monitoring.am-0.alerts")
	require.Contains(t, cm.Binary, "monitoring.am-0.nflog")
	require.Contains(t, cm.Binary, "monitoring.am-0.silences")
	require.InDelta(t, 1, testutil.ToFloat64(metric(t, reg, "alertmanager_kubestate_dropped_keys")), 0)

	states, err := p.Load(context.Background())
	require.NoError(t, err)
	require.NotContains(t, states[0].Data, kubestate.KeyAlerts, "metadata must not list the dropped key")
}

func TestDegradesWhenTheObjectIsFull(t *testing.T) {
	t.Parallel()
	api, client := newFakeAPI(t)
	// Someone else's data leaves 30KiB.
	api.Put(kubestatetest.Object{
		Resource: kubestate.Secrets, Namespace: ns, Name: "am-state",
		Binary: map[string][]byte{"other": randomBytes(kubestatetest.MaxObjectBytes - 30<<10)},
	})
	p, _ := newPersister(t, client, "am-0")
	p.AddSource(kubestate.KeySilences, 0, false, static(randomBytes(5<<10)))
	p.AddSource(kubestate.KeyNflog, 1, false, static(randomBytes(10<<10)))
	p.AddSource(kubestate.KeyAlerts, 2, true, static(randomBytes(20<<10)))
	require.NoError(t, p.Flush(context.Background()))
	cm, _ := api.Get(kubestate.Secrets, ns, "am-state")
	require.Contains(t, cm.Binary, "monitoring.am-0.silences")
	require.Contains(t, cm.Binary, "monitoring.am-0.nflog")
	require.NotContains(t, cm.Binary, "monitoring.am-0.alerts")
}

func TestNothingFits(t *testing.T) {
	t.Parallel()
	api, client := newFakeAPI(t)
	api.Put(kubestatetest.Object{
		Resource: kubestate.Secrets, Namespace: ns, Name: "am-state",
		Binary: map[string][]byte{"other": randomBytes(kubestatetest.MaxObjectBytes - 10)},
	})
	p, reg := newPersister(t, client, "am-0")
	p.AddSource(kubestate.KeySilences, 0, false, static(randomBytes(1<<10)))
	err := p.Flush(context.Background())
	require.Error(t, err)
	require.True(t, kubestate.IsTooLarge(err))
	require.Positive(t, testutil.ToFloat64(metric(t, reg, "alertmanager_kubestate_write_failures_total")))
}

func TestDroppedKeyIsRemovedFromTheObject(t *testing.T) {
	t.Parallel()
	api, client := newFakeAPI(t)
	p, _ := newPersister(t, client, "am-0")
	var mtx sync.Mutex
	alerts := []byte("small")
	p.AddSource(kubestate.KeySilences, 0, false, static([]byte("s")))
	p.AddSource(kubestate.KeyAlerts, 2, true, func() ([]byte, error) { mtx.Lock(); defer mtx.Unlock(); return alerts, nil })
	require.NoError(t, p.Flush(context.Background()))
	cm, _ := api.Get(kubestate.Secrets, ns, "am-state")
	require.Contains(t, cm.Binary, "monitoring.am-0.alerts")

	// The alerts outgrow the limit. The previous alerts must not stay
	// behind: they would no longer match the notification log.
	mtx.Lock()
	alerts = randomBytes(kubestate.MaxPayloadBytes + 1)
	mtx.Unlock()
	require.NoError(t, p.Flush(context.Background()))
	cm, _ = api.Get(kubestate.Secrets, ns, "am-state")
	require.NotContains(t, cm.Binary, "monitoring.am-0.alerts")
}

func TestCreateForbiddenUntilPrecreated(t *testing.T) {
	t.Parallel()
	api, client := newFakeAPI(t)
	api.SetAllowCreate(false)
	p, _ := newPersister(t, client, "am-0")
	p.AddSource(kubestate.KeySilences, 0, false, static([]byte("s")))
	err := p.Flush(context.Background())
	var ae *kubestate.APIError
	require.ErrorAs(t, err, &ae)
	require.Equal(t, http.StatusForbidden, ae.StatusCode)

	// With the object created in advance, patch alone is enough.
	api.Put(kubestatetest.Object{Resource: kubestate.Secrets, Namespace: ns, Name: "am-state"})
	require.NoError(t, p.Flush(context.Background()))
}

func TestResyncRepairsOutsideChanges(t *testing.T) {
	t.Parallel()
	api, client := newFakeAPI(t)
	cfg := testConfig(t, "am-0")
	cfg.ResyncInterval = 50 * time.Millisecond
	p := kubestate.New(cfg, client, discard, nil)
	p.AddSource(kubestate.KeySilences, 0, false, static([]byte("s")))
	go p.Run(t.Context())
	p.MarkDirty(kubestate.KeyAlerts)
	require.Eventually(t, func() bool { _, ok := api.Get(kubestate.Secrets, ns, "am-state"); return ok }, 2*time.Second, 5*time.Millisecond)

	api.Delete(kubestate.Secrets, ns, "am-state")
	require.Eventually(t, func() bool { _, ok := api.Get(kubestate.Secrets, ns, "am-state"); return ok }, 2*time.Second, 5*time.Millisecond,
		"a deleted object is written again")

	api.Mutate(kubestate.Secrets, ns, "am-state", func(o *kubestatetest.Object) { delete(o.Binary, "monitoring.am-0.silences") })
	require.Eventually(t, func() bool {
		cm, _ := api.Get(kubestate.Secrets, ns, "am-state")
		_, ok := cm.Binary["monitoring.am-0.silences"]
		return ok
	}, 2*time.Second, 5*time.Millisecond, "a removed key is written again")
}

func TestRunWritesAfterMarkDirtyOnly(t *testing.T) {
	t.Parallel()
	api, client := newFakeAPI(t)
	p, _ := newPersister(t, client, "am-0")
	p.AddSource(kubestate.KeyAlerts, 2, true, static([]byte("1")))
	go p.Run(t.Context())
	time.Sleep(50 * time.Millisecond)
	require.Zero(t, api.ApplyCount())
	p.MarkDirty(kubestate.KeyAlerts)
	require.Eventually(t, func() bool { return api.ApplyCount() == 1 }, time.Second, 5*time.Millisecond)
	for range 100 {
		p.MarkDirty(kubestate.KeyAlerts) // never blocks, and unchanged state is not rewritten
	}
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, 1, api.ApplyCount())
}

func TestRunSurvivesPanicsAndErrors(t *testing.T) {
	t.Parallel()
	api, client := newFakeAPI(t)
	p, reg := newPersister(t, client, "am-0")
	var mtx sync.Mutex
	mode := "panic"
	p.AddSource(kubestate.KeyAlerts, 2, true, func() ([]byte, error) {
		mtx.Lock()
		defer mtx.Unlock()
		switch mode {
		case "panic":
			panic("boom")
		case "error":
			return nil, context.DeadlineExceeded
		}
		return []byte("ok"), nil
	})
	failures := func() float64 {
		return testutil.ToFloat64(metric(t, reg, "alertmanager_kubestate_write_failures_total"))
	}
	setMode := func(m string) { mtx.Lock(); mode = m; mtx.Unlock() }

	go p.Run(t.Context())
	p.MarkDirty(kubestate.KeyAlerts)
	require.Eventually(t, func() bool { return failures() >= 1 }, time.Second, 5*time.Millisecond)
	setMode("error")
	p.MarkDirty(kubestate.KeyAlerts)
	require.Eventually(t, func() bool { return failures() >= 2 }, time.Second, 5*time.Millisecond)
	setMode("ok")
	p.MarkDirty(kubestate.KeyAlerts)
	require.Eventually(t, func() bool { return api.ApplyCount() == 1 }, time.Second, 5*time.Millisecond)
}

type recordingHandler struct {
	mtx  sync.Mutex
	msgs []string
}

func (h *recordingHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *recordingHandler) Handle(_ context.Context, r slog.Record) error {
	h.mtx.Lock()
	defer h.mtx.Unlock()
	msg := r.Message
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == "hint" && a.Value.String() != "" {
			msg += " | " + a.Value.String()
		}
		return true
	})
	h.msgs = append(h.msgs, msg)
	return nil
}

func (h *recordingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *recordingHandler) WithGroup(string) slog.Handler      { return h }

func (h *recordingHandler) all() []string {
	h.mtx.Lock()
	defer h.mtx.Unlock()
	return append([]string(nil), h.msgs...)
}

func TestFailuresAreLoggedOnceWithAHint(t *testing.T) {
	t.Parallel()
	api, client := newFakeAPI(t)
	api.SetFailStatus(http.StatusForbidden)
	h := &recordingHandler{}
	p := kubestate.New(testConfig(t, "am-0"), client, slog.New(h), nil)
	p.AddSource(kubestate.KeySilences, 0, false, static([]byte("s")))
	for range 5 {
		require.Error(t, p.Flush(context.Background()))
	}
	api.SetFailStatus(0)
	require.NoError(t, p.Flush(context.Background()))

	msgs := h.all()
	require.Len(t, msgs, 2, "%v", msgs)
	require.Contains(t, msgs[0], "writing state failed")
	require.Contains(t, msgs[0], "RBAC: the service account needs get and patch on secrets/am-state in namespace monitoring, and create if the secret is not created in advance")
	require.Contains(t, msgs[1], "works again")
}

type countingMerger struct {
	calls int
	sizes []int
	fail  bool
}

func (m *countingMerger) Merge(b []byte) error {
	m.calls++
	m.sizes = append(m.sizes, len(b))
	if m.fail {
		return context.Canceled
	}
	return nil
}

func TestMergeAllFeedsOneEntryAtATime(t *testing.T) {
	t.Parallel()
	l := newLog(t)
	recv := &nflogpb.Receiver{GroupName: "g", Integration: "slack"}
	for i := range 5 {
		require.NoError(t, l.Log(recv, string(rune('a'+i)), []uint64{uint64(i)}, nil, nil, nil, time.Hour))
	}
	b, err := nflogSource(l)()
	require.NoError(t, err)
	m := &countingMerger{}
	n, err := kubestate.MergeAll([]kubestate.ReplicaState{{Replica: "am-0", Data: map[string][]byte{kubestate.KeyNflog: b}}}, kubestate.KeyNflog, m)
	require.NoError(t, err)
	require.Equal(t, 5, n)
	require.Equal(t, 5, m.calls)
	total := 0
	for _, s := range m.sizes {
		total += s
	}
	require.Equal(t, len(b), total, "entries are passed whole and only once")
}

func TestMergeAllReportsErrorsAndGoesOn(t *testing.T) {
	t.Parallel()
	m := &countingMerger{}
	n, err := kubestate.MergeAll([]kubestate.ReplicaState{
		{Replica: "am-0", Data: map[string][]byte{kubestate.KeyNflog: {0xff, 0xff, 0xff, 0x0f, 1, 2}}},
		{Replica: "am-1", Data: map[string][]byte{kubestate.KeyNflog: nil}},
		{Replica: "am-2", Data: map[string][]byte{}},
	}, kubestate.KeyNflog, m)
	require.Error(t, err)
	require.Zero(t, n)

	l := newLog(t)
	require.NoError(t, l.Log(&nflogpb.Receiver{GroupName: "g"}, "a", []uint64{1}, nil, nil, nil, time.Hour))
	b, err := nflogSource(l)()
	require.NoError(t, err)
	m = &countingMerger{fail: true}
	n, err = kubestate.MergeAll([]kubestate.ReplicaState{{Replica: "am-0", Data: map[string][]byte{kubestate.KeyNflog: b}}}, kubestate.KeyNflog, m)
	require.Error(t, err)
	require.Zero(t, n)
}

func TestAlertsEncodingIgnoresRefreshes(t *testing.T) {
	t.Parallel()
	now := time.Now()
	mk := func(endsAt, updatedAt time.Time) *alert.Alert {
		return alert.New(model.Alert{
			Labels:      model.LabelSet{"alertname": "A", "team": "x"},
			Annotations: model.LabelSet{"summary": "s"},
			StartsAt:    now.Add(-time.Hour),
			EndsAt:      endsAt,
		}, updatedAt, false)
	}
	a1, err := kubestate.EncodeAlerts([]*alert.Alert{mk(now.Add(time.Minute), now)}, now)
	require.NoError(t, err)
	a2, err := kubestate.EncodeAlerts([]*alert.Alert{mk(now.Add(2*time.Minute), now.Add(15*time.Second))}, now)
	require.NoError(t, err)
	require.Equal(t, a1, a2, "a sender refresh must not change the snapshot")

	resolved, err := kubestate.EncodeAlerts([]*alert.Alert{mk(now.Add(-time.Second), now)}, now)
	require.NoError(t, err)
	require.NotEqual(t, a1, resolved, "resolving must change the snapshot")

	other := alert.New(model.Alert{Labels: model.LabelSet{"alertname": "B"}, StartsAt: now, EndsAt: now.Add(time.Minute)}, now, false)
	x, err := kubestate.EncodeAlerts([]*alert.Alert{mk(now.Add(time.Minute), now), other}, now)
	require.NoError(t, err)
	y, err := kubestate.EncodeAlerts([]*alert.Alert{other, mk(now.Add(time.Minute), now)}, now)
	require.NoError(t, err)
	require.Equal(t, x, y, "order does not matter")
}

func TestDecodeAlerts(t *testing.T) {
	t.Parallel()
	now := time.Now()
	firing := alert.New(model.Alert{Labels: model.LabelSet{"alertname": "F"}, Annotations: model.LabelSet{"summary": "s"}, StartsAt: now.Add(-time.Hour), EndsAt: now.Add(time.Minute), GeneratorURL: "http://prom/graph"}, now, false)
	resolved := alert.New(model.Alert{Labels: model.LabelSet{"alertname": "R"}, StartsAt: now.Add(-time.Hour), EndsAt: now.Add(-10 * time.Minute)}, now, false)
	b, err := kubestate.EncodeAlerts([]*alert.Alert{firing, resolved}, now)
	require.NoError(t, err)

	later := now.Add(30 * time.Minute) // a restart after a long outage
	got, err := kubestate.DecodeAlerts(b, later, 2*time.Minute, now)
	require.NoError(t, err)
	require.Len(t, got, 1, "resolved alerts are not persisted")
	f := got[0]
	require.Equal(t, firing.Fingerprint(), f.Fingerprint())
	require.Equal(t, firing.Annotations, f.Annotations)
	require.Equal(t, firing.GeneratorURL, f.GeneratorURL)
	require.True(t, f.StartsAt.Equal(firing.StartsAt))
	require.False(t, f.ResolvedAt(later), "a restored alert stays firing during grace")
	require.True(t, f.ResolvedAt(later.Add(3*time.Minute)), "and resolves if nobody refreshes it")
	require.True(t, f.Timeout, "its EndsAt must lose to a sender refresh")

	refresh := alert.New(model.Alert{Labels: f.Labels, StartsAt: f.StartsAt, EndsAt: later.Add(time.Minute)}, later, false)
	require.True(t, f.Merge(refresh).EndsAt.Equal(later.Add(time.Minute)), "a refresh wins over the restored EndsAt")
	resolve := alert.New(model.Alert{Labels: f.Labels, StartsAt: f.StartsAt, EndsAt: later.Add(-time.Second)}, later, false)
	require.True(t, f.Merge(resolve).ResolvedAt(later), "so does an explicit resolve")
}

func TestDecodeAlertsDropsInvalidRecords(t *testing.T) {
	t.Parallel()
	now := time.Now()
	b := []byte(`[
		{"labels":{}},
		{"labels":{"":"x"}},
		{"labels":{"alertname":"A"},"annotations":{"":"x"}},
		{"labels":{"alertname":"B"},"resolved":true},
		{"labels":{"alertname":"C"}}
	]`)
	got, err := kubestate.DecodeAlerts(b, now, time.Minute, now)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, model.LabelValue("C"), got[0].Labels["alertname"])
	require.Equal(t, now, got[0].StartsAt, "a missing StartsAt becomes the snapshot time")

	_, err = kubestate.DecodeAlerts([]byte("{"), now, time.Minute, now)
	require.Error(t, err)
}

func TestRestoreAlertsUsesOnlyTheFreshestSnapshot(t *testing.T) {
	t.Parallel()
	now := time.Now()
	old, err := kubestate.EncodeAlerts([]*alert.Alert{alert.New(model.Alert{Labels: model.LabelSet{"alertname": "Old"}, StartsAt: now, EndsAt: now.Add(time.Minute)}, now, false)}, now)
	require.NoError(t, err)

	// The freshest snapshot has no alerts (they did not fit): nothing is
	// restored, not even from the older one.
	got, from, err := kubestate.RestoreAlerts([]kubestate.ReplicaState{
		{Replica: "am-1", SavedAt: now, Data: map[string][]byte{kubestate.KeySilences: {}}},
		{Replica: "am-0", SavedAt: now.Add(-time.Minute), Data: map[string][]byte{kubestate.KeyAlerts: old}},
	}, now, time.Minute, 0)
	require.NoError(t, err)
	require.Equal(t, "am-1", from)
	require.Empty(t, got)

	got, from, err = kubestate.RestoreAlerts([]kubestate.ReplicaState{
		{Replica: "am-0", SavedAt: now.Add(time.Hour), Data: map[string][]byte{kubestate.KeyAlerts: old}},
	}, now, time.Minute, 0)
	require.NoError(t, err)
	require.Equal(t, "am-0", from)
	require.Len(t, got, 1)
	require.Equal(t, now, got[0].UpdatedAt, "a snapshot from the future is clamped to now")

	got, _, err = kubestate.RestoreAlerts(nil, now, time.Minute, 0)
	require.NoError(t, err)
	require.Empty(t, got)
}

func TestClientRequests(t *testing.T) {
	t.Parallel()
	var mtx sync.Mutex
	var seen []*http.Request
	srv := newServer(t, func(w http.ResponseWriter, r *http.Request) {
		mtx.Lock()
		seen = append(seen, r.Clone(context.Background()))
		mtx.Unlock()
		switch r.Method {
		case http.MethodGet:
			http.Error(w, `{"kind":"Status","code":404}`, http.StatusNotFound)
		case http.MethodPatch:
			_, _ = w.Write([]byte(`{}`))
		}
	})
	tokens := 0
	c := &kubestate.Client{BaseURL: srv, HTTP: http.DefaultClient, Token: func() (string, error) {
		tokens++
		return "t" + string(rune('0'+tokens)), nil
	}}
	ref := kubestate.Ref{Resource: kubestate.ConfigMaps, Namespace: "ns", Name: "cm"}
	_, err := c.Get(context.Background(), ref)
	require.ErrorIs(t, err, kubestate.ErrNotFound)
	require.NoError(t, c.Apply(context.Background(), ref, map[string][]byte{"k": []byte("v")}, "alertmanager-am-0"))

	require.Len(t, seen, 2)
	require.Equal(t, "Bearer t1", seen[0].Header.Get("Authorization"))
	require.Equal(t, "Bearer t2", seen[1].Header.Get("Authorization"), "the token is read for every request (it rotates)")
	require.Equal(t, "/api/v1/namespaces/ns/configmaps/cm", seen[1].URL.Path)
	require.Equal(t, "application/apply-patch+yaml", seen[1].Header.Get("Content-Type"))
	require.Equal(t, "alertmanager-am-0", seen[1].URL.Query().Get("fieldManager"))
	require.Equal(t, "true", seen[1].URL.Query().Get("force"))
}

func TestIsTooLarge(t *testing.T) {
	t.Parallel()
	require.True(t, kubestate.IsTooLarge(&kubestate.APIError{StatusCode: 413}))
	require.True(t, kubestate.IsTooLarge(&kubestate.APIError{StatusCode: 422, Body: "[]: Too long: must have at most 1048576 bytes"}))
	require.False(t, kubestate.IsTooLarge(&kubestate.APIError{StatusCode: 422, Body: "invalid key"}))
	require.False(t, kubestate.IsTooLarge(&kubestate.APIError{StatusCode: 500}))
	require.False(t, kubestate.IsTooLarge(context.Canceled))
}

func TestInClusterClientOutsideAPod(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	t.Setenv("KUBERNETES_SERVICE_PORT", "")
	_, err := kubestate.NewInClusterClient()
	require.Error(t, err)
}

func TestBothResources(t *testing.T) {
	t.Parallel()
	for _, res := range []kubestate.Resource{kubestate.Secrets, kubestate.ConfigMaps} {
		t.Run(string(res), func(t *testing.T) {
			t.Parallel()
			api, client := newFakeAPI(t)
			cfg := testConfig(t, "am-0")
			cfg.Resource = res
			p := kubestate.New(cfg, client, discard, nil)
			p.AddSource(kubestate.KeySilences, 0, false, static([]byte("s")))
			require.NoError(t, p.Flush(context.Background()))
			o, ok := api.Get(res, ns, "am-state")
			require.True(t, ok)
			require.Contains(t, o.Binary, "monitoring.am-0.silences")
			states, err := p.Load(context.Background())
			require.NoError(t, err)
			require.Equal(t, []byte("s"), states[0].Data[kubestate.KeySilences])
		})
	}
}

func TestSignalledSourcesAreReadOnlyAfterAChange(t *testing.T) {
	t.Parallel()
	_, client := newFakeAPI(t)
	p, _ := newPersister(t, client, "am-0")
	var mtx sync.Mutex
	calls := 0
	p.AddSource(kubestate.KeyNflog, 1, false, func() ([]byte, error) { mtx.Lock(); defer mtx.Unlock(); calls++; return []byte("n"), nil })
	read := func() int { mtx.Lock(); defer mtx.Unlock(); return calls }
	ctx := context.Background()
	for range 3 {
		require.NoError(t, p.Flush(ctx))
	}
	require.Equal(t, 1, read(), "read once, then only after a change")
	p.MarkDirty(kubestate.KeyNflog)
	require.NoError(t, p.Flush(ctx))
	require.Equal(t, 2, read())
	p.MarkDirty(kubestate.KeyAlerts) // another source's change
	require.NoError(t, p.Flush(ctx))
	require.Equal(t, 2, read())
}

func TestPolledSourceThatDoesNotFitWaitsForResync(t *testing.T) {
	t.Parallel()
	api, client := newFakeAPI(t)
	cfg := testConfig(t, "am-0")
	cfg.CheckInterval = 10 * time.Millisecond
	cfg.ResyncInterval = 300 * time.Millisecond
	p := kubestate.New(cfg, client, discard, nil)
	var mtx sync.Mutex
	calls := 0
	big := randomBytes(kubestate.MaxPayloadBytes + 1)
	p.AddSource(kubestate.KeySilences, 0, false, static([]byte("s")))
	p.AddSource(kubestate.KeyAlerts, 2, true, func() ([]byte, error) { mtx.Lock(); defer mtx.Unlock(); calls++; return big, nil })
	read := func() int { mtx.Lock(); defer mtx.Unlock(); return calls }

	go p.Run(t.Context())
	require.Eventually(t, func() bool { return api.ApplyCount() >= 1 }, time.Second, 5*time.Millisecond)
	before := read()
	time.Sleep(100 * time.Millisecond) // ten checks
	require.Equal(t, before, read(), "alerts that did not fit are not encoded on every check")
	require.Eventually(t, func() bool { return read() > before }, time.Second, 5*time.Millisecond, "but are tried again on resync")
}

func TestRestoreAlertsMaxAge(t *testing.T) {
	t.Parallel()
	now := time.Now()
	b, err := kubestate.EncodeAlerts([]*alert.Alert{alert.New(model.Alert{Labels: model.LabelSet{"alertname": "A"}, StartsAt: now, EndsAt: now.Add(time.Minute)}, now, false)}, now)
	require.NoError(t, err)
	old := []kubestate.ReplicaState{{Replica: "am-0", SavedAt: now.Add(-10 * 24 * time.Hour), Data: map[string][]byte{kubestate.KeyAlerts: b}}}
	got, _, err := kubestate.RestoreAlerts(old, now, time.Minute, 120*time.Hour)
	require.NoError(t, err)
	require.Empty(t, got, "alerts from a snapshot older than max-age are not restored")
	got, _, err = kubestate.RestoreAlerts(old, now, time.Minute, 0)
	require.NoError(t, err)
	require.Len(t, got, 1, "zero max-age keeps everything")
}

func TestLongNamesDoNotCollide(t *testing.T) {
	t.Parallel()
	api, client := newFakeAPI(t)
	podNS := strings.Repeat("n", 60)
	group := strings.Repeat("g", 110)
	for _, r := range []string{group + "-0", group + "-1"} {
		cfg := kubestate.Config{Namespace: ns, PodNamespace: podNS, Replica: r, Name: "am-state"}
		require.NoError(t, cfg.Validate())
		p := kubestate.New(cfg, client, discard, nil)
		p.AddSource(kubestate.KeySilences, 0, false, static([]byte(r)))
		require.NoError(t, p.Flush(context.Background()))
	}
	o, _ := api.Get(kubestate.Secrets, ns, "am-state")
	require.Contains(t, o.Binary, podNS+"."+group+"-0.silences")
	require.Contains(t, o.Binary, podNS+"."+group+"-1.silences")
}

// MarkDirty runs inside the nflog and silence locks while gossip is already
// running; it must not race with the alerts source being added.
func TestMarkDirtyWhileSourcesAreAdded(t *testing.T) {
	t.Parallel()
	_, client := newFakeAPI(t)
	p, _ := newPersister(t, client, "am-0")
	p.AddSource(kubestate.KeyNflog, 1, false, static([]byte("n")))
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 1000 {
			p.MarkDirty(kubestate.KeyNflog)
		}
	}()
	p.AddSource(kubestate.KeyAlerts, 2, true, static([]byte("[]")))
	p.AddSource(kubestate.KeySilences, 0, false, static([]byte("s")))
	<-done
	require.NoError(t, p.Flush(context.Background()))
}
