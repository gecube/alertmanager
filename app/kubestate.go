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

package app

// Wiring for internal/kubestate, kept in its own file so that app.go only
// changes in a few places.
//
// Every function here degrades instead of failing: a misconfiguration, an
// unreachable API server, missing RBAC or a corrupt snapshot is logged and
// Alertmanager runs as it would on an empty volume.

import (
	"context"
	"log/slog"
	"net/http"
	"runtime/debug"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/prometheus/alertmanager/alert"
	"github.com/prometheus/alertmanager/cluster"
	"github.com/prometheus/alertmanager/internal/kubestate"
	"github.com/prometheus/alertmanager/provider/mem"
)

// Snapshot priorities: when the state does not fit, the highest number is
// dropped first. Silences are the only state a human typed in.
const (
	prioritySilences = iota
	priorityNflog
	priorityAlerts
)

// setupKubeState creates the persister and loads the snapshots. It returns
// nil when the feature is off or cannot work here.
func setupKubeState(opts Options, hostname string, logger *slog.Logger, reg prometheus.Registerer) (*kubestate.Persister, []kubestate.ReplicaState) {
	if opts.KubeState == nil {
		return nil, nil
	}
	l := logger.With("component", "kubestate")
	enabled := promauto.With(reg).NewGauge(prometheus.GaugeOpts{
		Name: "alertmanager_kubestate_enabled",
		Help: "1 if state is kept in Kubernetes, 0 if it was requested but could not be set up.",
	})

	cfg := *opts.KubeState
	if cfg.Replica == "" {
		cfg.Replica = hostname
	}
	if cfg.MaxAge == 0 {
		cfg.MaxAge = opts.Retention
	}

	var client *kubestate.Client
	if cfg.APIURL != "" {
		client = &kubestate.Client{BaseURL: cfg.APIURL, HTTP: &http.Client{Timeout: 10 * time.Second}}
	} else {
		if cfg.PodNamespace == "" {
			ns, err := kubestate.InClusterNamespace()
			if err != nil {
				l.Error("state storage disabled: cannot read the pod's namespace", "err", err)
				return nil, nil
			}
			cfg.PodNamespace = ns
		}
		if cfg.Namespace == "" {
			cfg.Namespace = cfg.PodNamespace
		}
		c, err := kubestate.NewInClusterClient()
		if err != nil {
			l.Error("state storage disabled: cannot talk to the Kubernetes API", "err", err)
			return nil, nil
		}
		client = c
	}
	if err := cfg.Validate(); err != nil {
		l.Error("state storage disabled: invalid configuration", "err", err)
		return nil, nil
	}

	p := kubestate.New(cfg, client, l, reg)
	enabled.Set(1)
	l.Info("state storage enabled", "object", cfg.Resource, "namespace", cfg.Namespace, "name", cfg.Name, "group", cfg.Group, "replica", cfg.PodNamespace+"/"+cfg.Replica)

	ctx, cancel := context.WithTimeout(context.Background(), cfg.LoadTimeout)
	defer cancel()
	states, err := p.Load(ctx)
	if err != nil {
		l.Error("loading state failed, starting with empty state", "err", err)
		return p, nil
	}
	if len(states) == 0 {
		l.Info("no saved state found, starting with empty state")
	}
	for _, s := range states {
		l.Info("found saved state", "replica", s.Replica, "saved_at", s.SavedAt)
	}
	return p, states
}

func restoreKubeState(states []kubestate.ReplicaState, key string, m kubestate.Merger, logger *slog.Logger) {
	l := logger.With("component", "kubestate", "key", key)
	defer func() {
		if r := recover(); r != nil {
			l.Error("panic while restoring state, continuing without it", "panic", r, "stack", string(debug.Stack()))
		}
	}()
	n, err := kubestate.MergeAll(states, key, m)
	if err != nil {
		l.Warn("restoring state partly failed", "err", err)
	}
	if n > 0 {
		l.Info("restored state", "entries", n)
	}
}

// startKubeState restores alerts and starts the writer.
//
// Restored alerts are added once the gossip cluster has settled, the moment
// a sender's re-sent alerts would start counting: the first flush of their
// groups then is not held up by settling, and the peers' notification log
// has been merged. Until then the writer keeps the stored alerts as they
// were, so that a second restart in that window does not lose them.
func startKubeState(a *App, p *kubestate.Persister, states []kubestate.ReplicaState, alerts *mem.Alerts, peer *cluster.Peer, logger *slog.Logger) {
	l := logger.With("component", "kubestate")
	cfg := p.Config()
	ctx, cancel := context.WithCancel(context.Background())

	var pending []byte
	if len(states) > 0 {
		pending = states[0].Data[kubestate.KeyAlerts]
	}
	var restored atomic.Bool
	restore := func() {
		defer restored.Store(true)
		defer func() {
			if r := recover(); r != nil {
				l.Error("panic while restoring alerts, continuing without them", "panic", r, "stack", string(debug.Stack()))
			}
		}()
		as, from, err := kubestate.RestoreAlerts(states, time.Now(), cfg.RestoreGrace, cfg.MaxAge)
		if err != nil {
			l.Warn("restoring alerts failed", "replica", from, "err", err)
			return
		}
		if len(as) == 0 {
			return
		}
		if err := alerts.Put(context.Background(), as...); err != nil {
			l.Warn("restoring alerts failed", "replica", from, "err", err)
			return
		}
		l.Info("restored alerts", "replica", from, "alerts", len(as))
	}

	p.AddSource(kubestate.KeyAlerts, priorityAlerts, true, func() ([]byte, error) {
		if !restored.Load() && pending != nil {
			return pending, nil
		}
		it := alerts.GetPending()
		defer it.Close()
		var list []*alert.Alert
		for pa := range it.Next() {
			list = append(list, pa.Data)
		}
		if err := it.Err(); err != nil {
			return nil, err
		}
		return kubestate.EncodeAlerts(list, time.Now())
	})

	if peer == nil {
		restore()
	} else {
		go func() {
			// Settle closes the ready channel on success and on timeout.
			// An error means shutdown came first: the stored alerts are
			// written back as they were.
			if err := peer.WaitReady(ctx); err != nil {
				return
			}
			restore()
		}()
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		p.Run(ctx)
	}()
	// Registered after the alerts provider, so with LIFO teardown the last
	// write happens before the provider closes. It is bounded: a hanging
	// API server must not hold up shutdown.
	a.onStop("kubestate", func() error {
		cancel()
		<-done
		fctx, fcancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer fcancel()
		if err := p.Flush(fctx); err != nil {
			l.Warn("final state write failed", "err", err)
		}
		return nil
	})
}
