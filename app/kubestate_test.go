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

import (
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/prometheus/alertmanager/internal/kubestate"
	"github.com/prometheus/alertmanager/internal/kubestate/kubestatetest"
)

func kubeStateOpts(cfg *kubestate.Config) Options {
	return Options{KubeState: cfg, Retention: 120 * time.Hour}
}

func enabledGauge(t *testing.T, reg *prometheus.Registry) float64 {
	t.Helper()
	mfs, err := reg.Gather()
	require.NoError(t, err)
	for _, mf := range mfs {
		if mf.GetName() == "alertmanager_kubestate_enabled" {
			return mf.GetMetric()[0].GetGauge().GetValue()
		}
	}
	t.Fatal("alertmanager_kubestate_enabled is not registered")
	return 0
}

func TestSetupKubeStateOff(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	p, states := setupKubeState(Options{}, "am-0", slog.New(slog.DiscardHandler), reg)
	require.Nil(t, p)
	require.Nil(t, states)
	n, err := testutil.GatherAndCount(reg)
	require.NoError(t, err)
	require.Zero(t, n, "no metrics when the feature is off")
}

func TestSetupKubeStateOutsideAPodDisablesItself(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	t.Setenv("KUBERNETES_SERVICE_PORT", "")
	for name, cfg := range map[string]*kubestate.Config{
		"no namespace":   {},
		"with namespace": {Namespace: "monitoring"},
	} {
		t.Run(name, func(t *testing.T) {
			reg := prometheus.NewRegistry()
			p, states := setupKubeState(kubeStateOpts(cfg), "am-0", slog.New(slog.DiscardHandler), reg)
			require.Nil(t, p)
			require.Nil(t, states)
			require.Zero(t, enabledGauge(t, reg))
		})
	}
}

func TestSetupKubeStateInvalidConfigDisablesItself(t *testing.T) {
	t.Parallel()
	_, srv := kubestatetest.NewServer()
	defer srv.Close()
	reg := prometheus.NewRegistry()
	p, _ := setupKubeState(kubeStateOpts(&kubestate.Config{APIURL: srv.URL, Namespace: "monitoring"}), "bad/hostname", slog.New(slog.DiscardHandler), reg)
	require.Nil(t, p)
	require.Zero(t, enabledGauge(t, reg))

	reg = prometheus.NewRegistry()
	p, _ = setupKubeState(kubeStateOpts(&kubestate.Config{APIURL: srv.URL}), "am-0", slog.New(slog.DiscardHandler), reg)
	require.Nil(t, p, "an explicit API URL needs an explicit namespace")
}

func TestSetupKubeStateUnreachableAPIStartsEmpty(t *testing.T) {
	t.Parallel()
	api, srv := kubestatetest.NewServer()
	defer srv.Close()
	api.SetDelay(10 * time.Second)
	reg := prometheus.NewRegistry()
	start := time.Now()
	p, states := setupKubeState(kubeStateOpts(&kubestate.Config{
		APIURL: srv.URL, Namespace: "monitoring", LoadTimeout: 200 * time.Millisecond,
	}), "am-0", slog.New(slog.DiscardHandler), reg)
	require.NotNil(t, p, "writes are still attempted later")
	require.Nil(t, states)
	require.Less(t, time.Since(start), 2*time.Second)
	require.InDelta(t, 1, enabledGauge(t, reg), 0)

	api.SetDelay(0)
	api.SetFailStatus(http.StatusForbidden)
	p, states = setupKubeState(kubeStateOpts(&kubestate.Config{APIURL: srv.URL, Namespace: "monitoring"}), "am-0", slog.New(slog.DiscardHandler), prometheus.NewRegistry())
	require.NotNil(t, p)
	require.Nil(t, states)
}

func TestSetupKubeStateDefaults(t *testing.T) {
	t.Parallel()
	api, srv := kubestatetest.NewServer()
	defer srv.Close()
	// A snapshot written by the other replica of the same StatefulSet.
	cfg := kubestate.Config{APIURL: srv.URL, Namespace: "monitoring", Replica: "am-main-1"}
	require.NoError(t, cfg.Validate())
	other := kubestate.New(cfg, &kubestate.Client{BaseURL: srv.URL, HTTP: srv.Client()}, slog.New(slog.DiscardHandler), nil)
	other.AddSource(kubestate.KeySilences, prioritySilences, false, func() ([]byte, error) { return nil, nil })
	require.NoError(t, other.Flush(t.Context()))
	_, ok := api.Get(kubestate.Secrets, "monitoring", "am-main-state")
	require.True(t, ok)

	p, states := setupKubeState(kubeStateOpts(&kubestate.Config{APIURL: srv.URL, Namespace: "monitoring"}), "am-main-0", slog.New(slog.DiscardHandler), prometheus.NewRegistry())
	require.NotNil(t, p)
	require.Len(t, states, 1, "group and ConfigMap name come from the hostname")
	require.Equal(t, "am-main-1", states[0].Replica)
}
