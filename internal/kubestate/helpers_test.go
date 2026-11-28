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
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

func newServer(t *testing.T, h http.HandlerFunc) string {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv.URL
}

// metric returns a registered metric family as a collector that testutil
// can read.
func metric(t *testing.T, reg *prometheus.Registry, name string) prometheus.Collector {
	t.Helper()
	mfs, err := reg.Gather()
	require.NoError(t, err)
	for _, mf := range mfs {
		if mf.GetName() == name {
			return gathered{mf: mf}
		}
	}
	t.Fatalf("metric %s is not registered", name)
	return nil
}

type gathered struct{ mf *dto.MetricFamily }

func (g gathered) desc() *prometheus.Desc {
	return prometheus.NewDesc(g.mf.GetName(), g.mf.GetHelp(), nil, nil)
}

func (g gathered) Describe(ch chan<- *prometheus.Desc) { ch <- g.desc() }

func (g gathered) Collect(ch chan<- prometheus.Metric) {
	for _, m := range g.mf.GetMetric() {
		switch {
		case m.GetCounter() != nil:
			ch <- prometheus.MustNewConstMetric(g.desc(), prometheus.CounterValue, m.GetCounter().GetValue())
		case m.GetGauge() != nil:
			ch <- prometheus.MustNewConstMetric(g.desc(), prometheus.GaugeValue, m.GetGauge().GetValue())
		}
	}
}
