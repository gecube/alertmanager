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

package main

import (
	"github.com/alecthomas/kingpin/v2"

	"github.com/prometheus/alertmanager/internal/kubestate"
)

// registerKubeStateFlags adds the --state.kubernetes.* flags. The returned
// function, called after parsing, gives the configuration, or nil when the
// feature is off.
func registerKubeStateFlags(app *kingpin.Application) func() *kubestate.Config {
	var (
		enabled = app.Flag("state.kubernetes.enabled",
			"Keep silences, the notification log and firing alerts in a Kubernetes Secret or ConfigMap so that they survive a restart of all replicas. Failures never stop Alertmanager; see KUBESTATE.md.").Bool()
		resource = app.Flag("state.kubernetes.resource",
			"Kind of object that holds the state: secret or configmap.").Default("secret").Enum("secret", "configmap")
		namespace = app.Flag("state.kubernetes.namespace",
			"Namespace of the object. Defaults to the pod's namespace.").String()
		name = app.Flag("state.kubernetes.name",
			"Name of the object shared by all replicas. Defaults to <group>-state.").String()
		group = app.Flag("state.kubernetes.group",
			"Name shared by all replicas of this Alertmanager. Defaults to the hostname without the StatefulSet ordinal.").String()
		replica = app.Flag("state.kubernetes.replica",
			"Name of this replica. Defaults to the hostname.").String()
		flushDelay = app.Flag("state.kubernetes.flush-delay",
			"How long to batch changes before writing them.").Default("1s").Duration()
		checkInterval = app.Flag("state.kubernetes.check-interval",
			"How often to compare the alerts with the last write.").Default("5s").Duration()
		resyncInterval = app.Flag("state.kubernetes.resync-interval",
			"How often to rewrite the state even if it did not change, to repair an object changed by someone else.").Default("5m").Duration()
		restoreGrace = app.Flag("state.kubernetes.restore-grace",
			"How long a restored firing alert waits for a refresh from its sender before it is treated as resolved.").Default("5m").Duration()
		maxAge = app.Flag("state.kubernetes.max-age",
			"Do not restore alerts from a snapshot older than this. Zero means --data.retention. Silences and the notification log are always restored.").Default("0s").Duration()
		loadTimeout = app.Flag("state.kubernetes.load-timeout",
			"How long to wait for the saved state on start before starting without it.").Default("5s").Duration()
		apiURL = app.Flag("state.kubernetes.api-url",
			"Kubernetes API URL, unauthenticated. For tests only.").Hidden().String()
	)
	return func() *kubestate.Config {
		if !*enabled {
			return nil
		}
		res, _ := kubestate.ParseResource(*resource) // the flag is an enum
		return &kubestate.Config{
			Resource:       res,
			Namespace:      *namespace,
			Name:           *name,
			Group:          *group,
			Replica:        *replica,
			FlushDelay:     *flushDelay,
			CheckInterval:  *checkInterval,
			ResyncInterval: *resyncInterval,
			RestoreGrace:   *restoreGrace,
			MaxAge:         *maxAge,
			LoadTimeout:    *loadTimeout,
			APIURL:         *apiURL,
		}
	}
}
