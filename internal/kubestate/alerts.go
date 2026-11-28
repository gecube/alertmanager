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

package kubestate

import (
	"encoding/json"
	"sort"
	"time"

	"github.com/prometheus/common/model"

	"github.com/prometheus/alertmanager/alert"
)

// Firing alerts are persisted so that an alert which resolves while every
// replica is down still gets its resolved notification, however long the
// outage. The notification log only keeps hashes: without the alert itself
// Alertmanager cannot tell that a group it notified about has gone quiet,
// and senders stop re-sending a resolved alert after a while (15 minutes for
// Prometheus and vmalert).
//
// Resolved alerts are not persisted. Senders re-send them for a while, which
// covers a short outage, and restoring one is harmful: a replica that cannot
// yet be reached by the sender would keep the stale resolved alert while its
// peer gets the alert firing again, see the peer's "firing" entry in the
// notification log, and send a false resolved notification.
//
// Senders refresh firing alerts every evaluation and push EndsAt forward each
// time. That refresh is not a state change, so EndsAt and UpdatedAt are left
// out: the snapshot only changes when an alert starts firing, resolves, or
// changes its annotations.
type alertRecord struct {
	Labels       model.LabelSet `json:"labels"`
	Annotations  model.LabelSet `json:"annotations,omitempty"`
	StartsAt     time.Time      `json:"startsAt"`
	GeneratorURL string         `json:"generatorURL,omitempty"`
}

// EncodeAlerts serialises the alerts that are firing at now, in a stable
// order.
func EncodeAlerts(alerts []*alert.Alert, now time.Time) ([]byte, error) {
	firing := make([]*alert.Alert, 0, len(alerts))
	for _, a := range alerts {
		if !a.ResolvedAt(now) {
			firing = append(firing, a)
		}
	}
	sort.Slice(firing, func(i, j int) bool { return firing[i].Fingerprint() < firing[j].Fingerprint() })
	recs := make([]alertRecord, 0, len(firing))
	for _, a := range firing {
		recs = append(recs, alertRecord{
			Labels:       a.Labels,
			Annotations:  a.Annotations,
			StartsAt:     a.StartsAt.UTC(),
			GeneratorURL: a.GeneratorURL,
		})
	}
	return json.Marshal(recs)
}

// DecodeAlerts rebuilds alerts from a snapshot.
//
// Each alert gets EndsAt = now+grace and Timeout set, the same shape as an
// alert whose sender went quiet. If the sender still fires it, the next
// refresh replaces EndsAt (a timeout EndsAt never wins a merge) and, since
// the notification log already has it, nothing is sent. If it resolved while
// Alertmanager was down, it expires after grace and its group sends the
// resolved notification.
//
// Records the alerts API would refuse are dropped one by one, so one bad
// record does not cost the others.
func DecodeAlerts(b []byte, now time.Time, grace time.Duration, updatedAt time.Time) ([]*alert.Alert, error) {
	// Label sets are decoded as plain maps: model.LabelSet refuses a whole
	// document over one bad name.
	var raw []struct {
		Labels       map[string]string `json:"labels"`
		Annotations  map[string]string `json:"annotations"`
		StartsAt     time.Time         `json:"startsAt"`
		GeneratorURL string            `json:"generatorURL"`
		Resolved     bool              `json:"resolved"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		return nil, err
	}
	out := make([]*alert.Alert, 0, len(raw))
	for _, in := range raw {
		labels, annotations := toLabelSet(in.Labels), toLabelSet(in.Annotations)
		if in.Resolved || len(labels) == 0 || labels.Validate() != nil || annotations.Validate() != nil {
			continue
		}
		startsAt := in.StartsAt
		if startsAt.IsZero() {
			startsAt = updatedAt
		}
		out = append(out, alert.New(model.Alert{
			Labels:       labels,
			Annotations:  annotations,
			StartsAt:     startsAt,
			EndsAt:       now.Add(grace),
			GeneratorURL: in.GeneratorURL,
		}, updatedAt, true))
	}
	return out, nil
}

func toLabelSet(m map[string]string) model.LabelSet {
	if m == nil {
		return nil
	}
	ls := make(model.LabelSet, len(m))
	for k, v := range m {
		ls[model.LabelName(k)] = model.LabelValue(v)
	}
	return ls
}
