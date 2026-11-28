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
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/prometheus/alertmanager/alert"
)

// Merger is implemented by *nflog.Log and *silence.Silences.
type Merger interface {
	Merge(b []byte) error
}

// MergeAll merges key from every replica snapshot into m, one entry at a
// time. Merge gossips every entry it accepts together with the whole input,
// so feeding it single entries keeps restore from flooding the gossip queue.
// It returns the number of entries passed to m.
func MergeAll(states []ReplicaState, key string, m Merger) (int, error) {
	n := 0
	var errs []error
	for _, st := range states {
		b, ok := st.Data[key]
		if !ok || len(b) == 0 {
			continue
		}
		recs, err := splitDelimited(b)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s/%s: %w", st.Replica, key, err))
			continue
		}
		for _, r := range recs {
			if err := m.Merge(r); err != nil {
				errs = append(errs, fmt.Errorf("%s/%s: %w", st.Replica, key, err))
				continue
			}
			n++
		}
	}
	return n, errors.Join(errs...)
}

// RestoreAlerts decodes the alerts of the freshest snapshot.
//
// Only that one snapshot is used. Alerts must match the notification log
// they were written with: an alert taken from an older snapshot may already
// be resolved and notified, and restoring it as firing would notify it again.
// If the freshest snapshot has no alerts (they did not fit) or is older than
// maxAge (when maxAge is set), none are restored.
func RestoreAlerts(states []ReplicaState, now time.Time, grace, maxAge time.Duration) ([]*alert.Alert, string, error) {
	if len(states) == 0 {
		return nil, "", nil
	}
	st := states[0] // freshest first, see Load
	b, ok := st.Data[KeyAlerts]
	if !ok || (maxAge > 0 && now.Sub(st.SavedAt) > maxAge) {
		return nil, st.Replica, nil
	}
	updatedAt := st.SavedAt
	if updatedAt.IsZero() || updatedAt.After(now) {
		updatedAt = now
	}
	as, err := DecodeAlerts(b, now, grace, updatedAt)
	return as, st.Replica, err
}

// splitDelimited splits a varint size-delimited stream into records that
// keep their length prefix, which is the format Merge expects.
func splitDelimited(b []byte) ([][]byte, error) {
	r := bufio.NewReader(bytes.NewReader(b))
	var out [][]byte
	for {
		size, err := binary.ReadUvarint(r)
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		if size > uint64(len(b)) {
			return nil, fmt.Errorf("record size %d exceeds snapshot size %d", size, len(b))
		}
		rec := make([]byte, binary.MaxVarintLen64+int(size))
		n := binary.PutUvarint(rec, size)
		if _, err := io.ReadFull(r, rec[n:n+int(size)]); err != nil {
			return nil, err
		}
		out = append(out, rec[:n+int(size)])
	}
}
