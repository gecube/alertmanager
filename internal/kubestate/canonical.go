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
	"errors"
	"io"
	"sort"

	"google.golang.org/protobuf/encoding/protodelim"
	"google.golang.org/protobuf/proto"

	pbnflog "github.com/prometheus/alertmanager/nflog/nflogpb"
	pbsilence "github.com/prometheus/alertmanager/silence/silencepb"
)

// The nflog and silence MarshalBinary output walks a Go map and the messages
// contain proto maps, so two snapshots of the same state differ byte for byte.
// Canonical forms let the persister skip writes when nothing changed.

// CanonicalNflog re-encodes an nflog snapshot deterministically.
func CanonicalNflog(b []byte) ([]byte, error) {
	return canonical(b, func() proto.Message { return &pbnflog.MeshEntry{} })
}

// CanonicalSilences re-encodes a silences snapshot deterministically.
func CanonicalSilences(b []byte) ([]byte, error) {
	return canonical(b, func() proto.Message { return &pbsilence.MeshSilence{} })
}

func canonical(b []byte, newMsg func() proto.Message) ([]byte, error) {
	det := proto.MarshalOptions{Deterministic: true}
	r := bufio.NewReader(bytes.NewReader(b))
	var msgs [][]byte
	for {
		m := newMsg()
		err := protodelim.UnmarshalFrom(r, m)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		enc, err := det.Marshal(m)
		if err != nil {
			return nil, err
		}
		msgs = append(msgs, enc)
	}
	sort.Slice(msgs, func(i, j int) bool { return bytes.Compare(msgs[i], msgs[j]) < 0 })

	var out bytes.Buffer
	for _, enc := range msgs {
		m := newMsg()
		if err := proto.Unmarshal(enc, m); err != nil {
			return nil, err
		}
		if _, err := (protodelim.MarshalOptions{MarshalOptions: det}).MarshalTo(&out, m); err != nil {
			return nil, err
		}
	}
	return out.Bytes(), nil
}
