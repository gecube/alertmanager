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

// Package kubestatetest is a fake of the two Kubernetes API calls kubestate
// makes on Secrets and ConfigMaps: get, and server-side apply. It models
// what matters to kubestate: per-key ownership by field manager, the create
// permission, and the 1MiB size limit. The same behaviour is checked against
// a real API server by test/kubestate/kind.
package kubestatetest

import (
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/alertmanager/internal/kubestate"
)

// MaxObjectBytes is the API server's limit on the data of a Secret or
// ConfigMap.
const MaxObjectBytes = 1 << 20

// Object is a stored Secret or ConfigMap.
type Object struct {
	Resource  kubestate.Resource
	Namespace string
	Name      string
	// Strings is a ConfigMap's "data".
	Strings map[string]string
	// Binary is a ConfigMap's "binaryData" or a Secret's "data".
	Binary map[string][]byte
}

func (o Object) clone() Object {
	o.Strings = maps.Clone(o.Strings)
	o.Binary = maps.Clone(o.Binary)
	if o.Binary == nil {
		o.Binary = map[string][]byte{}
	}
	return o
}

type stored struct {
	obj   Object
	owner map[string]string // Binary key -> field manager
}

// API is the fake. The zero value is not usable; call NewServer.
type API struct {
	mtx         sync.Mutex
	objects     map[string]*stored // resource/namespace/name
	allowCreate bool
	failStatus  int
	delay       time.Duration
	applies     int
}

// NewServer starts a fake API that allows creating objects.
func NewServer() (*API, *httptest.Server) {
	f := &API{objects: map[string]*stored{}, allowCreate: true}
	return f, httptest.NewServer(f)
}

func objectKey(r kubestate.Resource, namespace, name string) string {
	return string(r) + "/" + namespace + "/" + name
}

// SetAllowCreate controls whether an apply may create a missing object (the
// RBAC create verb).
func (f *API) SetAllowCreate(on bool) {
	f.mtx.Lock()
	defer f.mtx.Unlock()
	f.allowCreate = on
}

// SetFailStatus makes every request fail with status; 0 turns it off.
func (f *API) SetFailStatus(status int) {
	f.mtx.Lock()
	defer f.mtx.Unlock()
	f.failStatus = status
}

// SetDelay delays every response.
func (f *API) SetDelay(d time.Duration) {
	f.mtx.Lock()
	defer f.mtx.Unlock()
	f.delay = d
}

// Put stores an object as if someone else created it.
func (f *API) Put(o Object) {
	f.mtx.Lock()
	defer f.mtx.Unlock()
	s := &stored{obj: o.clone(), owner: map[string]string{}}
	for k := range o.Binary {
		s.owner[k] = "someone-else"
	}
	f.objects[objectKey(o.Resource, o.Namespace, o.Name)] = s
}

// Get returns a copy of an object.
func (f *API) Get(r kubestate.Resource, namespace, name string) (Object, bool) {
	f.mtx.Lock()
	defer f.mtx.Unlock()
	s, ok := f.objects[objectKey(r, namespace, name)]
	if !ok {
		return Object{}, false
	}
	return s.obj.clone(), true
}

// Delete removes an object.
func (f *API) Delete(r kubestate.Resource, namespace, name string) {
	f.mtx.Lock()
	defer f.mtx.Unlock()
	delete(f.objects, objectKey(r, namespace, name))
}

// Mutate changes a stored object in place.
func (f *API) Mutate(r kubestate.Resource, namespace, name string, fn func(*Object)) {
	f.mtx.Lock()
	defer f.mtx.Unlock()
	if s, ok := f.objects[objectKey(r, namespace, name)]; ok {
		fn(&s.obj)
	}
}

// ApplyCount returns how many applies were accepted.
func (f *API) ApplyCount() int {
	f.mtx.Lock()
	defer f.mtx.Unlock()
	return f.applies
}

func status(w http.ResponseWriter, code int, reason, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"kind": "Status", "apiVersion": "v1", "status": "Failure",
		"reason": reason, "message": msg, "code": code,
	})
}

type wire struct {
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
	Metadata   struct {
		Name      string `json:"name"`
		Namespace string `json:"namespace,omitempty"`
	} `json:"metadata"`
	Data       json.RawMessage   `json:"data,omitempty"`
	BinaryData map[string][]byte `json:"binaryData,omitempty"`
}

func encode(o Object) map[string]any {
	out := map[string]any{
		"apiVersion": "v1",
		"metadata":   map[string]string{"name": o.Name, "namespace": o.Namespace},
	}
	if o.Resource == kubestate.ConfigMaps {
		out["kind"] = "ConfigMap"
		out["data"] = o.Strings
		out["binaryData"] = o.Binary
	} else {
		out["kind"] = "Secret"
		out["type"] = "Opaque"
		out["data"] = o.Binary
	}
	return out
}

// ServeHTTP implements http.Handler.
func (f *API) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Read the body first: the server only notices a client that went away
	// (and cancels the request context) once the body has been consumed.
	body, _ := io.ReadAll(r.Body)
	f.mtx.Lock()
	delay := f.delay
	f.mtx.Unlock()
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-r.Context().Done():
			return
		}
	}

	f.mtx.Lock()
	defer f.mtx.Unlock()
	if f.failStatus != 0 {
		status(w, f.failStatus, "InjectedFailure", "injected failure")
		return
	}
	// /api/v1/namespaces/{ns}/{secrets|configmaps}/{name}
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(parts) != 6 || parts[0] != "api" || parts[1] != "v1" || parts[2] != "namespaces" {
		status(w, http.StatusNotFound, "NotFound", "unsupported path "+r.URL.Path)
		return
	}
	res := kubestate.Resource(parts[4])
	if res != kubestate.Secrets && res != kubestate.ConfigMaps {
		status(w, http.StatusNotFound, "NotFound", "unsupported resource "+parts[4])
		return
	}
	ns, name := parts[3], parts[5]
	k := objectKey(res, ns, name)

	switch r.Method {
	case http.MethodGet:
		s, ok := f.objects[k]
		if !ok {
			status(w, http.StatusNotFound, "NotFound", fmt.Sprintf("%s %q not found", res, name))
			return
		}
		_ = json.NewEncoder(w).Encode(encode(s.obj))

	case http.MethodPatch:
		f.apply(w, r, body, res, ns, name)

	default:
		status(w, http.StatusMethodNotAllowed, "MethodNotAllowed", r.Method)
	}
}

func (f *API) apply(w http.ResponseWriter, r *http.Request, body []byte, res kubestate.Resource, ns, name string) {
	manager := r.URL.Query().Get("fieldManager")
	if r.Header.Get("Content-Type") != "application/apply-patch+yaml" || manager == "" || r.URL.Query().Get("force") != "true" {
		status(w, http.StatusBadRequest, "BadRequest", "not a forced server-side apply")
		return
	}
	var in wire
	if err := json.Unmarshal(body, &in); err != nil {
		status(w, http.StatusBadRequest, "BadRequest", err.Error())
		return
	}
	if in.Metadata.Name != name || (in.Metadata.Namespace != "" && in.Metadata.Namespace != ns) {
		status(w, http.StatusBadRequest, "BadRequest", "name or namespace does not match the URL")
		return
	}
	applied := in.BinaryData
	switch {
	case res == kubestate.Secrets && (in.Kind != "Secret" || in.BinaryData != nil):
		status(w, http.StatusBadRequest, "BadRequest", "expected a Secret without binaryData")
		return
	case res == kubestate.Secrets && len(in.Data) > 0:
		if err := json.Unmarshal(in.Data, &applied); err != nil {
			status(w, http.StatusBadRequest, "BadRequest", "secret data must be base64: "+err.Error())
			return
		}
	case res == kubestate.ConfigMaps && in.Kind != "ConfigMap":
		status(w, http.StatusBadRequest, "BadRequest", "kind does not match the URL")
		return
	}

	k := objectKey(res, ns, name)
	s, ok := f.objects[k]
	if !ok {
		if !f.allowCreate {
			status(w, http.StatusForbidden, "Forbidden", fmt.Sprintf(`%s %q is forbidden: User cannot create resource %q`, res, name, res))
			return
		}
		s = &stored{obj: Object{Resource: res, Namespace: ns, Name: name}.clone(), owner: map[string]string{}}
	}
	next := s.obj.clone()
	owner := maps.Clone(s.owner)
	// Keys this manager owned and left out are removed.
	for key, m := range owner {
		if m == manager {
			if _, keep := applied[key]; !keep {
				delete(next.Binary, key)
				delete(owner, key)
			}
		}
	}
	// force=true: applied keys become this manager's.
	for key, v := range applied {
		next.Binary[key] = v
		owner[key] = manager
	}
	size := 0
	for _, v := range next.Strings {
		size += len(v)
	}
	for _, v := range next.Binary {
		size += len(v)
	}
	if size > MaxObjectBytes {
		status(w, http.StatusUnprocessableEntity, "Invalid",
			fmt.Sprintf(`%s %q is invalid: []: Too long: must have at most %d bytes`, res, name, MaxObjectBytes))
		return
	}
	s.obj, s.owner = next, owner
	f.objects[k] = s
	f.applies++
	_ = json.NewEncoder(w).Encode(encode(s.obj))
}
