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
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
)

const serviceAccountDir = "/var/run/secrets/kubernetes.io/serviceaccount"

// ErrNotFound is returned when the object does not exist.
var ErrNotFound = errors.New("not found")

// Resource is the kind of object that holds the state.
type Resource string

// Supported resources, named as in API paths.
const (
	Secrets    Resource = "secrets"
	ConfigMaps Resource = "configmaps"
)

// ParseResource accepts "secret(s)" and "configmap(s)".
func ParseResource(s string) (Resource, error) {
	switch strings.ToLower(s) {
	case "secret", "secrets":
		return Secrets, nil
	case "configmap", "configmaps":
		return ConfigMaps, nil
	}
	return "", fmt.Errorf("unknown resource %q: use secret or configmap", s)
}

func (r Resource) kind() string {
	if r == ConfigMaps {
		return "ConfigMap"
	}
	return "Secret"
}

// singular is the name used in log messages and RBAC hints.
func (r Resource) singular() string {
	return strings.TrimSuffix(string(r), "s")
}

// Ref names the object that holds the state.
type Ref struct {
	Resource  Resource
	Namespace string
	Name      string
}

func (r Ref) String() string {
	return fmt.Sprintf("%s/%s in namespace %s", r.Resource, r.Name, r.Namespace)
}

// object is the part of a Secret or ConfigMap that matters here. Binary
// values live in "data" for a Secret and in "binaryData" for a ConfigMap; a
// ConfigMap's "data" holds strings, which kubestate never reads or writes.
type object struct {
	APIVersion string            `json:"apiVersion"`
	Kind       string            `json:"kind"`
	Metadata   objectMeta        `json:"metadata"`
	Data       json.RawMessage   `json:"data,omitempty"`
	BinaryData map[string][]byte `json:"binaryData,omitempty"`
}

type objectMeta struct {
	Name      string `json:"name"`
	Namespace string `json:"namespace,omitempty"`
}

// Client talks to the Kubernetes API with plain HTTP, so the fork does not
// pull client-go into go.mod and stays easy to rebase.
type Client struct {
	// BaseURL is the API server URL, e.g. https://10.0.0.1:443.
	BaseURL string
	// HTTP is the client used for requests. In a pod it is replaced when
	// the cluster CA changes.
	HTTP *http.Client
	// Token returns the bearer token for each request. Projected service
	// account tokens rotate, so in-cluster it re-reads the file every time.
	Token func() (string, error)

	caFile        string
	caReloadEvery time.Duration
	mtx           sync.Mutex
	caPEM         []byte
	caChecked     time.Time
}

// NewInClusterClient builds a Client from the pod's service account.
func NewInClusterClient() (*Client, error) {
	host, port := os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT")
	if host == "" || port == "" {
		return nil, errors.New("KUBERNETES_SERVICE_HOST/KUBERNETES_SERVICE_PORT are not set: not running in a pod")
	}
	tokenFile := serviceAccountDir + "/token"
	if _, err := os.Stat(tokenFile); err != nil {
		return nil, fmt.Errorf("service account token: %w", err)
	}
	c, err := newClientWithCA("https://"+net.JoinHostPort(host, port), serviceAccountDir+"/ca.crt", time.Minute)
	if err != nil {
		return nil, err
	}
	c.Token = func() (string, error) {
		b, err := os.ReadFile(tokenFile)
		if err != nil {
			return "", err
		}
		return strings.TrimSpace(string(b)), nil
	}
	return c, nil
}

// newClientWithCA returns a client that trusts the CA in caFile and reads
// it again, at most every reloadEvery, so that a rotated cluster CA is
// picked up without a restart.
func newClientWithCA(baseURL, caFile string, reloadEvery time.Duration) (*Client, error) {
	c := &Client{BaseURL: baseURL, caFile: caFile, caReloadEvery: reloadEvery}
	pem, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("read service account CA: %w", err)
	}
	if err := c.useCA(pem); err != nil {
		return nil, err
	}
	return c, nil
}

// InClusterNamespace returns the namespace of the pod's service account.
func InClusterNamespace() (string, error) {
	b, err := os.ReadFile(serviceAccountDir + "/namespace")
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(b)), nil
}

func (c *Client) useCA(pem []byte) error {
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return errors.New("service account CA contains no certificates")
	}
	c.caPEM = pem
	c.caChecked = time.Now()
	c.HTTP = &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12},
		},
	}
	return nil
}

// httpClient returns the client to use, picking up a rotated cluster CA.
func (c *Client) httpClient() *http.Client {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	if c.caFile != "" && time.Since(c.caChecked) >= c.caReloadEvery {
		c.caChecked = time.Now()
		if pem, err := os.ReadFile(c.caFile); err == nil && !bytes.Equal(pem, c.caPEM) {
			_ = c.useCA(pem) // on a broken file keep the old client
		}
	}
	return c.HTTP
}

// APIError is a non-2xx response from the API server.
type APIError struct {
	StatusCode int
	Body       string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("kubernetes API: status %d: %s", e.StatusCode, e.Body)
}

// IsTooLarge reports whether the API server refused an object for its size.
func IsTooLarge(err error) bool {
	var ae *APIError
	if !errors.As(err, &ae) {
		return false
	}
	if ae.StatusCode == http.StatusRequestEntityTooLarge {
		return true
	}
	return ae.StatusCode == http.StatusUnprocessableEntity && strings.Contains(strings.ToLower(ae.Body), "too long")
}

func (c *Client) url(ref Ref) string {
	return fmt.Sprintf("%s/api/v1/namespaces/%s/%s/%s",
		c.BaseURL, url.PathEscape(ref.Namespace), ref.Resource, url.PathEscape(ref.Name))
}

// Get returns the binary values of the object: "data" of a Secret,
// "binaryData" of a ConfigMap. It returns ErrNotFound if the object does not
// exist.
func (c *Client) Get(ctx context.Context, ref Ref) (map[string][]byte, error) {
	var o object
	err := c.do(ctx, http.MethodGet, c.url(ref), "", nil, &o)
	var ae *APIError
	if errors.As(err, &ae) && ae.StatusCode == http.StatusNotFound {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if ref.Resource == ConfigMaps {
		return o.BinaryData, nil
	}
	var data map[string][]byte
	if len(o.Data) > 0 {
		if err := json.Unmarshal(o.Data, &data); err != nil {
			return nil, fmt.Errorf("decode secret data: %w", err)
		}
	}
	return data, nil
}

// Apply sends data as a server-side apply under fieldManager. Only the keys
// in data are claimed: keys owned by other managers are left alone, and keys
// this manager wrote before but left out now are removed. If the object does
// not exist, the API server creates it, which needs the create permission.
func (c *Client) Apply(ctx context.Context, ref Ref, data map[string][]byte, fieldManager string) error {
	o := object{
		APIVersion: "v1",
		Kind:       ref.Resource.kind(),
		Metadata:   objectMeta{Name: ref.Name, Namespace: ref.Namespace},
	}
	if ref.Resource == ConfigMaps {
		o.BinaryData = data
	} else {
		raw, err := json.Marshal(data)
		if err != nil {
			return err
		}
		o.Data = raw
	}
	body, err := json.Marshal(o)
	if err != nil {
		return err
	}
	u := c.url(ref) + "?fieldManager=" + url.QueryEscape(fieldManager) + "&force=true"
	return c.do(ctx, http.MethodPatch, u, "application/apply-patch+yaml", body, nil)
}

func (c *Client) do(ctx context.Context, method, u, contentType string, body []byte, out any) error {
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, rd)
	if err != nil {
		return err
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	req.Header.Set("Accept", "application/json")
	if c.Token != nil {
		tok, err := c.Token()
		if err != nil {
			return fmt.Errorf("read token: %w", err)
		}
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		msg := string(data)
		if len(msg) > 512 {
			msg = msg[:512]
		}
		return &APIError{StatusCode: resp.StatusCode, Body: msg}
	}
	if out != nil {
		return json.Unmarshal(data, out)
	}
	return nil
}
