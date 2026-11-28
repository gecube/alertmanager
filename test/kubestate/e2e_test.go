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

//go:build kubestate_e2e

// Package kubestate holds end-to-end tests for --state.kubernetes.*: real
// Alertmanager processes in a gossip cluster, a fake Kubernetes API, a
// webhook receiver and a sender that behaves like Prometheus or vmalert.
// Replicas are killed with SIGKILL and come back on empty storage, as pods
// on emptyDir would.
//
//	go test -tags kubestate_e2e -v ./test/kubestate/
//
// The binary is built from this tree unless AM_BINARY points at one.
package kubestate

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/prometheus/alertmanager/internal/kubestate"
	"github.com/prometheus/alertmanager/internal/kubestate/kubestatetest"
)

// amBinary is $AM_BINARY, or a binary built from this tree for the run.
// Building it here keeps the test from passing against a stale build.
var amBinary string

func TestMain(m *testing.M) {
	amBinary = os.Getenv("AM_BINARY")
	if amBinary != "" {
		os.Exit(m.Run())
	}
	dir, err := os.MkdirTemp("", "kubestate-e2e-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	amBinary = filepath.Join(dir, "alertmanager")
	build := exec.Command("go", "build", "-o", amBinary, "github.com/prometheus/alertmanager/cmd/alertmanager")
	build.Stdout, build.Stderr = os.Stderr, os.Stderr
	if err := build.Run(); err != nil {
		fmt.Fprintln(os.Stderr, "building alertmanager:", err)
		os.Exit(1)
	}
	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

const (
	namespace    = "monitoring"
	objectName   = "am-state"
	restoreGrace = 6 * time.Second
)

type notification struct {
	Status string `json:"status"`
	Alerts []struct {
		Status string            `json:"status"`
		Labels map[string]string `json:"labels"`
	} `json:"alerts"`
}

type webhook struct {
	mtx   sync.Mutex
	notes []notification
}

func (w *webhook) ServeHTTP(rw http.ResponseWriter, r *http.Request) {
	var n notification
	if err := json.NewDecoder(r.Body).Decode(&n); err != nil {
		http.Error(rw, err.Error(), http.StatusBadRequest)
		return
	}
	w.mtx.Lock()
	w.notes = append(w.notes, n)
	w.mtx.Unlock()
}

// count returns notifications with the given status that mention alertname.
func (w *webhook) count(status, alertname string) int {
	w.mtx.Lock()
	defer w.mtx.Unlock()
	c := 0
	for _, n := range w.notes {
		if n.Status != status {
			continue
		}
		for _, a := range n.Alerts {
			if a.Labels["alertname"] == alertname {
				c++
				break
			}
		}
	}
	return c
}

// sender re-posts firing alerts every 500ms with EndsAt a few intervals
// ahead, like Prometheus and vmalert do. A forgotten alert is simply no
// longer sent, as if it resolved while nobody was listening.
type sender struct {
	mtx     sync.Mutex
	firing  map[string]time.Time // alertname -> startsAt
	urls    []string
	targets []string
	stop    chan struct{}
}

func newSender(urls []string) *sender {
	s := &sender{firing: map[string]time.Time{}, urls: urls, stop: make(chan struct{})}
	go s.loop()
	return s
}

func (s *sender) fire(name string) {
	s.mtx.Lock()
	defer s.mtx.Unlock()
	if _, ok := s.firing[name]; !ok {
		s.firing[name] = time.Now().UTC()
	}
}

// only restricts sending to the given replicas (all when empty), like a
// sender that cannot reach a replica yet.
func (s *sender) only(urls ...string) {
	s.mtx.Lock()
	defer s.mtx.Unlock()
	s.targets = urls
}

func (s *sender) forget(name string) {
	s.mtx.Lock()
	defer s.mtx.Unlock()
	delete(s.firing, name)
}

func (s *sender) loop() {
	t := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-t.C:
		}
		s.mtx.Lock()
		var body []map[string]any
		for name, startsAt := range s.firing {
			body = append(body, map[string]any{
				"labels":      map[string]string{"alertname": name},
				"annotations": map[string]string{"summary": name + " is broken"},
				"startsAt":    startsAt.Format(time.RFC3339Nano),
				"endsAt":      time.Now().UTC().Add(2 * time.Second).Format(time.RFC3339Nano),
			})
		}
		targets := s.urls
		if len(s.targets) > 0 {
			targets = s.targets
		}
		s.mtx.Unlock()
		if len(body) == 0 {
			continue
		}
		b, _ := json.Marshal(body)
		for _, u := range targets {
			resp, err := http.Post(u+"/api/v2/alerts", "application/json", bytes.NewReader(b))
			if err == nil {
				resp.Body.Close()
			}
		}
	}
}

type replica struct {
	name        string
	web         int
	cluster     int // 0: HA disabled
	peerCluster int
	args        []string
	cmd         *exec.Cmd
	logPath     string
	binary      string
	dataRoot    string
	cfgPath     string
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func (r *replica) url() string { return fmt.Sprintf("http://127.0.0.1:%d", r.web) }

func (r *replica) start(t *testing.T) {
	t.Helper()
	// Fresh storage on every start: the volume is gone, like an emptyDir.
	dir, err := os.MkdirTemp(r.dataRoot, r.name+"-")
	require.NoError(t, err)
	args := []string{
		"--config.file=" + r.cfgPath,
		"--storage.path=" + dir,
		fmt.Sprintf("--web.listen-address=127.0.0.1:%d", r.web),
		"--data.maintenance-interval=1h",
	}
	if r.cluster == 0 {
		args = append(args, "--cluster.listen-address=")
	} else {
		args = append(args,
			fmt.Sprintf("--cluster.listen-address=127.0.0.1:%d", r.cluster),
			fmt.Sprintf("--cluster.advertise-address=127.0.0.1:%d", r.cluster),
			fmt.Sprintf("--cluster.peer=127.0.0.1:%d", r.peerCluster),
			"--cluster.peer-name="+r.name,
			"--cluster.peer-timeout=1s",
			"--cluster.gossip-interval=100ms",
			"--cluster.pushpull-interval=1s",
			"--cluster.settle-timeout=1s",
		)
	}
	args = overrideArgs(args, r.args)
	logf, err := os.OpenFile(r.logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	require.NoError(t, err)
	fmt.Fprintf(logf, "\n===== start %s =====\n", time.Now().Format(time.RFC3339Nano))
	r.cmd = exec.Command(r.binary, args...)
	r.cmd.Stdout, r.cmd.Stderr = logf, logf
	require.NoError(t, r.cmd.Start())
	require.Eventually(t, func() bool {
		resp, err := http.Get(r.url() + "/-/ready")
		if err != nil {
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 20*time.Second, 100*time.Millisecond, "%s did not become ready", r.name)
}

// kill sends SIGKILL: no shutdown snapshot, like a lost node.
func (r *replica) kill() {
	if r.cmd != nil && r.cmd.Process != nil {
		_ = r.cmd.Process.Kill()
		_ = r.cmd.Wait()
		r.cmd = nil
	}
}

// stop sends SIGTERM, like a pod being deleted.
func (r *replica) stop(t *testing.T) {
	t.Helper()
	if r.cmd == nil || r.cmd.Process == nil {
		return
	}
	require.NoError(t, r.cmd.Process.Signal(syscall.SIGTERM))
	done := make(chan struct{})
	go func() { _ = r.cmd.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Errorf("%s did not stop within 15s of SIGTERM", r.name)
		r.kill()
	}
	r.cmd = nil
}

func (r *replica) logContains(s string) bool {
	b, _ := os.ReadFile(r.logPath)
	return strings.Contains(string(b), s)
}

func activeSilences(t *testing.T, url string) []string {
	t.Helper()
	resp, err := http.Get(url + "/api/v2/silences")
	require.NoError(t, err)
	defer resp.Body.Close()
	var sils []struct {
		Status struct {
			State string `json:"state"`
		} `json:"status"`
		Comment string `json:"comment"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&sils))
	out := []string{}
	for _, s := range sils {
		if s.Status.State == "active" {
			out = append(out, s.Comment)
		}
	}
	return out
}

func createSilence(t *testing.T, url, alertname, comment string) {
	t.Helper()
	b, _ := json.Marshal(map[string]any{
		"matchers":  []map[string]any{{"name": "alertname", "value": alertname, "isRegex": false, "isEqual": true}},
		"startsAt":  time.Now().UTC().Format(time.RFC3339Nano),
		"endsAt":    time.Now().UTC().Add(time.Hour).Format(time.RFC3339Nano),
		"createdBy": "e2e",
		"comment":   comment,
	})
	resp, err := http.Post(url+"/api/v2/silences", "application/json", bytes.NewReader(b))
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
}

type options struct {
	kubestate bool
	// noAPIURL leaves out --state.kubernetes.api-url, so the feature looks
	// for an in-cluster API that is not there.
	noAPIURL  bool
	replicas  int // 1 runs without HA
	extraArgs []string
	before    func(*kubestatetest.API)
}

type cluster struct {
	reps   []*replica
	hook   *webhook
	sender *sender
	api    *kubestatetest.API
}

func setup(t *testing.T, o options) *cluster {
	t.Helper()
	binary := amBinary
	if o.replicas == 0 {
		o.replicas = 2
	}
	api, apiSrv := kubestatetest.NewServer()
	t.Cleanup(apiSrv.Close)
	hook := &webhook{}
	hookSrv := httptest.NewServer(hook)
	t.Cleanup(hookSrv.Close)

	tmp := t.TempDir()
	cfgPath := filepath.Join(tmp, "alertmanager.yml")
	require.NoError(t, os.WriteFile(cfgPath, fmt.Appendf(nil, `route:
  receiver: hook
  group_by: [alertname]
  group_wait: 1s
  group_interval: 2s
  repeat_interval: 1h
receivers:
- name: hook
  webhook_configs:
  - url: %s
    send_resolved: true
`, hookSrv.URL), 0o644))

	c := &cluster{hook: hook, api: api}
	ports := make([]int, o.replicas)
	if o.replicas > 1 {
		for i := range ports {
			ports[i] = freePort(t)
		}
	}
	for i := range o.replicas {
		name := fmt.Sprintf("am-%d", i)
		var args []string
		if o.kubestate {
			args = append(args,
				"--state.kubernetes.enabled",
				"--state.kubernetes.replica="+name,
				"--state.kubernetes.flush-delay=200ms",
				"--state.kubernetes.check-interval=1s",
				"--state.kubernetes.restore-grace="+restoreGrace.String(),
			)
			if !o.noAPIURL {
				args = append(args, "--state.kubernetes.api-url="+apiSrv.URL, "--state.kubernetes.namespace="+namespace)
			}
		}
		args = overrideArgs(args, o.extraArgs)
		r := &replica{
			name: name, web: freePort(t), args: args,
			logPath: filepath.Join(tmp, name+".log"), binary: binary, dataRoot: tmp, cfgPath: cfgPath,
		}
		if o.replicas > 1 {
			r.cluster, r.peerCluster = ports[i], ports[(i+1)%o.replicas]
		}
		c.reps = append(c.reps, r)
	}
	t.Cleanup(func() {
		c.killAll()
		if t.Failed() {
			for _, r := range c.reps {
				b, _ := os.ReadFile(r.logPath)
				lines := strings.Split(string(b), "\n")
				if len(lines) > 80 {
					lines = lines[len(lines)-80:]
				}
				t.Logf("---- %s log tail ----\n%s", r.name, strings.Join(lines, "\n"))
			}
		}
	})
	if o.before != nil {
		o.before(api)
	}
	c.startAll(t)
	urls := make([]string, 0, len(c.reps))
	for _, r := range c.reps {
		urls = append(urls, r.url())
	}
	c.sender = newSender(urls)
	t.Cleanup(func() { close(c.sender.stop) })
	return c
}

// overrideArgs appends extra flags, replacing defaults of the same name
// (kingpin refuses repeated flags).
func overrideArgs(args, extra []string) []string {
	name := func(a string) string { n, _, _ := strings.Cut(a, "="); return n }
	out := make([]string, 0, len(args)+len(extra))
	for _, a := range args {
		replaced := false
		for _, e := range extra {
			if name(e) == name(a) {
				replaced = true
			}
		}
		if !replaced {
			out = append(out, a)
		}
	}
	return append(out, extra...)
}

func (c *cluster) startAll(t *testing.T) {
	t.Helper()
	for _, r := range c.reps {
		r.start(t)
	}
}

func (c *cluster) killAll() {
	for _, r := range c.reps {
		r.kill()
	}
}

// restartAll kills every replica at once and brings them back empty.
func (c *cluster) restartAll(t *testing.T, beforeStart func()) {
	t.Helper()
	time.Sleep(time.Second) // let the last change reach the store
	c.killAll()
	if beforeStart != nil {
		beforeStart()
	}
	c.startAll(t)
}

func (c *cluster) waitFiring(t *testing.T, alertname string, n int) {
	t.Helper()
	require.Eventually(t, func() bool { return c.hook.count("firing", alertname) >= n }, 20*time.Second, 100*time.Millisecond,
		"waiting for %d firing notification(s) for %s", n, alertname)
}

func (c *cluster) keys(t *testing.T) []string {
	t.Helper()
	return c.keysOf(t, kubestate.Secrets)
}

func (c *cluster) keysOf(t *testing.T, res kubestate.Resource) []string {
	t.Helper()
	o, ok := c.api.Get(res, namespace, objectName)
	if !ok {
		return nil
	}
	var out []string
	for k := range o.Binary {
		out = append(out, strings.TrimPrefix(k, namespace+"."))
	}
	return out
}

// runScenario is the main story: double restarts with an alert firing, an
// alert resolving during a long outage, and a silence.
func runScenario(t *testing.T, withKubeState bool) {
	c := setup(t, options{kubestate: withKubeState})

	// 1. One alert fires and the pair notifies once.
	c.sender.fire("A")
	c.waitFiring(t, "A", 1)
	time.Sleep(3 * time.Second)
	require.Equal(t, 1, c.hook.count("firing", "A"), "HA pair must notify once")

	createSilence(t, c.reps[0].url(), "B", "maintenance")

	// 2. Every replica dies while A keeps firing.
	c.restartAll(t, nil)
	time.Sleep(restoreGrace + 4*time.Second)
	firingAfterRestart := c.hook.count("firing", "A")
	silences := activeSilences(t, c.reps[1].url())

	// 3. Every replica dies and A resolves while they are down, for longer
	// than the sender keeps re-sending the resolved alert.
	c.restartAll(t, func() { c.sender.forget("A") })
	deadline := time.Now().Add(restoreGrace + 10*time.Second)
	for time.Now().Before(deadline) && c.hook.count("resolved", "A") == 0 {
		time.Sleep(200 * time.Millisecond)
	}
	time.Sleep(3 * time.Second)
	resolvedCount := c.hook.count("resolved", "A")

	// 4. Another double restart after the resolve: nothing is sent again
	// and the resolved alert does not come back as firing.
	c.restartAll(t, nil)
	time.Sleep(restoreGrace + 4*time.Second)
	resolvedAfterSecondRestart := c.hook.count("resolved", "A")
	firingAfterSecondRestart := c.hook.count("firing", "A")

	// 5. The silence still mutes B.
	c.sender.fire("B")
	time.Sleep(5 * time.Second)
	bNotified := c.hook.count("firing", "B")

	t.Logf("kubestate=%v firing(A) after restart=%d silences=%v resolved(A)=%d firing(B)=%d keys=%v",
		withKubeState, firingAfterRestart, silences, resolvedCount, bNotified, c.keys(t))

	if withKubeState {
		require.Equal(t, 1, firingAfterRestart, "no duplicate firing after every replica restarts")
		require.Equal(t, []string{"maintenance"}, silences, "the silence survives")
		require.Equal(t, 1, resolvedCount, "resolved arrives once after a long outage")
		require.Equal(t, 1, resolvedAfterSecondRestart, "no repeated resolved after another restart")
		require.Equal(t, 1, firingAfterSecondRestart, "a resolved alert does not come back as firing")
		require.Zero(t, bNotified, "the restored silence mutes B")
		require.ElementsMatch(t, []string{
			"am-0.meta", "am-0.silences", "am-0.nflog", "am-0.alerts",
			"am-1.meta", "am-1.silences", "am-1.nflog", "am-1.alerts",
		}, c.keys(t), "one Secret, each replica owns its keys")
	} else {
		// Upstream behaviour on empty storage, for comparison.
		require.Equal(t, 2, firingAfterRestart, "upstream re-sends firing")
		require.Empty(t, silences, "upstream loses the silence")
		require.Zero(t, resolvedCount, "upstream never sends resolved")
		require.Equal(t, 1, bNotified, "upstream notifies B")
	}
}

func TestKubeState(t *testing.T) { runScenario(t, true) }

func TestUpstreamBaseline(t *testing.T) { runScenario(t, false) }

// A rolling restart, one replica at a time, must not notify again either.
func TestKubeStateRollingRestart(t *testing.T) {
	c := setup(t, options{kubestate: true})
	c.sender.fire("A")
	c.waitFiring(t, "A", 1)
	createSilence(t, c.reps[1].url(), "B", "rolling")
	time.Sleep(time.Second)
	for _, r := range c.reps {
		r.kill()
		r.start(t)
		time.Sleep(3 * time.Second)
	}
	time.Sleep(restoreGrace)
	require.Equal(t, 1, c.hook.count("firing", "A"))
	require.Equal(t, []string{"rolling"}, activeSilences(t, c.reps[0].url()))
}

// On SIGTERM the last write happens even if the batch window has not
// passed yet.
func TestKubeStateGracefulShutdownWrites(t *testing.T) {
	c := setup(t, options{kubestate: true, extraArgs: []string{
		"--state.kubernetes.flush-delay=1h", "--state.kubernetes.check-interval=1h",
	}})
	createSilence(t, c.reps[0].url(), "B", "written on shutdown")
	time.Sleep(time.Second) // gossip to the other replica
	require.Empty(t, c.keys(t), "nothing written before shutdown")
	for _, r := range c.reps {
		r.stop(t)
	}
	require.Contains(t, c.keys(t), "am-0.silences")
	c.startAll(t)
	require.Equal(t, []string{"written on shutdown"}, activeSilences(t, c.reps[1].url()))
}

// With RBAC limited to get and patch, a Secret created in advance works.
func TestKubeStatePrecreatedSecretWithoutCreate(t *testing.T) {
	c := setup(t, options{kubestate: true, before: func(api *kubestatetest.API) {
		api.SetAllowCreate(false)
		api.Put(kubestatetest.Object{
			Resource: kubestate.Secrets, Namespace: namespace, Name: objectName,
			Binary: map[string][]byte{"owner": []byte("platform team")},
		})
	}})
	createSilence(t, c.reps[0].url(), "B", "precreated")
	c.restartAll(t, nil)
	require.Equal(t, []string{"precreated"}, activeSilences(t, c.reps[0].url()))
	o, _ := c.api.Get(kubestate.Secrets, namespace, objectName)
	require.Equal(t, []byte("platform team"), o.Binary["owner"], "data written by others is kept")
}

// The same with a ConfigMap instead of a Secret.
func TestKubeStateConfigMap(t *testing.T) {
	c := setup(t, options{kubestate: true, extraArgs: []string{"--state.kubernetes.resource=configmap"}, before: func(api *kubestatetest.API) {
		api.SetAllowCreate(false)
		api.Put(kubestatetest.Object{
			Resource: kubestate.ConfigMaps, Namespace: namespace, Name: objectName,
			Strings: map[string]string{"owner": "platform team"},
		})
	}})
	c.sender.fire("A")
	c.waitFiring(t, "A", 1)
	createSilence(t, c.reps[0].url(), "B", "in a configmap")
	c.restartAll(t, nil)
	time.Sleep(restoreGrace + 3*time.Second)
	require.Equal(t, 1, c.hook.count("firing", "A"))
	require.Equal(t, []string{"in a configmap"}, activeSilences(t, c.reps[1].url()))
	require.Len(t, c.keysOf(t, kubestate.ConfigMaps), 8)
	require.Empty(t, c.keys(t), "no Secret was created")
	o, _ := c.api.Get(kubestate.ConfigMaps, namespace, objectName)
	require.Equal(t, "platform team", o.Strings["owner"])
}

// Without the object and without create, nothing is stored, and
// Alertmanager works as upstream does.
func TestKubeStateForbiddenStillDelivers(t *testing.T) {
	c := setup(t, options{kubestate: true, before: func(api *kubestatetest.API) { api.SetAllowCreate(false) }})
	c.sender.fire("C")
	c.waitFiring(t, "C", 1)
	require.Empty(t, c.keys(t))
	require.Eventually(t, func() bool { return c.reps[0].logContains("RBAC: the service account needs get and patch") }, 10*time.Second, 200*time.Millisecond)
}

// The API server is down on start and comes back later.
func TestKubeStateAPIDown(t *testing.T) {
	c := setup(t, options{kubestate: true, before: func(api *kubestatetest.API) { api.SetFailStatus(http.StatusServiceUnavailable) }})
	c.sender.fire("C")
	c.waitFiring(t, "C", 1)
	c.api.SetFailStatus(0)
	require.Eventually(t, func() bool { return len(c.keys(t)) == 8 }, 10*time.Second, 100*time.Millisecond,
		"state is written once the API is back")
}

// The API server hangs: start-up waits at most the load timeout.
func TestKubeStateAPIHangs(t *testing.T) {
	start := time.Now()
	c := setup(t, options{kubestate: true, extraArgs: []string{"--state.kubernetes.load-timeout=1s"}, before: func(api *kubestatetest.API) {
		api.SetDelay(time.Minute)
	}})
	require.Less(t, time.Since(start), 15*time.Second)
	c.api.SetDelay(0)
	c.sender.fire("C")
	c.waitFiring(t, "C", 1)
}

// Enabled outside a cluster without an API URL: the feature turns itself
// off and Alertmanager runs.
func TestKubeStateMisconfiguredStillStarts(t *testing.T) {
	c := setup(t, options{kubestate: true, noAPIURL: true})
	c.sender.fire("C")
	c.waitFiring(t, "C", 1)
	require.True(t, c.reps[0].logContains("state storage disabled"))
}

// Garbage in the object is skipped and then overwritten.
func TestKubeStateCorruptState(t *testing.T) {
	c := setup(t, options{kubestate: true, before: func(api *kubestatetest.API) {
		api.Put(kubestatetest.Object{
			Resource: kubestate.Secrets, Namespace: namespace, Name: objectName,
			Binary: map[string][]byte{
				"monitoring.am-0.meta":     []byte(`{"version":1,"namespace":"monitoring","group":"am","replica":"am-0","savedAt":"2026-01-01T00:00:00Z","keys":["silences","nflog","alerts"]}`),
				"monitoring.am-0.silences": []byte("not gzip"),
				"monitoring.am-0.nflog":    {0x1f, 0x8b, 0x08, 0x00},
				"monitoring.am-0.alerts":   []byte("{"),
				"monitoring.am-1.meta":     []byte("garbage"),
			},
		})
	}})
	c.sender.fire("C")
	c.waitFiring(t, "C", 1)
	createSilence(t, c.reps[0].url(), "B", "after garbage")
	c.restartAll(t, nil)
	require.Equal(t, []string{"after garbage"}, activeSilences(t, c.reps[1].url()))
}

// A single Alertmanager without HA.
func TestKubeStateSingleReplica(t *testing.T) {
	c := setup(t, options{kubestate: true, replicas: 1})
	c.sender.fire("A")
	c.waitFiring(t, "A", 1)
	createSilence(t, c.reps[0].url(), "B", "single")
	c.restartAll(t, nil)
	time.Sleep(restoreGrace + 3*time.Second)
	require.Equal(t, 1, c.hook.count("firing", "A"))
	require.Equal(t, []string{"single"}, activeSilences(t, c.reps[0].url()))
}

// A restarted replica must not turn a stale resolved alert into a false
// resolved notification. Its first flush waits for the cluster to settle;
// if the peer notifies the alert firing again in the meantime, a restored
// resolved alert would meet the peer's "firing" entry in the notification
// log. Resolved alerts are therefore not restored.
func TestKubeStateNoFalseResolvedAfterRestart(t *testing.T) {
	c := setup(t, options{kubestate: true})
	c.sender.fire("A")
	c.waitFiring(t, "A", 1)
	c.sender.forget("A")
	require.Eventually(t, func() bool { return c.hook.count("resolved", "A") == 1 }, 20*time.Second, 100*time.Millisecond)
	time.Sleep(2 * time.Second) // the resolved alert reaches the store

	// am-1 restarts and the sender cannot reach it yet; A fires again and
	// only am-0 hears about it, while am-1 is still settling.
	c.reps[1].kill()
	c.sender.only(c.reps[0].url())
	c.reps[1].start(t)
	c.sender.fire("A")
	c.waitFiring(t, "A", 2)
	time.Sleep(8 * time.Second)
	require.Equal(t, 1, c.hook.count("resolved", "A"), "am-1 must not send a false resolved")

	c.sender.only()
	time.Sleep(restoreGrace)
	require.Equal(t, 2, c.hook.count("firing", "A"))
	require.Equal(t, 1, c.hook.count("resolved", "A"))
}

// Stopped again before the cluster settled, a replica writes the stored
// alerts back as they were instead of an empty list, so a second restart in
// that window does not lose them.
func TestKubeStateStoppedBeforeSettleKeepsAlerts(t *testing.T) {
	c := setup(t, options{kubestate: true, extraArgs: []string{"--cluster.settle-timeout=30s"}})
	c.sender.fire("A")
	c.waitFiring(t, "A", 1)

	// A resolves while both are down; they come back and are stopped
	// again at once, before settling.
	c.restartAll(t, func() { c.sender.forget("A") })
	for _, r := range c.reps {
		r.stop(t)
	}
	c.startAll(t)
	require.Eventually(t, func() bool { return c.hook.count("resolved", "A") == 1 }, restoreGrace+30*time.Second, 200*time.Millisecond,
		"the stored alert survived the second restart and resolves")
}
