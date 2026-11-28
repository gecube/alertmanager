# Alertmanager state in Kubernetes

This branch adds one opt-in feature to Alertmanager v0.35.0:
`--state.kubernetes.enabled` keeps silences, the notification log and firing
alerts in a Kubernetes Secret (or ConfigMap). Pods can run on `emptyDir` and
still survive every replica restarting at once.

Everything else is upstream Alertmanager. With the flag off, behaviour is
unchanged.

- [Why](#why)
- [What you get](#what-you-get)
- [How it works](#how-it-works)
- [When something goes wrong](#when-something-goes-wrong)
- [Setup](#setup)
- [Operations](#operations)
- [Monitoring](#monitoring)
- [Design notes](#design-notes)
- [Limitations](#limitations)
- [Tests](#tests)

## Why

Alertmanager keeps three kinds of state:

- **silences**, the only state a person typed in;
- **the notification log**, which records what was sent to whom. It is used
  to avoid sending a notification twice and to decide whether a resolved
  notification is due;
- **alerts**, as last received from Prometheus or vmalert.

Replicas share silences and the notification log over gossip, and each one
snapshots them to `--storage.path` every `--data.maintenance-interval` (15
minutes by default) and on shutdown. Alerts are never written anywhere. Their
source is the sender, which re-sends firing alerts on every evaluation and
resolved alerts for about 15 minutes.

That is enough for a rolling restart. It is not enough when every replica
goes down at once (a node or zone outage, a cluster upgrade, an Alertmanager
deleted and recreated by an operator):

- on `emptyDir`, silences are gone and every firing alert is notified again;
- on a volume, everything since the last snapshot is gone: up to 15 minutes
  of silences and notification log after an unclean stop;
- either way, an alert that resolved while Alertmanager was down for longer
  than the sender's re-send window never gets a resolved notification. Its
  notification stays "firing" in the chat forever.

Volumes bring problems of their own: a disk per replica pins the pod to a
zone, and shared filesystems add their own failure modes (ownership,
permissions, mount latency). The state itself is small, a few kilobytes for
most installations, and changes rarely. A Kubernetes object fits it well.

## What you get

| Scenario | Upstream, `emptyDir` | Upstream, volume | `--state.kubernetes.enabled` |
|---|---|---|---|
| Rolling restart | kept (gossip) | kept | kept |
| All replicas killed: silences | lost | changes since last snapshot lost (≤15m) | changes in the last ~1s lost |
| All replicas killed: firing alerts | notified again | notified again if sent since last snapshot | not notified again |
| Alert resolves during an outage shorter than ~15m | no resolved notification | resolved sent if the snapshot on disk has the firing notification | resolved sent |
| Alert resolves during a longer outage | no resolved notification | no resolved notification | resolved sent after `restore-grace` |
| Kubernetes API unavailable | — | — | works like upstream on `emptyDir`, catches up later |

Delivery guarantees are otherwise upstream's: a highly available pair
delivers at least once, and a duplicate is still possible in rare timing
races between replicas.

## How it works

**One object per Alertmanager.** All replicas of one Alertmanager share one
Secret (default `<statefulset>-state`; a ConfigMap with
`--state.kubernetes.resource=configmap`). Each replica writes only its own
keys, prefixed with its namespace and pod name:

```
monitoring.alertmanager-main-0.meta       {"version":1,"namespace":"monitoring","group":"alertmanager-main","replica":"alertmanager-main-0","savedAt":"…","keys":[…]}
monitoring.alertmanager-main-0.silences   gzip, upstream snapshot format
monitoring.alertmanager-main-0.nflog      gzip, upstream snapshot format
monitoring.alertmanager-main-0.alerts     gzip, JSON
monitoring.alertmanager-main-1.meta       …
```

Writes use server-side apply with a field manager per replica
(`alertmanager-<namespace>.<pod>`). Replicas never overwrite each other, keys
written by anyone else are left alone, and two Alertmanagers pointed at the
same object from different namespaces cannot collide.

**Writing.** Silences and the notification log are written about a second
after they change (`--state.kubernetes.flush-delay`). The trigger is the same
call that feeds gossip, so changes that arrive from the peer are written too,
and only the part that changed is encoded again. Alerts have no such hook, so
they are compared with the last write every `--state.kubernetes.check-interval`.
A sender re-sending a firing alert is not a change, and a quiet Alertmanager
does not write at all. Every `--state.kubernetes.resync-interval` the state is
written even if unchanged, which repairs an object that someone deleted or
emptied.

**Restoring.** On start a replica reads the object and:

- merges silences and the notification log from every replica of its group.
  Both are CRDTs (the newest entry per key wins), so merging is safe, and
  their entries expire by their own timestamps however old the snapshot;
- restores firing alerts from the freshest snapshot only, unless it is older
  than `--state.kubernetes.max-age`. Alerts must match the notification log
  they were written with: an alert taken from an older snapshot may already
  be resolved and notified, and restoring it as firing would notify it again.

Restored alerts get `EndsAt = now + --state.kubernetes.restore-grace`, the
same shape as an alert whose sender went quiet. If the sender still fires the
alert, its next refresh takes over, and since the notification log already
has the alert, nothing is sent. If the alert resolved while Alertmanager was
down, it expires after the grace period and its group sends the resolved
notification. Restored alerts join once the gossip cluster has settled, the
moment the sender's re-sent alerts would start counting anyway; until then
the replica writes the stored alerts back unchanged, so a second restart in
that window loses nothing.

Resolved alerts are not stored. Senders re-send them for a while, which
covers short outages. Restoring one is harmful: a restarted replica that the
sender cannot reach yet would keep the stale resolved alert while its peer
gets the alert firing again, then see the peer's "firing" entry in the
notification log and send a false resolved notification.

## When something goes wrong

The rule is that state storage never stops Alertmanager from starting or from
delivering notifications. Every failure is logged, counted in a metric and
skipped.

| Failure | Effect |
|---|---|
| Flag set outside a cluster, pod namespace unknown, invalid names | Error logged, feature off (`alertmanager_kubestate_enabled 0`), Alertmanager starts as upstream |
| API server unreachable or slow on start | Waits at most `--state.kubernetes.load-timeout` (5s), starts empty, keeps trying to write |
| API server down later | Writes fail and are retried; one log line per minute at most, plus one when it works again |
| RBAC missing (`403`) | As above; the log line names the exact permission needed |
| Object missing, no `create` permission | As above; works as soon as the object exists |
| Object deleted or a key removed by someone | Written again within `resync-interval` (needs `create` if the object is gone) |
| Unreadable metadata, bad gzip, bad protobuf, bad JSON, a single invalid alert | That part is skipped, the rest is restored |
| A newer format version, another Alertmanager's keys (other group or namespace) | Ignored |
| A snapshot that decompresses to more than 64MiB | Refused |
| State does not fit | Alerts are left out first, then the notification log; silences go last. The dropped keys are removed so they cannot go stale; `alertmanager_kubestate_dropped_keys` shows it. Alerts that did not fit are only tried again on resync |
| The cluster CA rotates | Picked up within a minute, no restart needed |
| A panic in this code | Recovered and logged; the writer keeps running |

## Setup

### RBAC

Recommended: create the object in advance and allow only `get` and `patch`
on it. No `list`, `create`, `update` or `delete`.

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: alertmanager-main-state   # <statefulset>-state, or --state.kubernetes.name
  namespace: monitoring
type: Opaque
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: alertmanager-main-state
  namespace: monitoring
rules:
  - apiGroups: [""]
    resources: [secrets]
    resourceNames: [alertmanager-main-state]
    verbs: [get, patch]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: alertmanager-main-state
  namespace: monitoring
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: alertmanager-main-state
subjects:
  - kind: ServiceAccount
    name: alertmanager-main
    namespace: monitoring
```

For a ConfigMap, replace `Secret`/`secrets` with `ConfigMap`/`configmaps`,
drop `type`, and pass `--state.kubernetes.resource=configmap`.

To let Alertmanager create the object itself, add a rule with
`verbs: [create]`. Kubernetes cannot limit `create` to a name, so this rule
allows creating any object of that kind in the namespace; that is the reason
to prefer the object made in advance. Alertmanager never needs `delete`:
remove the object yourself when you remove the Alertmanager.

The pod needs its service account token mounted (the default).

### Secret or ConfigMap

The default is a Secret. Alert annotations and silence comments can carry
internal URLs, host names or worse, and the built-in `view` role lets anyone
read ConfigMaps in a namespace but not Secrets. Secrets are also covered by
encryption at rest when the cluster has it. Use a ConfigMap if your policies
do not allow Alertmanager near Secrets.

### Flags

| Flag | Default | |
|---|---|---|
| `--state.kubernetes.enabled` | `false` | Turn the feature on. |
| `--state.kubernetes.resource` | `secret` | `secret` or `configmap`. |
| `--state.kubernetes.namespace` | pod namespace | Namespace of the object. |
| `--state.kubernetes.name` | `<group>-state` | Object shared by all replicas. |
| `--state.kubernetes.group` | hostname without `-<ordinal>` | Shared by all replicas (the StatefulSet name). |
| `--state.kubernetes.replica` | hostname | This replica (the pod name). |
| `--state.kubernetes.flush-delay` | `1s` | Batch window for writes. |
| `--state.kubernetes.check-interval` | `5s` | How often alerts are compared with the last write. |
| `--state.kubernetes.resync-interval` | `5m` | Rewrite unchanged state this often, to repair outside changes. |
| `--state.kubernetes.restore-grace` | `5m` | How long a restored alert waits for a refresh before it counts as resolved. |
| `--state.kubernetes.max-age` | `--data.retention` | Do not restore alerts from an older snapshot. Silences and the notification log are always restored. |
| `--state.kubernetes.load-timeout` | `5s` | Longest wait for the saved state on start. |

`--storage.path` keeps working as before and can point at `emptyDir`.

**Choosing `restore-grace`.** If the sender is down when Alertmanager comes
back (both restarted with the cluster, the sender starting later), restored
alerts expire after the grace period, resolved notifications go out, and the
alerts fire again once the sender is back. A running upstream Alertmanager
does the same when its sender disappears, after the alert's own `EndsAt`
(about 1 minute for vmalert, about 4 minutes for Prometheus). Keep the grace
above that and above the time your senders take to start; 5 minutes covers
most setups.

### VictoriaMetrics operator

```yaml
apiVersion: operator.victoriametrics.com/v1beta1
kind: VMAlertmanager
metadata:
  name: main
  namespace: monitoring
spec:
  replicaCount: 2
  image:
    repository: ghcr.io/gecube/alertmanager
    tag: v0.35.0-kubestate.1
  extraArgs:
    state.kubernetes.enabled: "true"
  # No `storage`: the operator uses emptyDir.
```

The StatefulSet is `vmalertmanager-main`, so the default object is the
Secret `vmalertmanager-main-state` and the service account is
`vmalertmanager-main`.

### Prometheus operator

```yaml
apiVersion: monitoring.coreos.com/v1
kind: Alertmanager
metadata:
  name: main
  namespace: monitoring
spec:
  replicas: 2
  image: ghcr.io/gecube/alertmanager:v0.35.0-kubestate.1
  serviceAccountName: alertmanager-main
  additionalArgs:
    - name: state.kubernetes.enabled
  # No `storage`: the operator uses emptyDir.
```

The StatefulSet is `alertmanager-main`, so the default object is the Secret
`alertmanager-main-state`.

### Plain StatefulSet

See [`test/kubestate/kind/manifests.yaml`](test/kubestate/kind/manifests.yaml)
for a complete working setup.

### Turning it on and off

Turning it on for a running Alertmanager is safe: the first start finds no
saved state and starts as it would today, and a rolling restart keeps the
state over gossip as usual. Turning it off leaves the object behind; delete
it when you no longer need it.

## Operations

**API server load.** A write is one server-side apply of this replica's keys,
at most once per `flush-delay`, and only when something changed. During an
alert storm that is up to one write per second per replica, each up to the
replica's compressed state (usually kilobytes). Each write is a new object
revision in etcd and a watch event for everyone watching that kind in the
namespace. With many Alertmanagers or a large state, raise `flush-delay`
(a few seconds is fine: it is the window of changes lost if every replica
dies at once).

**Audit logs.** If your audit policy logs request bodies for Secrets or
ConfigMaps, every write lands in the audit log. Exclude the object or log
it at `Metadata` level.

**GitOps.** Creating the object from Git is fine: Flux and Helm leave keys
they do not own alone. A forced replace (`helm upgrade --force`, Argo CD
`Replace=true`) wipes the state keys; they are written again within
`resync-interval`. Argo CD without server-side diff may show the object as
out of sync because of the extra keys; ignore the data of this object.

**Things that break writes.** An `immutable: true` object, a `ResourceQuota`
on the number of Secrets or ConfigMaps (when Alertmanager creates the
object), and admission policies that reject the write. All of them show up
as write failures with the API server's message in the log.

**Do not mount the object** into pods: it changes often, and tools that
restart workloads on Secret or ConfigMap changes would react to it.

## Monitoring

| Metric | |
|---|---|
| `alertmanager_kubestate_enabled` | 1 when working, 0 when requested but not set up |
| `alertmanager_kubestate_writes_total` | Successful writes |
| `alertmanager_kubestate_write_failures_total` | Failed writes |
| `alertmanager_kubestate_last_write_timestamp_seconds` | Time of the last successful write |
| `alertmanager_kubestate_payload_bytes` | Compressed size of this replica's state |
| `alertmanager_kubestate_dropped_keys` | Keys left out because the state did not fit |

```yaml
groups:
  - name: alertmanager-kubestate
    rules:
      - alert: AlertmanagerStateStorageDisabled
        expr: alertmanager_kubestate_enabled == 0
        for: 5m
        annotations:
          summary: "{{ $labels.pod }} was started with --state.kubernetes.enabled but cannot keep its state; check its log"
      - alert: AlertmanagerStateNotSaved
        # Unchanged state is still written every resync-interval (5m).
        expr: time() - alertmanager_kubestate_last_write_timestamp_seconds > 900
        for: 5m
        annotations:
          summary: "{{ $labels.pod }} has not saved its state for {{ $value | humanizeDuration }}"
      - alert: AlertmanagerStateDegraded
        expr: alertmanager_kubestate_dropped_keys > 0
        for: 15m
        annotations:
          summary: "{{ $labels.pod }} state does not fit into its object; {{ $value }} key(s) are not saved"
```

## Design notes

**Why a Secret or ConfigMap.** Both are available in every cluster, need no
extra component, and their RBAC can be narrowed to one object. etcd is the
right kind of store for a few kilobytes that change a few times an hour. A
custom resource would need a CRD installed; a Lease is meant for leader
election; an external database or object store would add a dependency and
credentials for very little data.

**Why one object and keys per replica.** With one object, RBAC is `get` and
`patch` on a single name, and a replica finds its peers' snapshots without
`list`. Server-side apply gives each replica ownership of its own keys, so
there is no read-modify-write and no conflict between replicas.

**Why the upstream snapshot formats.** Silences and the notification log are
stored exactly as Alertmanager writes them to disk, and restored through the
same `Merge` that gossip uses. Nothing new has to stay compatible across
releases. Snapshots are re-encoded deterministically (sorted, deterministic
protobuf), so an unchanged state is recognised and not rewritten.

**Alert identity.** Alertmanager identifies an alert by its label set; the
notification log stores hashes of label sets. A label set together with
`StartsAt` identifies one firing period, which is all the restore logic
needs. No new identifiers are introduced, and senders need no change.

**What does not change.** Gossip, deduplication between replicas, the
notification pipeline and `--storage.path` work as before. The feature only
adds a write after changes and a read on start.

**Clocks.** The freshest snapshot is chosen by the writer's clock. Gossip
merges silences and the notification log by timestamps too, so this adds no
new assumption: replica clocks must agree, as for upstream HA.

**Code.** `internal/kubestate` holds the client (plain HTTP, no client-go, so
`go.mod` is unchanged), the snapshot encoding and the writer.
`app/kubestate.go` wires it in, `cmd/alertmanager/kubestate.go` adds the
flags. Upstream files only gain a few lines: `app/app.go`, `app/options.go`,
`cmd/alertmanager/main.go`.

## Limitations

- A Secret or ConfigMap holds at most 1MiB for all replicas together. Each
  replica writes up to 400KiB compressed, which is thousands of silences and
  alerts. Beyond that, keys are dropped as described above.
- Changes made in the last `flush-delay` before every replica dies at once
  are lost.
- Changing `group_by` or receiver names changes notification log keys: after
  a restart of every replica, firing alerts are notified again. A volume
  behaves the same.
- A restored alert that resolved during the outage keeps inhibiting its
  targets until `restore-grace` ends.
- Keys of a replica that was scaled away stay in the object; remove them by
  hand if you care.
- The group comes from the pod name. Pods that are not named
  `<statefulset>-<ordinal>` need `--state.kubernetes.group`.

## Tests

```sh
# Unit tests, including corrupt data, RBAC errors, size limits, CA rotation
# and panics.
go test -race ./internal/kubestate/... ./app/

# End to end: real Alertmanager processes, a fake API server, SIGKILL.
# The main scenario also runs against upstream behaviour for comparison.
go test -tags kubestate_e2e -v ./test/kubestate/

# A real API server in kind: RBAC limited to get and patch, field ownership,
# pods force-deleted, rolling restarts, the object deleted.
test/kubestate/kind/run.sh
RESOURCE=configmap test/kubestate/kind/run.sh
```
