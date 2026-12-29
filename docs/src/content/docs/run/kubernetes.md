---
title: Kubernetes
description: Deploy single-node or clustered objelith on Kubernetes with the official Helm chart.
---

The official Helm chart is published to GitHub Container Registry as an OCI chart at
`oci://ghcr.io/painhardcore/charts/objelith` and maintained in `charts/objelith/` in this
repository.

## Standalone

For a single pod backed by one PersistentVolumeClaim:

```bash
helm install objelith oci://ghcr.io/painhardcore/charts/objelith \
  --namespace objelith --create-namespace \
  --set persistence.size=100Gi
```

If you omit `auth.secretKey`, the chart generates a random 32-character secret, stores it in
a Kubernetes `Secret`, and mounts it via `OBJELITH_SECRET_KEY_FILE`. Existing generated
secrets are preserved across direct `helm upgrade` runs.

> **GitOps (`Argo CD`, `Flux`) and `helm template`:** Helm's `lookup` function returns nothing
> without live cluster access, so generated secrets would rotate on every render. Set
> `auth.existingSecret` (recommended) or explicit `auth.secretKey` / `auth.nodeSecret` when
> deploying through GitOps. Note also that `helm uninstall` deletes the generated Secret while
> leaving PVCs intact (set `--set 'auth.secretAnnotations.helm\.sh/resource-policy=keep'` to retain
> it), and changing credentials via `helm upgrade` requires restarting pods
> (`kubectl -n objelith rollout restart statefulset/objelith`) to pick up the updated Secret.

## Erasure-coded cluster

For a fault-tolerant cluster that survives losing any node (for example 3 nodes with 2 PVCs
each, giving 6 disks with 3 data + 3 parity shards):

```bash
helm install objelith oci://ghcr.io/painhardcore/charts/objelith \
  --namespace objelith --create-namespace \
  --set mode=cluster \
  --set replicas=3 \
  --set disksPerNode=2 \
  --set persistence.size=200Gi
```

In `cluster` mode the chart automatically configures:

- A headless `Service` with `publishNotReadyAddresses: true` so every pod resolves its own
  FQDN on startup and identifies its local disks.
- `podManagementPolicy: Parallel` so all pods start together to form Raft quorum.
- The pool endpoint argument
  `http://<release>-{0...N-1}.<release>-headless.<namespace>.svc.cluster.local:9000/data{1...D}`.
- A dedicated `OBJELITH_NODE_SECRET_FILE` separate from the root secret.
- A `PodDisruptionBudget` (`maxUnavailable: 1`) and soft pod anti-affinity across nodes.
- A separate `<release>-console` Service with `sessionAffinity: ClientIP` so browser sessions
  stay pinned to one node.

## Using an existing Secret

Create a Secret with keys `access-key`, `secret-key`, and (for cluster mode) `node-secret`:

```bash
kubectl -n objelith create secret generic objelith-creds \
  --from-literal=access-key=admin \
  --from-literal=secret-key="$(head -c 24 /dev/urandom | base64)" \
  --from-literal=node-secret="$(head -c 24 /dev/urandom | base64)"
```

Then pass `--set auth.existingSecret=objelith-creds`.

## TLS between nodes and clients

Create a `kubernetes.io/tls` Secret (for instance with cert-manager, including DNS SANs for
`*.<release>-headless.<namespace>.svc.cluster.local` in cluster mode) and enable TLS:

```bash
helm upgrade --install objelith oci://ghcr.io/painhardcore/charts/objelith \
  --namespace objelith \
  --set mode=cluster --set replicas=3 --set disksPerNode=2 \
  --set tls.enabled=true \
  --set tls.existingSecret=objelith-tls \
  --set tls.caCertKey=ca.crt
```

When `tls.enabled=true`, the chart mounts `tls.crt` and `tls.key`, switches cluster pool URLs
to `https://`, and configures HTTPS health probes.

- For a **private CA** or **cert-manager** certificate, set `tls.caCertKey=ca.crt` (or
  `tls.caCertKey=tls.crt` for a self-signed certificate), or point `tls.caExistingSecret` at a
  separate Secret containing `ca.crt`. This sets `OBJELITH_TLS_CA` so peers trust each other's
  certificates. Without it, inter-node handshakes fail with `UnknownCA`.
- If a StatefulSet cluster is currently not Ready because of a mismatched cluster-wide TLS or
  secret change, Kubernetes' default `RollingUpdate` strategy pauses after updating the highest
  ordinal pod. Either set `--set updateStrategy.type=OnDelete` and delete the pods together, or
  delete the older pods once the new revision is applied.

## Restricted Pod Security (non-root)

The container image runs cleanly under Kubernetes' Restricted Pod Security standard:

```yaml
podSecurityContext:
  fsGroup: 1000
securityContext:
  runAsNonRoot: true
  runAsUser: 1000
  runAsGroup: 1000
  allowPrivilegeEscalation: false
  capabilities:
    drop: [ALL]
```

## Admin CLI inside a pod

Because `objelith` reads `OBJELITH_*_FILE` directly, run admin commands from any pod without
copying credentials out of the cluster:

```bash
kubectl -n objelith exec objelith-0 -- objelith admin pools
```

On first boot of a new cluster, pods may log brief DNS warnings (`cannot resolve ...`, `node ...
is unreachable`) for a few seconds while CoreDNS publishes all headless records in parallel; the
pods converge automatically without restarting.

## Prometheus metrics

Enable the `ServiceMonitor` (requires Prometheus Operator CRDs):

```bash
helm upgrade --install objelith oci://ghcr.io/painhardcore/charts/objelith \
  --namespace objelith \
  --set metrics.serviceMonitor.enabled=true
```

The `ServiceMonitor` targets the headless service on `/_metrics`, scraping each pod
individually without duplicates. When `tls.enabled=true`, configure `metrics.serviceMonitor.tlsConfig`
so Prometheus trusts your CA and validates a certificate SAN (Prometheus connects by pod IP):

```yaml
metrics:
  serviceMonitor:
    enabled: true
    tlsConfig:
      serverName: objelith-0.objelith-headless.objelith.svc.cluster.local
      ca:
        secret:
          name: objelith-tls
          key: ca.crt
```

## Adding capacity (multiple pools)

Grow a cluster without moving existing data by adding a second StatefulSet release for the new
pool and passing the same ordered `pools` list (existing pool first, new pool second) and shared
`auth.existingSecret` to both releases:

```yaml
mode: cluster
replicas: 3
disksPerNode: 2
auth:
  existingSecret: objelith-creds
updateStrategy:
  type: OnDelete
pools:
  - http://objelith-{0...2}.objelith-headless.objelith.svc.cluster.local:9000/data{1...2}
  - http://objelith-pool2-{0...2}.objelith-pool2-headless.objelith.svc.cluster.local:9000/data{1...2}
```

Because objelith derives its inter-node key from the full pool list, upgrading the existing
pool with `RollingUpdate` will stall on the first pod (returning `403` against peers still on
the old pool list). Use `updateStrategy.type=OnDelete` for the expansion step:

1. Install the new pool release (`objelith-pool2`) with the 2-pool list.
2. Upgrade the existing pool release (`objelith`) with `updateStrategy.type=OnDelete` and the
   same 2-pool list.
3. Restart the existing pool's pods together (`kubectl -n objelith delete pod objelith-0 objelith-1 objelith-2`)
   so all voters switch to the expanded pool list simultaneously.
4. Once `objelith admin pools` reports both pools online, you can switch `updateStrategy.type`
   back to `RollingUpdate`.

See [Disks and clusters](../cluster/#pools) for pool sizing and decommissioning.
