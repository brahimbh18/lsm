# lsm on Kubernetes

`lsm.yaml` runs a three-node cluster as a StatefulSet (Kubernetes ≥ 1.31).
`kind-test.sh` deploys it on a local kind cluster and checks writes, reads,
and a pod restart.

| Object | Purpose |
|---|---|
| `Service lsm` (headless) | stable names `lsm-1.lsm`, `lsm-2.lsm`, ... used in the node lists; published before pods are ready, since nodes must find each other to become ready |
| `Service lsm-client` | one address for clients inside the cluster: any ready node, which redirects to the right one |
| `StatefulSet lsm` | pods `lsm-1..3` (`ordinals.start: 1`, because node ID 0 is reserved), one volume each, started in parallel |
| `PodDisruptionBudget lsm` | at most one node down during drains, so a majority stays up |

Probes: `/readyz` is 200 once the node is a cluster member whose meta group
has a leader with a majority; `/livez` is 200 while the process runs.

## Clients

Inside the cluster, connect to `lsm-client:6380` and follow `MOVED`
(`redis-cli -c`, or `internal/client`). Redirects name pods by their stable
DNS names, which resolve anywhere in the namespace.

Outside the cluster those names don't resolve. Give each pod an address
reachable from outside (a LoadBalancer or NodePort Service per pod,
selecting `statefulset.kubernetes.io/pod-name: lsm-N`) and list them in
`LSM_ADVERTISE_CLIENTS`, for example:

```yaml
- {name: LSM_ADVERTISE_CLIENTS, value: "1=203.0.113.10:6380,2=203.0.113.11:6380,3=203.0.113.12:6380"}
```

Outside clients are then redirected to those addresses; nodes keep using
the internal names among themselves.

## Password and TLS

- Password: `kubectl create secret generic lsm-auth --from-literal=password=...`
  before applying (the StatefulSet reads it as `LSM_PASSWORD`; without the
  secret there is no password).
- TLS: generate certificates with `lsm-certs --nodes 1,2,3 --hosts lsm-client,localhost`,
  store them in a secret (`kubectl create secret generic lsm-tls --from-file=certs/`),
  mount it at `/certs`, and set `LSM_TLS_CA=/certs/ca.pem`,
  `LSM_TLS_CERT=/certs/node-$(LSM_ID).pem`, `LSM_TLS_KEY=/certs/node-$(LSM_ID)-key.pem`.
  Don't put `ca-key.pem` in the secret.

## Scaling: not automatic

The node lists are fixed in the manifest, and the cluster changes membership
only through `CLUSTER ADD` and `CLUSTER REMOVE`. `kubectl scale` alone breaks it.

Adding node 4:

1. Add `4=lsm-4.lsm:7001` to `LSM_RAFT` and `4=lsm-4.lsm:6380` to `LSM_CLIENTS`.
2. Scale to 4 replicas, with `LSM_JOIN=true` for the new pod only. A
   StatefulSet shares one template, so this takes a second StatefulSet,
   or a template whose entrypoint sets the flag by ordinal.
3. Run `redis-cli -h lsm-client CLUSTER ADD 4 lsm-4.lsm:7001 lsm-4.lsm:6380`.
   The rebalancer then moves shard replicas onto it.

Removing the highest-numbered node:

1. Run `CLUSTER REMOVE <id>`.
2. Wait until `SHARDS` no longer lists it and `STATUS` on that pod shows
   no shards.
3. Scale down.

Automating this is an operator's job, or a DBaaS control plane's.

## Not tested yet

`kind-test.sh` has not been run: the session that wrote it had no Docker
access.
