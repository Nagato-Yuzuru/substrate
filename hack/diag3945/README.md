# DeleteActor lease conflicts

Debug only, not for merge.

The patch adds `diag_op` (the caller), `diag_token`, and `diag_err` to the
lease log lines in `atepg/lease.go`. `holders.py` reads those and the
`Handle RPC` lines.

## Real load

Run your load on this build, then:

```shell
for p in $(kubectl -n ate-system get pods -o name | grep api-server); do
  kubectl -n ate-system logs "$p" -c ate-api-server
done | python3 hack/diag3945/holders.py
```

Pass every ate-api-server replica's logs, since the holder can be on another
replica. The output has four parts:

- **Lease conflicts**: the operation that lost, the holder, and how long the
  holder had held the lease. Holders are one of:
  - an operation, such as `SuspendActor`.
  - an operation marked `(its caller gave up)`: its RPC ended canceled or past
    its deadline, such as a delete whose client timed out and retried.
  - `orphan: <op> acquire canceled`: no one holds the lease, but an acquire on
    the key failed within the lease TTL. A canceled acquire can commit the row
    and still return an error, so the row stays until the TTL ends.
  - `held since before the logs`: the acquire is older than the logs.
- **Failed acquires**: acquires that returned an error.
- **DeleteActor**: per actor, the time from the first lease conflict until a
  delete succeeds. It includes the client's retry interval.
- **Log coverage**: lease events the logs can't pair.

## Local repro

```shell
hack/diag3945/run.sh sync -actors 3 -rounds 30 -scenario suspend -mode sync -max-delay 40ms
hack/diag3945/run.sh retry -actors 3 -rounds 30 -scenario retry -short-deadline 3ms
```

The driver picks which operations overlap, so its counts show that a path
exists, not how often. To see the row of an orphan:

```shell
kubectl -n ate-system exec postgres-0 -c postgres -- \
  psql -U postgres -d atepg -Atc "select key, token, expires_at - now() from substrate.leases"
```
