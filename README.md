# Distributed Emergency Resource Matching System

A distributed application that accepts emergency requests, registers resources, and matches requests to nearby available resources. Versioned storage and compare-and-set updates coordinate concurrent matching, while RabbitMQ processes matching and release events asynchronously.

## Architecture

- Three Python (Flask) microservices: requests, resources, and matching.
- A Go storage layer: three coordinators, of which one leads (elected with Raft),
  and three shards, each backed by two storage nodes on SQLite (pure-Go driver, so
  the images are static, 20 to 25 MB). Services reach it only over HTTP.
- One RabbitMQ instance with durable queues for new requests, retries, released
  units and newly available resources.
- Docker Compose with nginx for local development.
- Kubernetes on Minikube with an nginx Ingress controller for the demo.
- Optional Prometheus and Grafana, with one dashboard for the whole system.

The matcher ranks eligible resources by distance, available units, creation time
and ID. It records its candidate before reserving a unit with a versioned
compare-and-set. Request attempt numbers fence stale workers; duplicate delivery
and release are safe. Storage errors retry without consuming search attempts. Every
30 seconds a sweep republishes requests after broker outages, finishes matches that
were cut off, and releases abandoned claims.

A request that finds nothing in five searches becomes `UNMATCHED`, which means it
is still waiting. It is matched when a unit becomes free: a resource is registered,
gains units or comes back online, or another request closes. The matcher then
serves the longest wait first. An event starts this within about a second, and every
sweep repeats it from storage, so it also works while RabbitMQ is down. A request
still `PENDING` after five minutes joins them, since its message must be lost or
far behind.

The coordinators remember which nodes of each shard hold every acknowledged write, so
a node that missed some never leads its shard, nor one that came back with an empty
disk: the shard answers 503 until an up-to-date node is back. Each call to a node names
the disk it is meant for, so an emptied one refuses even if it was back too quickly for
anyone to notice, and nothing is ever copied from it.

An old backup that was put back looks like the disk it replaces. So each database counts
its own changes, and the coordinators remember how far each one had got. One that has
counted fewer is treated like an emptied disk. What they remember lags behind by a few
seconds. So a backup of any age goes unnoticed if everything stops within a few seconds
after the first write that followed it, and the writes of those seconds can be lost. To
go back to a backup on purpose, put back the disks of all coordinators from the same
moment too. Never put back the disk of a single coordinator: empty it, and it joins the
others by itself.

If the newest data is gone for good, stop all coordinators, delete their volumes and
start them again. Each shard then trusts the first node to register that has data, so do
this only while every other shard has both nodes up to date (`in_sync` in `/cluster`).
Writes that only the lost disk had are gone.

### Three coordinators

One coordinator leads and does all the work. Callers may use any of them: the others
pass calls on, and let them wait a few seconds while a new leader is elected. The
group works as long as two of the three are up.

- **Raft holds only what must never be forgotten:** the up-to-date nodes of each shard
  and who leads. Records go straight from the leader to both nodes of a shard, so a
  normal write does not wait for Raft.
- **A replaced leader can do no harm.** It may have been frozen, and not know it. If two
  leaders worked at once, two callers could both be told that they took the last unit.
  So every leader has a higher number than the one before and sends it with each call,
  and a storage node refuses all but the highest it has seen.
- **Reads are never outdated.** For each read the leader asks another coordinator, while
  the node answers, whether there has been a new election. This costs about 30% of the
  highest read rate (6,300 instead of 9,100 per second on a laptop), and writes nothing.
- **Nobody is told what could still be undone.** While a write runs, one node of a shard
  has it and the other may not. If the leader and the first node died now, that write
  would never have happened. So a read of the same record waits until the write is on
  every up-to-date node. Such reads, and lookups beside heavy writes, are about 13%
  slower for it. Other reads and writes are not.
- **A coordinator that lost its disk joins as a new member.** Under its old name it could
  help to elect a leader that lacks something it had confirmed.

Requests were created without a break while things were stopped:

| | Requests | Failed | Slowest |
|---|---|---|---|
| Leader killed twice, on Compose | 740 | 0 | 3.8 s |
| Leader's pod deleted three times, on Minikube | 1,885 | 0 | 2.1 s |
| Every component updated, on Minikube | 3,577 | 0 | 4.4 s |

A coordinator that is frozen rather than gone still accepts connections. Each call that
goes to it waits up to 5 s, until Kubernetes stops sending it any.

### Reads as the history grows

Closed requests are kept, so most of what is stored is history. Each storage node
indexes its records by the `status` inside their JSON, and SQLite updates the index
in the same transaction as the record. The matcher and the map look up only the
requests that are open and the resources that are free. What does need every record,
such as the sweep's check of all resources, reads it in pages, so no single call takes
longer the more is stored.

Time for one sweep, on a laptop with 3 shards of 2 nodes and 200 resources:

| Closed requests | Reading everything | With lookups |
|---|---|---|
| 10,000 | 157 ms | 8 ms |
| 100,000 | 1,545 ms | 6 ms |
| 300,000 | times out | 6 ms |

At 300,000, two matchers and an open map ran for 20 seconds while requests came in.
Before, every matching pass failed, and healthy nodes were marked DOWN 21 times
because they were slow to answer. With lookups nothing failed, and creating a request
took 13 ms (median). The index made no measurable difference to write speed.

A node that rejoins still compares every record with its shard's primary, which holds
up that shard's writes for about 0.2 s at 100,000 closed requests.

## Run

Requires Python 3.12 and Docker with Linux containers. Local endpoints are
`http://localhost:8088` (API), `http://localhost:8008/cluster` (coordinator), and
`http://localhost:15678` (RabbitMQ management, local login `emergency` / `local-dev`).

macOS/Linux (bash):

```bash
cp .env.example .env
docker compose up -d --build
docker compose ps
curl http://localhost:8088/healthz
curl http://localhost:8008/cluster
```

Windows (PowerShell):

```powershell
Copy-Item .env.example .env
docker compose up -d --build
docker compose ps
Invoke-RestMethod http://localhost:8088/healthz
Invoke-RestMethod http://localhost:8008/cluster
```

Use `docker compose logs -f --tail 30` for logs and `docker compose down` to stop
the containers while preserving data volumes.

## Test

Requires Python 3.12 and Go 1.27.

macOS/Linux (bash):

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-dev.txt
.venv/bin/python -m ruff check .
.venv/bin/python -m pytest tests/unit -q
go vet ./...
go test -race ./...
docker compose config --quiet
```

Windows (PowerShell):

```powershell
python -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements-dev.txt
.\.venv\Scripts\python -m ruff check .
.\.venv\Scripts\python -m pytest tests/unit -q
go vet ./...
go test -race ./...
docker compose config --quiet
```

The full process integration suite runs on Linux and macOS: it sends POSIX
signals and starts the Go coordinator and storage nodes, which it builds into
`bin/` once per run. Run `.venv/bin/python -m pytest tests -q`. Deployment-script
tests also need `bash` and `kubectl`; pytest reports them as skipped when either
is missing. On Windows, run the full suite in Linux containers: first build the
Linux binaries into `bin/`, then run the tests. Without Go in the test container,
the suite uses those prebuilt binaries. Both commands work in bash and
PowerShell; the slim image skips tests that need `kubectl`:

```text
docker run --rm --mount "type=bind,source=.,target=/src" -w /src -e CGO_ENABLED=0 golang:1.27-alpine go build -o bin/ ./cmd/...
docker run --rm --mount "type=bind,source=.,target=/app,readonly" -w /app python:3.12-slim sh -c "pip install -r requirements-dev.txt && PYTHONDONTWRITEBYTECODE=1 python -m pytest tests -q -p no:cacheprovider"
```

### Consistency while things fail

Two programs let clients use the system for a while, and meanwhile kill and freeze
processes, empty disks or put old copies back, and cut network connections. They need
Linux or macOS, and touch only processes and folders of their own.

```bash
go run ./tests/consistency
go run ./tests/consistency -matching -python .venv/bin/python
```

**The first one checks the storage.** It records every call with its start, its end and
its answer. Then the [porcupine](https://github.com/anishathalye/porcupine) library
searches for an order of the calls in which one correct store, doing one thing at a
time, would have given exactly these answers (*linearizability*). If there is none, the
program shows the calls that contradict each other:

```text
version 56 was read before, but this answer is from version 55
      1.945 to 1.958    client 9   via c1  put {"status":"CLOSED","by":"9-120"} -> done, version 55
      1.991 to ?        client 4   via c2  put {"status":"OPEN","by":"4-117"} -> no answer, but it made version 56
      2.089 to 2.091    client 3   via c0  list -> version 56, {"status":"OPEN","by":"4-117"}
=>    2.102 to 2.834    client 0   via c0  list status CLOSED -> version 55, {"status":"CLOSED","by":"9-120"}
```

A write without an answer may or may not have happened. With dozens of them, trying
every combination would take forever, but every write makes one numbered version, and
that settles nearly all of them. Judging 15,000 answers takes some 20 ms.

**The second one runs the real services** on the same failing storage, and delivers their
messages several times or not at all. No unit may be given out twice or lost, nobody who
was told of a match may lose it again, and in the end nobody may wait beside a free unit.

Does it find mistakes? In runs of 30 seconds with all kinds of failures:

| Version | Runs with a wrong answer |
|---|---|
| Before #8: a restarted coordinator forgot which nodes were up to date | 4 of 4 |
| Before #9: a node with an empty disk could lead | 4 of 4 |
| Before #16: three rare crashes, found with the first draft of this program | 3 of 4 |
| Before an older copy of a disk was noticed | 3 of 8 |
| Now | 0 of 20 |

This shows that nothing went wrong in these runs, not that nothing can. CI runs both
programs for a minute, each time with other random choices, and keeps the recording if
something is wrong.

## Kubernetes

Requires Docker, Minikube, kubectl, Python and bash (Git Bash on Windows). From
the repository root, start an isolated local profile and its Ingress controller:

```text
minikube start -p emergency-demo --driver=docker --container-runtime=containerd --cpus=4 --memory=4096 --kubernetes-version=v1.36.1
minikube -p emergency-demo addons enable ingress
kubectl config use-context emergency-demo
python scripts/create-rabbitmq-secret.py
```

The helper creates a random broker password in `rabbitmq-credentials` only when
that Secret is absent. It does not print, save locally, or replace the password.
Keep the Secret when reusing RabbitMQ's persistent volume.

Build, load and deploy on macOS/Linux:

```bash
MINIKUBE_PROFILE=emergency-demo bash scripts/k8s-up.sh
```

On Windows PowerShell:

```powershell
$env:MINIKUBE_PROFILE = "emergency-demo"
& "C:\Program Files\Git\usr\bin\bash.exe" scripts/k8s-up.sh
```

The script checks the selected context, applies `deploy/k8s/kustomization.yaml`
in namespace `emergency`, and fails if any workload does not become ready.
Application images use `emergency/<service>:dev` and `IfNotPresent`. Set `TAG`
alongside `MINIKUBE_PROFILE` to deploy another tag. Shared storage settings come
from `storage-config`; application settings come from `application-config`.
`COORDINATOR_URL` is `http://coordinator:8000`.

Run the same script again to update a running cluster. It replaces the coordinators one
by one, and one copy of every shard after the other, so the API keeps working. An
installation with a single coordinator becomes a group of three: the first one takes over
its volume, and with it the record of which storage nodes are up to date.

All microservices listen on port 8000. Ingress forwards `/requests`, `/resources`
and `/match` without rewriting their paths. RabbitMQ, each coordinator and each
storage node have their own persistent volume. Readiness checks the coordinators and does
not depend on RabbitMQ, so an outage can still return a stored request with `queued: false`.

Open these forwards in **two separate terminals**; the API forward goes through
the actual Ingress controller, including on Windows with Docker's driver:

```text
kubectl --context emergency-demo -n ingress-nginx port-forward svc/ingress-nginx-controller 8088:80
```

```text
kubectl --context emergency-demo -n emergency port-forward svc/coordinator 8008:8000
```

Stop a Compose stack using those local ports before opening the forwards. Use
`kubectl --context emergency-demo -n emergency get pods,pvc,ingress` to inspect
the deployment. `minikube stop -p emergency-demo` stops it while retaining data.

## Web client (map)

A browser client for the same API the CLI uses. With the API on port 8088 and
the coordinator on 8008 (the two forwards above, or the Compose stack), run:

```text
python -m client.web
```

and open http://localhost:5050. Click the map to pick exact coordinates (or
type them), then create a request or register a resource there. Requests and
resources appear as markers coloured by status and refresh every two seconds,
so asynchronous matching shows as a dashed line from a request to its assigned
resource. Selecting a marker shows its details and actions: match a request
now, start, complete or cancel it, take a resource offline or change its
availability. A side panel shows each shard's primary and the state of every
storage node, so a storage failure and recovery can be watched live.

`client/web.py` serves the page and forwards its calls (`/api/requests`,
`/api/resources`, `/api/match`) to the API, so the browser talks to one origin
and nothing in the cluster changes; it is a client, like the CLI. The public
API has no request-listing endpoint, so the map reads the request list from the
coordinator, as `client.check` does; that path is read-only. The client only
answers on loopback hostnames, and accepts writes only as JSON from its own
page, so other sites open in the browser cannot use it. Use `--api`,
`--coordinator` and `--port` for other addresses. The map uses
[Leaflet](https://leafletjs.com) with OpenStreetMap tiles, both loaded over the
internet.

## Monitoring

Every component serves Prometheus metrics at `/metrics`, inside the cluster only.
Prometheus and Grafana are optional:

```bash
docker compose --profile monitoring up -d --build
```

Open `http://localhost:3000`. `docker compose stop grafana prometheus` stops only
these two; `docker compose --profile monitoring down` stops everything. On
Kubernetes, after deploying the application:

```bash
kubectl apply -k deploy/monitoring
kubectl -n monitoring port-forward svc/grafana 3000:3000
```

`kubectl delete -k deploy/monitoring` removes them again, with their history.

![The dashboard during a storage failover](deploy/monitoring/dashboard.png)

Here the primary of shard 1 was stopped under load and started again 16 seconds
later. Its replica took over, no call failed, and the node caught up when it came
back. Meanwhile, people waiting for shelter were matched as soon as one opened. A last
row, not shown here, tracks what the storage reads cost.

Metrics carry routes and types, never ids or locations. Grafana is view-only and
has no sign-in, so keep it private. On a laptop, running this next to a second
cluster can stall the whole machine for a few seconds. Nodes then miss heartbeats,
are marked DOWN, and return on their own.

## Demo runbook

With the two forwards running, use a third terminal from the repository root
with the project dependencies installed. First show the basic lifecycle:

```text
python -m client.cli register-resource --type food --lat 12.97 --lon 77.59 --availability 2
python -m client.cli create-request --type food --lat 12.97 --lon 77.59 --details "Demo food request"
python -m client.cli get-request REQUEST_ID
python -m client.cli request-status REQUEST_ID --status IN_PROGRESS
python -m client.cli request-status REQUEST_ID --status COMPLETED
python -m client.cli list-resources --type food
python -m client.check
```

Replace `REQUEST_ID` with the returned ID and wait for `MATCHED` before advancing
its status. Completion releases the unit asynchronously. Cancellation follows
the same release path. To see a request wait, create one with no resource of its
type nearby, let it become `UNMATCHED` (about 20 seconds), then register one. Use
`kubectl -n emergency logs -l app=matching-service --tail=50` to show consume/ack
events and correlation IDs.

Run the repeatable checks:

```text
python -m client.demo --context emergency-demo --scenario all --output artifacts/k8s-demo.json
```

- **Scaling:** 40 requests against 40 units with one and then four matcher pods.
  A 200 ms demo delay makes the worker-count difference visible. The report records
  elapsed time, throughput and claim-contention retries.
- **Concurrency:** 100 simultaneous requests against 70 units with four matcher
  pods. Expect exactly 70 matches, 30 unmatched requests, no duplicate assignments,
  nonnegative availability and a passing `client.check`.
- **Recovery:** wait for an unacknowledged delivery, then normally delete a matcher
  pod (SIGTERM) and separately kill its container through Minikube's runtime
  (verified exit code 137). Expect redelivery, one assignment and restored
  capacity after cancellation.

The command restores matcher replicas and delay settings, closes its own requests,
and retires its own resources. It preserves existing records and saves JSON evidence
under ignored `artifacts/`. Use `--scenario concurrency`, `scaling` or `recovery`
to run a subset; concurrency also works against Compose. Override `--url` and
`--coordinator` for different forwarded ports. Do not run another load generator
concurrently with these checks.

On SIGTERM, the matcher stops accepting deliveries and lets an active handler
finish and acknowledge before its owning thread closes the Pika connection. Work
that has not started, or cannot finish before the grace deadline, stays unacknowledged
for redelivery. The drain budget is 25 seconds, Gunicorn's grace is 40 seconds and
the pod/Compose grace is 45 seconds. The process regression test holds an active
handler open and verifies this ordering with the real Gunicorn signal path.

For a broker-outage demonstration, scale `statefulset/rabbitmq` to zero, create a
request, and show its `queued: false` response. Scale the StatefulSet back to one
and wait for the sweeper to publish and match it (up to roughly a minute). Do not
remove its PVC or change its Secret. Application logs retain structured retry
events while suppressing Pika's repeated connection tracebacks.

### Storage failure and node recovery

```text
SHARD=1 bash scripts/demo-storage-failure.sh
```

The script shows the cluster before, during and after a storage-node outage.
It scales the chosen shard's primary StatefulSet to zero; the coordinator marks
that node DOWN within about six seconds of missed heartbeats (at once if a read
or write reaches it first) and promotes the
in-sync replica, and reads and writes on the shard keep working. It then scales
the node back to one: the node syncs the writes it missed, rejoins as the
replica (the roles have swapped), and the script reads those writes directly
from the recovered node's own storage. `SHARD` may be 0, 1 or 2 (default 1).
The script uses two temporary request records on that shard and deletes them on
exit, and if it stops early it scales the node back up. It forwards the
coordinator on port 18008, so it can run alongside the two forwards above.

### Losing the leading coordinator

The map and `/cluster` show which coordinator leads. Delete its pod while requests are
being created (`python -m client.load --rate 20 --count 600`):

```bash
kubectl --context emergency-demo -n emergency delete pod coordinator-0
```

Another one leads within a second or two, and no request fails. A forward to
`svc/coordinator` ends if it went to that pod; start it again.
