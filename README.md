# xds-relay
Caching, aggregation, and relaying for xDS compliant clients and origin servers

The relay supports state-of-the-world xDS v3 only; v2, delta xDS, and fetch
are not supported. This is a compatibility break: the current
`go-control-plane` release no longer includes the v2 server/cache APIs, so
upgrading it while retaining v2 service support would require keeping the old
dependency line or writing a separate v2 server adapter.

Before upgrading a deployment, move Envoy clients and management-server
configuration to xDS v3. For example, use the v3 resource URLs
`type.googleapis.com/envoy.config.cluster.v3.Cluster` and
`type.googleapis.com/envoy.config.listener.v3.Listener`, and set the Envoy
bootstrap's resource and transport API versions to `V3`. Delta xDS and REST
fetch are also not relay-supported; use state-of-the-world streaming services.
With the updated Envoy API, admin cache dumps may include the additional null
`ListenerSpecifier` field on listener resources.

## Contact

* [Slack](https://envoyproxy.slack.com/): Slack, to get invited go [here](https://envoyslack.cncf.io).
  Please join the `#xds-relay` channel for communication regarding this project.

## Contributing

To get started:

* [Contributing guide](CONTRIBUTING.md)

### Development environment

Run `nix develop` to enter the Go development shell. The committed `flake.lock`
and nixpkgs revisions pin Go, make, protobuf, lint, formatting, and shell-checking
tools. Nix must have the `nix-command` and `flakes` features enabled.

If you use direnv with nix-direnv, `direnv allow` optionally loads the same shell.
This is a development environment, not a sandboxed Nix build of the application;
Go downloads modules using the committed `go.mod` and `go.sum`.
Run `make unit` and `make compile` inside the shell. `make compile-protos`
uses the shell's `protoc` and installs the pinned Go generators into `bin/`.

### Synchronization property tests

The unit suite uses Rapid and Go's `testing/synctest` to generate and shrink
orchestrator schedules. Commands subscribe/cancel downstream watches, publish
responses, hold/release upstream writes, and evict cache entries across two keys.
An independent model checks cache contents, stream ownership, subscription
membership, downstream delivery, and watch closure after every command.
Held writes can outlive several replacement streams. Explicit eviction exercises
the shared TTL/LRU cleanup callback, not the TTL clock or LRU selection policy.
The tests use real orchestrator, cache, and watch implementations with a controlled
upstream and cache-write gates; they do not simulate gRPC or Envoy scheduling.

Run a larger race-enabled campaign in the development shell:

```sh
go test -race -count=1 ./internal/app/orchestrator \
  -run TestUpstreamSynchronizationProperties -rapid.checks=10000
```

Failures report a seed and save a shrunk case under the package's
`testdata/rapid/` directory. Replay with `-rapid.seed=<reported-seed>` or
`-rapid.failfile=<reported-path>`, using the same test selector.

Run `make integration-tests` to build the CLI tools and test configuration,
upstream discovery, and shutdown. For the Envoy end-to-end test, Docker must
be available; populate the Go module cache and create the `bin/` mountpoint
first, then run:

```sh
go mod download
make build-e2e-tests-docker-image
make setup
mkdir -p testdata/rapid
docker run --rm --network none \
  --mount type=bind,src="$PWD",dst=/xds-relay,readonly \
  --mount type=bind,src="$(go env GOMODCACHE)",dst=/go/pkg/mod,readonly \
  --mount type=bind,src="$PWD/testdata/rapid",dst=/xds-relay/testdata/rapid \
  --tmpfs /xds-relay/bin:exec,mode=0755 \
  -e GOPROXY=off -e GOSUMDB=off -e GOTOOLCHAIN=local \
  -e GOFLAGS="-buildvcs=false -race" \
  -e RAPID_CHECKS -e RAPID_SEED -e RAPID_FAILFILE \
  xds-relay-e2e make e2e-tests
```

The isolated tests exercise v3 discovery, cache fanout, traffic through Envoy,
and admin readiness and shutdown; v2 discovery is rejected. A two-Envoy
resilience scenario uses identical resource names under separate node keys,
changes one backend, restarts an Envoy entirely from cache during a management
server outage, then verifies automatic recovery, resource removal/re-addition,
and downstream reconnects. The other Envoy's traffic is checked continuously
for failures or cross-node leakage throughout the scenario.

A fleet scenario runs **three relay processes and six Envoy processes**, with
priority-based relay failover. It crashes two relays in succession, including
one during a management-server outage, checks migration onto the surviving
relay and cached discovery, then cold-starts the failed relays and verifies
fleet-wide convergence after resource removal and re-addition. Background
traffic for the unaffected group must remain correct throughout.

[Rapid](https://pkg.go.dev/pgregory.net/rapid) generates state-machine traces
with tenant configuration changes (including zero application services),
Envoy and relay restarts, and control-plane outages. The test compares each
Envoy's active resources and HTTP responses against the independent desired-state
model and checks stability after convergence.

The property fleet has three relays and eight Envoys: three relay-connected
Envoys and one direct-to-origin witness per tenant. Each trace generates a
checkpointed resize sequence plus 1-8 additional commands, cache TTLs of
1s/3s/1m, bursts of 1-5 updates with 0-150ms gaps,
and publication storms targeting 2-40ms intervals for 1-4s. Snapshot construction
and delivery can make the actual publication interval longer.

Generated snapshots vary independently between zero and twelve application
services (plus an always-present sentinel), 0/1/8/64 routes per service, and
0/1/32 KiB of metadata padding per cluster/route/listener resource and per EDS
endpoint. CDS, EDS, RDS, and LDS all vary in resource count and bytes.
Application services also vary their membership in a pool of four real backend
endpoints independently of service count.
The sentinel always retains one endpoint and one route. This is not a
high-endpoint-count or message-size-limit test.
The test logs actual serialized protobuf resource bytes per xDS type
(excluding response envelopes) at each convergence checkpoint.
`TestEnvoyFleetPayloadBounds` also forces largest-to-smallest and
smallest-to-largest transitions, independently of Rapid's random choices.

All eight Envoys are sampled concurrently through `/config_dump?include_eds`.
Within each tenant, normalized active CDS/EDS/RDS/LDS resource bodies must
match the witness, and each instance must match the desired resource sets,
generation metadata, padding, route counts, backend responses, and removed
listener sockets. Only validated process-local listener ports are normalized;
endpoint addresses and filter/route content remain significant. EDS endpoint
sets are order-independent; route order remains significant. Dump versions,
timestamps, warming/draining resources, and bootstrap resources are excluded.
Fresh HTTP connections also exercise the first and last additional route.

After each generated action finishes (including its publications and restart
operations), all Envoys must match within **15s**, with at most **5s observed
spread** between their matching-run start samples. A mismatch resets that
Envoy's matching-run timestamp. Five additional successful fleet samples,
125ms apart, check for late regressions. These are local test budgets, not
production SLAs: sampling, HTTP, parsing, and scheduling overhead count toward
the measurements, and no atomic cross-Envoy snapshot or exact worker activation
time is available. The bounds exclude the action itself, including origin
outages and publication storms; they assert recovery after quiescence rather
than delivery of every intermediate update.

`make e2e-tests` runs five traces by default. Set `RAPID_CHECKS` for more
(for long runs, pass `E2E_TEST_TIMEOUT=20m` to `make`). Rapid shrinks failing
traces and prints the failure seed; set `RAPID_CHECKS=1` and `RAPID_SEED` to
retry that case, or set `RAPID_FAILFILE` to replay the smaller trace saved under
`testdata/rapid/` on a writable run.

### Correctness properties and xDS API boundary

Every fleet trace checks empty application state, service growth, service
shrinkage, endpoint removal down to zero, removal of every route, and re-addition
of services/routes with a different endpoint subset. It checks each of these
states before continuing, so a burst cannot hide a missing removal. The model
requires exact EDS endpoint addresses/ports as well as CDS/EDS/RDS/LDS resource
sets. Backend response bodies identify the tenant, service, revision, and endpoint:
traffic from a removed endpoint or the wrong tenant is a correctness failure.
Zero endpoints must yield HTTP 503; zero routes must yield HTTP 404.

`TestXdsSotWResourceMembership` independently exercises all four registered
v3 state-of-the-world streaming APIs. Each generated trace grows, shrinks,
re-adds, and finally deletes every resource, with independent CDS/EDS/RDS/LDS
counts between 0 and 12 and changing resource membership and payloads.
Two relay subscribers and one direct-origin subscriber must receive exactly
the published protobuf resources: no lost, duplicated, stale, or retained
deleted items. The test ACKs responses and reconnects a relay subscriber after
every update to check the cache, including empty sets. CDS/LDS use wildcard
subscriptions; EDS/RDS explicitly subscribe to the generated name universe.
An identical retransmission of the last accepted response is ACKed and checked,
but does not satisfy the next checkpoint. Changed same-version payloads and
regressions behind the last accepted version fail; version strings themselves
are treated as opaque, not lexically or numerically ordered.
This protocol-level test uses independent resource bags, not an Envoy-valid
cross-type dependency graph; the fleet property covers applied configurations.

`TestSotWSubscriptionGrowthPreservesExistingResources` covers explicit EDS and
RDS subscription expansion (`[A] -> [A, B]`) when both requests map to the same
aggregated key: the relay supersedes the upstream stream with the union of
subscribed names, serves newly subscribed names immediately at the current
version (and from cache for later subscribers), preserves existing resources,
and filters responses per downstream watch so narrower subscribers receive only
their requested subset.

| API surface | Coverage |
| --- | --- |
| v3 SotW CDS, EDS, RDS, LDS streams | Generated exact resource/content checks, subscription growth, and real-Envoy convergence |
| Fetch and delta methods for those four services | Must return `Unimplemented` |
| ADS, LEDS, SRDS, VHDS, SDS, RTDS, ECDS methods | Not registered; must return `Unimplemented` |

This covers the relay's supported discovery methods and these explicit unsupported
boundaries, not the entire Envoy xDS schema. It does not claim support for every
resource type, transport, field, extension, or NACK/retry policy.

Rapid generates and shrinks resource counts, memberships, payload profiles, and
command sequences; seeds/failure files make them replayable. Oracle tests deliberately
corrupt responses to verify that lost, duplicate, retained, and changed resources
are rejected for every supported type. Those are mutation checks, not newly found
production bugs. Separately, the deterministic stale-upstream regression reproduced
a real old-worker overwrite; the in-process synchronization property in the PR stack
detects and shrinks that failure when its ownership guard is removed. Passing
generated real-Envoy traces must not be reported as discovering that original bug.

## Example

In this example we're going to run an instance of a management server that emits xDS data every 10 seconds which will be relayed by an instance of `xds-relay` to 2 instances of envoy.

The goal of this example is to have the envoy instances mapped to the same key in `xds-relay`, namely the cache key `staging_cds`.

### Requirements

- envoy present in the PATH (Go to https://www.getenvoy.io/ and follow the guide on how to install an envoy version)
- [jq](https://stedolan.github.io/jq/)
- [curl](https://curl.haxx.se/)

### Steps

#### Management Server
First build the example management server:

    make build-example-management-server
    
This will produce a binary called `example-management-server` under the `bin` directory. This binary runs a simple management server based on `go-control-plane` `SnapshotCache`. It produces a batch of xDS data with a random version every 10 seconds.

Open a window on your terminal and simply run:

    ./bin/example-management-server

#### xds-relay instance
Next step is to configure the `xds-relay` server. For that we need to provide 2 files: 
  - an aggregation rules file
  - a bootstrap file
  
You'll find one example of each file in the `example/config-files` directory, `aggregation-rules.yaml` and `xds-relay-bootstrap.yaml` respectively.

You're now ready to run `xds-relay` locally. Open another window in your terminal and run:

    ./bin/xds-relay -a example/config-files/aggregation-rules.yaml -c example/config-files/xds-relay-bootstrap.yaml -m serve

#### Two envoy instances
As a final step, it's time to connect 2 envoy clients to `xds-relay`. If you do not have envoy installed, you can use [getenvoy](https://www.getenvoy.io/install/envoy/) to install the binary for your OS. You're going to find 2 files named `envoy-bootstrap-1.yaml` and `envoy-bootstrap-2.yaml` that we're going to use to connect the envoy instances to `xds-relay`. Open 2 terminal windows and run:

    envoy --base-id 0 -c example/config-files/envoy-bootstrap-1.yaml # on the first window
    envoy --base-id 1 -c example/config-files/envoy-bootstrap-2.yaml # on the second window

And voilà! You should be seeing logs flowing in both the terminal window where you're running `xds-relay` and on each of the envoy ones. 

### How to validate that `xds-relay` is working?

We expose the contents of the cache in `xds-relay` via an endpoint, so we can use that to verify what are the contents of the cache for the keys being requested by the two envoy clients:

    curl -s 0:6070/cache/staging_cds | jq '(.Cache[0].Resp.Resources.Clusters | map({"name": .name})) as $resp_clusters | (.Cache[0].Requests | map({"version_info": .version_info, "node.id": .node.id, "node.cluster": .node.cluster})) as $reqs | {"response": {"version": .Cache[0].Resp.VersionInfo, "clusters": $resp_clusters}, "requests": $reqs}'

Sample result:

``` shellsession
❯ curl -s 0:6070/cache/staging_cds | jq '(.Cache[0].Resp.Resources.Clusters | map({"name": .name})) as $resp_clusters | (.Cache[0].Requests | map({"version_info": .version_info, "node.id": .node.id, "node.cluster": .node.cluster})) as $reqs | {"response": {"version": .Cache[0].Resp.VersionInfo, "clusters": $resp_clusters}, "requests": $reqs}'
{
  "response": {
    "version": "v66936",
    "clusters": [
      {
        "name": "cluster-v66936-0"
      },
      {
        "name": "cluster-v66936-1"
      },
      {
        "name": "cluster-v66936-2"
      }
    ],
    "requests": [
      {
        "version_info": "v66936",
        "node.id": "envoy-client-1",
        "node.cluster": "staging"
      },
      {
        "version_info": "v66936",
        "node.id": "envoy-client-2",
        "node.cluster": "staging"
      }
    ]
  }
}
```

Envoy also exposes an endpoint that lets us investigate what's the current state of the configuration data. If we focus solely on the dynamic cluster information being relayed by `xds-relay`, we can use curl to inspect the envoys by running: 

    curl -s 0:19000/config_dump | jq '.configs | (.[1].dynamic_active_clusters | map({"version": .version_info, "cluster": .cluster.name})) as $clusters | {"clusters": $clusters}'

Sample result:

``` shellsession
❯ curl -s 0:19000/config_dump | jq '.configs | (.[1].dynamic_active_clusters | map({"version": .version_info, "cluster": .cluster.name})) as $clusters | {"clusters": $clusters}'
{
  "clusters": [
    {
      "version": "v56870",
      "cluster": "cluster-v56870-0"
    },
    {
      "version": "v56870",
      "cluster": "cluster-v56870-1"
    },
    {
      "version": "v56870",
      "cluster": "cluster-v56870-2"
    }
  ]
}
```

This is a gif of a tmux session demonstrating this example:

![demo](example/xds-relay-demo.gif)
