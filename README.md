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
docker run --rm --network none \
  --mount type=bind,src="$PWD",dst=/xds-relay,readonly \
  --mount type=bind,src="$(go env GOMODCACHE)",dst=/go/pkg/mod,readonly \
  --tmpfs /xds-relay/bin:exec,mode=0755 \
  -e GOPROXY=off -e GOSUMDB=off -e GOTOOLCHAIN=local \
  -e GOFLAGS="-buildvcs=false -race" \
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
