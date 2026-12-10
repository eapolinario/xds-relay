//go:build end2end && docker

package integration

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	bootstrapv3 "github.com/envoyproxy/go-control-plane/envoy/config/bootstrap/v3"
	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	routev3 "github.com/envoyproxy/go-control-plane/envoy/config/route/v3"
	"github.com/envoyproxy/go-control-plane/pkg/cache/types"
	gcpcachev3 "github.com/envoyproxy/go-control-plane/pkg/cache/v3"
	resourcev3 "github.com/envoyproxy/go-control-plane/pkg/resource/v3"
	testresourcev3 "github.com/envoyproxy/go-control-plane/pkg/test/resource/v3"
	"github.com/ghodss/yaml"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
	"pgregory.net/rapid"
)

const (
	propertyEnvoysPerTenant  = 3
	propertyRelayCount       = 3
	propertyTenantCount      = 2
	propertyServiceCount     = 12
	propertyResourceCount    = propertyServiceCount + 1
	propertyBackendRevisions = 3
	propertyEndpointCount    = 4
	propertyAllEndpoints     = 1<<propertyEndpointCount - 1
	propertySentinelIndex    = propertyServiceCount
	propertyMaxBurstGap      = 150 * time.Millisecond
)

// Names interleave with the sentinel when sorted, so subsets exercise keys built from one resource name.
var propertyServiceNames = func() [propertyResourceCount]string {
	var names [propertyResourceCount]string
	names[0], names[1], names[2] = "alpha-property", "mike-property", "yankee-property"
	for i := 3; i < propertyServiceCount; i++ {
		names[i] = fmt.Sprintf("property-service-%02d", i)
	}
	names[propertySentinelIndex] = "sentinel"
	return names
}()

type propertyCommandKind string

const (
	propertyCommandBurst            propertyCommandKind = "publish-burst"
	propertyCommandRestartEnvoy     propertyCommandKind = "restart-envoy"
	propertyCommandRestartRelay     propertyCommandKind = "restart-relay"
	propertyCommandManagementOutage propertyCommandKind = "management-outage"
	propertyCommandStorm            propertyCommandKind = "publish-storm"
	propertyCommandResize           propertyCommandKind = "resize-resources"
)

type propertyDisruption string

const (
	propertyDisruptionNone              propertyDisruption = "none"
	propertyDisruptionRelayCrash        propertyDisruption = "relay-crash"
	propertyDisruptionManagementRestart propertyDisruption = "management-restart"
	propertyDisruptionEnvoyRestart      propertyDisruption = "envoy-restart"
)

type propertyConfig struct {
	active           [propertyServiceCount]bool
	backendRevisions [propertyServiceCount]int
	routesPerService int
	paddingBytes     int
	endpointMask     int
}

func (c propertyConfig) String() string {
	parts := make([]string, 0, propertyServiceCount)
	for service, active := range c.active {
		if active {
			parts = append(parts, fmt.Sprintf("%s@%d", propertyServiceNames[service], c.backendRevisions[service]))
		}
	}
	return fmt.Sprintf("{%s endpoint-mask=%04b routes/service=%d padding/resource=%dB}",
		strings.Join(parts, " "), c.endpointMask, c.routesPerService, c.paddingBytes)
}

type propertyTenantState struct {
	propertyConfig
	version       int
	endpointPorts [propertyResourceCount][propertyEndpointCount]int
}

type propertyCommand struct {
	kind    propertyCommandKind
	target  int
	configs []propertyConfig
	// gaps[i] precedes configs[i+1] in a burst.
	gaps            []time.Duration
	disruption      propertyDisruption
	disruptionAfter int
	disruptionRelay int
	// Storm fields: both tenants cycle through configs every period for duration.
	period          time.Duration
	duration        time.Duration
	disruptionEnvoy int
}

func (c propertyCommand) String() string {
	switch c.kind {
	case propertyCommandBurst:
		return fmt.Sprintf("%s tenant %d: configs=%v gaps=%v disruption=%s after=%d relay=%d",
			c.kind, c.target, c.configs, c.gaps, c.disruption, c.disruptionAfter, c.disruptionRelay)
	case propertyCommandStorm:
		return fmt.Sprintf("%s configs=%v period=%s duration=%s disruption=%s relay=%d envoy=%d",
			c.kind, c.configs, c.period, c.duration, c.disruption, c.disruptionRelay, c.disruptionEnvoy)
	case propertyCommandManagementOutage, propertyCommandResize:
		return fmt.Sprintf("%s starting at tenant %d: %v", c.kind, c.target, c.configs)
	default:
		return fmt.Sprintf("%s %d", c.kind, c.target)
	}
}

type rapidFleetTest struct{ *rapid.T }

func (t rapidFleetTest) TempDir() string {
	t.Helper()
	dir, err := os.MkdirTemp("", "xds-relay-property-")
	if err != nil {
		t.Fatalf("creating property case temp dir: %v", err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Errorf("removing property case temp dir: %v", err)
		}
	})
	return dir
}

func TestEnvoyStateMachineConvergesToControlPlane(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		var initial [propertyTenantCount]propertyConfig
		for i := range initial {
			initial[i] = drawPropertyConfig(t)
		}
		// Short TTLs make lazy cache eviction race with reconnects and origin updates.
		ttl := rapid.SampledFrom([]time.Duration{time.Second, 3 * time.Second, time.Minute}).Draw(t, "relayCacheTTL")
		commands := []propertyCommand{drawPropertyResizeCommand(t)}
		commands = append(commands, rapid.SliceOfN(rapid.Custom(drawPropertyCommand), 1, 8).Draw(t, "commands")...)
		runPropertyTrace(rapidFleetTest{t}, ttl, initial, commands)
	})
}

func drawPropertyConfig(t *rapid.T) propertyConfig {
	config := propertyConfig{
		routesPerService: rapid.SampledFrom([]int{0, 1, 8, 64}).Draw(t, "routesPerService"),
		paddingBytes:     rapid.SampledFrom([]int{0, 1024, 32768}).Draw(t, "paddingBytes"),
		endpointMask:     rapid.IntRange(0, propertyAllEndpoints).Draw(t, "endpointMask"),
	}
	serviceLimit := rapid.SampledFrom([]int{0, 1, 3, propertyServiceCount}).Draw(t, "serviceLimit")
	for i := range serviceLimit {
		config.active[i] = rapid.Bool().Draw(t, "active")
		config.backendRevisions[i] = rapid.IntRange(0, propertyBackendRevisions-1).Draw(t, "backendRevision")
	}
	return config
}

func drawPropertyResizeCommand(t *rapid.T) propertyCommand {
	largeCount := rapid.IntRange(2, propertyServiceCount).Draw(t, "growServices")
	smallCount := rapid.IntRange(1, largeCount-1).Draw(t, "shrinkServices")
	offset := rapid.IntRange(0, propertyServiceCount-1).Draw(t, "serviceOffset")
	config := propertyConfig{
		routesPerService: rapid.SampledFrom([]int{8, 64}).Draw(t, "growRoutes"),
		paddingBytes:     rapid.SampledFrom([]int{0, 1024, 32768}).Draw(t, "resizePadding"),
		endpointMask:     propertyAllEndpoints,
	}
	for i := range largeCount {
		config.active[(offset+i)%propertyServiceCount] = true
		config.backendRevisions[(offset+i)%propertyServiceCount] =
			rapid.IntRange(0, propertyBackendRevisions-1).Draw(t, "resizeBackendRevision")
	}
	command := propertyCommand{
		kind: propertyCommandResize, target: rapid.IntRange(0, propertyTenantCount-1).Draw(t, "resizeTenant"),
		configs: []propertyConfig{{routesPerService: 1}, config},
	}
	for i := smallCount; i < largeCount; i++ {
		config.active[(offset+i)%propertyServiceCount] = false
	}
	config.endpointMask, config.routesPerService = 1, 1
	command.configs = append(command.configs, config)
	config.endpointMask = 0
	command.configs = append(command.configs, config)
	config.routesPerService = 0
	command.configs = append(command.configs, config)
	config.active = command.configs[1].active
	config.endpointMask, config.routesPerService = propertyAllEndpoints-1, 8
	command.configs = append(command.configs, config)
	return command
}

func drawPropertyCommand(t *rapid.T) propertyCommand {
	command := propertyCommand{kind: rapid.SampledFrom([]propertyCommandKind{
		propertyCommandBurst, propertyCommandRestartEnvoy, propertyCommandRestartRelay,
		propertyCommandManagementOutage, propertyCommandStorm,
	}).Draw(t, "kind")}
	switch command.kind {
	case propertyCommandStorm:
		for range rapid.IntRange(2, 4).Draw(t, "stormConfigs") {
			command.configs = append(command.configs, drawPropertyConfig(t))
		}
		command.period = time.Duration(rapid.IntRange(2, 40).Draw(t, "stormPeriodMillis")) * time.Millisecond
		command.duration = time.Duration(rapid.IntRange(1000, 4000).Draw(t, "stormDurationMillis")) * time.Millisecond
		command.disruption = rapid.SampledFrom([]propertyDisruption{
			propertyDisruptionNone, propertyDisruptionRelayCrash, propertyDisruptionEnvoyRestart,
		}).Draw(t, "stormDisruption")
		command.disruptionRelay = rapid.IntRange(0, propertyRelayCount-1).Draw(t, "stormRelay")
		command.disruptionEnvoy = rapid.IntRange(0, propertyTenantCount*propertyEnvoysPerTenant-1).Draw(t, "stormEnvoy")
	case propertyCommandBurst:
		command.target = rapid.IntRange(0, propertyTenantCount-1).Draw(t, "tenant")
		count := rapid.IntRange(1, 5).Draw(t, "burstLength")
		for i := range count {
			command.configs = append(command.configs, drawPropertyConfig(t))
			if i > 0 {
				gap := rapid.IntRange(0, int(propertyMaxBurstGap/time.Millisecond)).Draw(t, "gapMillis")
				command.gaps = append(command.gaps, time.Duration(gap)*time.Millisecond)
			}
		}
		command.disruption = rapid.SampledFrom([]propertyDisruption{
			propertyDisruptionNone, propertyDisruptionRelayCrash, propertyDisruptionManagementRestart,
		}).Draw(t, "disruption")
		command.disruptionAfter = rapid.IntRange(0, count-1).Draw(t, "disruptionAfter")
		command.disruptionRelay = rapid.IntRange(0, propertyRelayCount-1).Draw(t, "disruptionRelay")
	case propertyCommandManagementOutage:
		command.target = rapid.IntRange(0, propertyTenantCount-1).Draw(t, "tenant")
		count := rapid.IntRange(1, propertyTenantCount).Draw(t, "tenantsToUpdate")
		for range count {
			command.configs = append(command.configs, drawPropertyConfig(t))
		}
	case propertyCommandRestartEnvoy:
		command.target = rapid.IntRange(0, propertyTenantCount*propertyEnvoysPerTenant-1).Draw(t, "envoy")
	case propertyCommandRestartRelay:
		command.target = rapid.IntRange(0, propertyRelayCount-1).Draw(t, "relay")
	}
	return command
}

func runPropertyTrace(
	t testHarness, ttl time.Duration, initial [propertyTenantCount]propertyConfig, commands []propertyCommand) {
	passed := false
	t.Cleanup(func() {
		// Rapid checks nonfatal errors before cleanup; surface late process errors without masking a trace failure.
		if passed && t.Failed() {
			t.Fatal("fleet cleanup failed")
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	t.Cleanup(cancel)

	origin := reservePorts(t, 1)
	address := origin[0].Addr().String()
	releasePorts(t, origin)
	management := startManagementServerAt(t, address)
	client := &http.Client{
		Timeout:   2 * time.Second,
		Transport: &http.Transport{DisableKeepAlives: true},
	}
	t.Cleanup(client.CloseIdleConnections)

	relays := make([]*relayInstance, propertyRelayCount)
	for i := range relays {
		relays[i] = startRelayInstanceWithTTL(t, ctx, management.address, ttl)
		relays[i].waitReady(t, ctx, client)
	}

	fleet := make([]propertyTenantFleet, propertyTenantCount)
	for tenant := range fleet {
		for i := range propertyEnvoysPerTenant {
			relayOrder := []*relayInstance{
				relays[i],
				relays[(i+1)%propertyRelayCount],
				relays[(i+2)%propertyRelayCount],
			}
			envoy := startFailoverEnvoy(t, ctx, propertyNodeID(tenant, i), propertyGroup(tenant), relayOrder)
			addPropertyPorts(t, envoy)
			fleet[tenant].relayed = append(fleet[tenant].relayed, envoy)
		}
		fleet[tenant].witness = startWitnessEnvoy(t, ctx, management.address,
			fmt.Sprintf("property-%s-witness", propertyGroup(tenant)), propertyGroup(tenant))
	}

	backends := startPropertyBackends(t)
	var desired [propertyTenantCount]propertyTenantState
	version := 0
	publish := func(tenant int) {
		publishPropertyTenant(t, ctx, management, fleet[tenant].all(), desired[tenant], backends[tenant])
	}
	setDesired := func(tenant int, config propertyConfig) {
		version++
		desired[tenant] = newPropertyTenantState(config, version, backends[tenant])
	}
	restartManagement := func() {
		management.stop(t)
		require.NoError(t, expectTCPState(management.address, false))
		management = startManagementServerAt(t, management.address)
	}
	for tenant, config := range initial {
		setDesired(tenant, config)
		publish(tenant)
	}
	settledAt := time.Now()
	t.Logf("relay cache TTL %s; initial desired state: %v", ttl, desired)
	logPropertyPayloads(t, fleet, desired, backends)
	assertPropertyConvergence(t, ctx, client, relays, fleet, desired, settledAt)

	for step, command := range commands {
		t.Logf("step %d: %s", step+1, command)
		target := command.target
		switch command.kind {
		case propertyCommandResize:
			for _, config := range command.configs {
				setDesired(target, config)
				publish(target)
				settledAt = time.Now()
				logPropertyPayloads(t, fleet, desired, backends)
				assertPropertyConvergence(t, ctx, client, relays, fleet, desired, settledAt)
			}
			continue
		case propertyCommandBurst:
			for i, config := range command.configs {
				if i > 0 {
					sleepContext(t, ctx, command.gaps[i-1])
				}
				setDesired(target, config)
				publish(target)
				if i != command.disruptionAfter {
					continue
				}
				switch command.disruption {
				case propertyDisruptionRelayCrash:
					relay := relays[command.disruptionRelay]
					relay.crash(t, ctx)
					relay.start(t, ctx)
				case propertyDisruptionManagementRestart:
					// A restarted origin has an empty cache until it republishes every tenant.
					restartManagement()
					for tenant := range desired {
						publish(tenant)
					}
				case propertyDisruptionNone:
				}
			}
			if command.disruption == propertyDisruptionRelayCrash {
				relays[command.disruptionRelay].waitReady(t, ctx, client)
			}
		case propertyCommandStorm:
			desired = runPropertyStorm(t, ctx, command, &version, management, fleet, backends, func() {
				switch command.disruption {
				case propertyDisruptionRelayCrash:
					relay := relays[command.disruptionRelay]
					relay.crash(t, ctx)
					relay.start(t, ctx)
				case propertyDisruptionEnvoyRestart:
					tenant, index := command.disruptionEnvoy/propertyEnvoysPerTenant,
						command.disruptionEnvoy%propertyEnvoysPerTenant
					envoy := fleet[tenant].relayed[index]
					stopProcess(t, ctx, envoy.process, syscall.SIGTERM)
					envoy.start(t, ctx)
				case propertyDisruptionNone, propertyDisruptionManagementRestart:
				}
			})
			if command.disruption == propertyDisruptionRelayCrash {
				relays[command.disruptionRelay].waitReady(t, ctx, client)
			}
		case propertyCommandManagementOutage:
			management.stop(t)
			require.NoError(t, expectTCPState(management.address, false))
			for i, config := range command.configs {
				setDesired((target+i)%len(desired), config)
			}
			management = startManagementServerAt(t, management.address)
			for tenant := range desired {
				publish(tenant)
			}
		case propertyCommandRestartEnvoy:
			tenant, index := target/propertyEnvoysPerTenant, target%propertyEnvoysPerTenant
			envoy := fleet[tenant].relayed[index]
			stopProcess(t, ctx, envoy.process, syscall.SIGTERM)
			envoy.start(t, ctx)
		case propertyCommandRestartRelay:
			relay := relays[target]
			relay.crash(t, ctx)
			relay.start(t, ctx)
			relay.waitReady(t, ctx, client)
		default:
			t.Fatalf("unsupported generated command %q", command.kind)
		}
		settledAt = time.Now()
		logPropertyPayloads(t, fleet, desired, backends)
		assertPropertyConvergence(t, ctx, client, relays, fleet, desired, settledAt)
	}
	passed = !t.Failed()
}

// propertyTenantFleet holds relay-connected Envoys and one witness connected directly to the origin.
// The witness attributes a mismatch to the relay when it converges and a relayed Envoy does not.
type propertyTenantFleet struct {
	relayed []*envoyTenant
	witness *envoyTenant
}

func (f propertyTenantFleet) all() []*envoyTenant {
	return append(append([]*envoyTenant(nil), f.relayed...), f.witness)
}

func sleepContext(t testHarness, ctx context.Context, duration time.Duration) {
	t.Helper()
	select {
	case <-ctx.Done():
		t.Fatalf("context ended while waiting: %v", ctx.Err())
	case <-time.After(duration):
	}
}

func addPropertyPorts(t testHarness, envoy *envoyTenant) {
	t.Helper()
	extra := reservePorts(t, propertyResourceCount-len(envoy.ports))
	for _, listener := range extra {
		envoy.ports = append(envoy.ports, portOf(listener))
	}
	releasePorts(t, extra)
}

func startWitnessEnvoy(t testHarness, ctx context.Context, origin, nodeID, group string) *envoyTenant {
	t.Helper()
	_, portString, err := net.SplitHostPort(origin)
	require.NoError(t, err)
	port, err := strconv.Atoi(portString)
	require.NoError(t, err)
	envoy := newEnvoyTenant(t, port, nodeID)
	addPropertyPorts(t, envoy)
	data, err := os.ReadFile(envoy.config)
	require.NoError(t, err)
	data, err = yaml.YAMLToJSON(data)
	require.NoError(t, err)
	var bootstrap bootstrapv3.Bootstrap
	require.NoError(t, protojson.Unmarshal(data, &bootstrap))
	bootstrap.Node.Cluster = group
	// Reconnect quickly after origin restarts; Envoy's default xDS backoff can exceed the convergence bound.
	retry := &corev3.RetryPolicy{RetryBackOff: &corev3.BackoffStrategy{
		BaseInterval: durationpb.New(100 * time.Millisecond),
		MaxInterval:  durationpb.New(time.Second),
	}}
	for _, source := range []*corev3.ConfigSource{
		bootstrap.DynamicResources.CdsConfig, bootstrap.DynamicResources.LdsConfig,
	} {
		source.GetApiConfigSource().GrpcServices[0].GetEnvoyGrpc().RetryPolicy = retry
	}
	data, err = protojson.Marshal(&bootstrap)
	require.NoError(t, err)
	envoy.config = filepath.Join(t.TempDir(), "witness-envoy.json")
	// #nosec G703 -- The path is a fixed name inside the test's temporary directory.
	require.NoError(t, os.WriteFile(envoy.config, data, 0600))
	envoy.start(t, ctx)
	return envoy
}

func propertyGroup(tenant int) string {
	if tenant == 0 {
		return fleetGroupA
	}
	return fleetGroupB
}

func propertyNodeID(tenant, index int) string {
	return fmt.Sprintf("property-%s-%d", propertyGroup(tenant), index)
}

type propertyBackends [propertyResourceCount][propertyBackendRevisions][propertyEndpointCount]*httptest.Server

func startPropertyBackends(t testHarness) [propertyTenantCount]propertyBackends {
	t.Helper()
	var backends [propertyTenantCount]propertyBackends
	for tenant := range backends {
		for service := range backends[tenant] {
			for revision := range backends[tenant][service] {
				for endpoint := range backends[tenant][service][revision] {
					if service == propertySentinelIndex && (revision != 0 || endpoint != 0) {
						continue
					}
					body := propertyBackendBody(tenant, service, revision, endpoint)
					backends[tenant][service][revision][endpoint] = startTestBackend(t, body)
				}
			}
		}
	}
	return backends
}

func newPropertyTenantState(config propertyConfig, version int, backends propertyBackends) propertyTenantState {
	state := propertyTenantState{propertyConfig: config, version: version}
	for service := range state.endpointPorts {
		revision := 0
		if service != propertySentinelIndex {
			revision = config.backendRevisions[service]
		}
		for endpoint, backend := range backends[service][revision] {
			if backend != nil {
				state.endpointPorts[service][endpoint] = portOf(backend.Listener)
			}
		}
	}
	return state
}

func propertyBackendBody(tenant, service, revision, endpoint int) string {
	return fmt.Sprintf("%s/%s/revision-%d/endpoint-%d\n",
		propertyGroup(tenant), propertyServiceNames[service], revision, endpoint)
}

func publishPropertyTenant(
	t testHarness,
	ctx context.Context,
	management *managementServer,
	envoys []*envoyTenant,
	state propertyTenantState,
	backends propertyBackends,
) {
	t.Helper()
	require.NoError(t, setPropertySnapshots(ctx, management, envoys, state, backends))
}

func setPropertySnapshots(
	ctx context.Context,
	management *managementServer,
	envoys []*envoyTenant,
	state propertyTenantState,
	backends propertyBackends,
) error {
	for _, envoy := range envoys {
		resources := propertyResources(envoy, state, backends)
		snapshot, err := gcpcachev3.NewSnapshot(fmt.Sprintf("property-%d", state.version), resources)
		if err != nil {
			return err
		}
		if err := snapshot.Consistent(); err != nil {
			return err
		}
		if err := management.cache.SetSnapshot(ctx, envoy.nodeID, snapshot); err != nil {
			return err
		}
	}
	return nil
}

func propertyResources(
	envoy *envoyTenant, state propertyTenantState, backends propertyBackends,
) map[resourcev3.Type][]types.Resource {
	resources := make(map[resourcev3.Type][]types.Resource)
	for service, active := range state.active {
		if active {
			appendPropertyService(resources, envoy, service, backends[service][state.backendRevisions[service]], state)
		}
	}
	// Keep one named resource so the test keyer can map EDS/RDS watches when app services are empty.
	appendPropertyService(resources, envoy, propertySentinelIndex, backends[propertySentinelIndex][0], state)
	return resources
}

// runPropertyStorm publishes to both tenants from a background goroutine while disrupt runs on
// the test goroutine halfway through. It returns the last state published for each tenant.
func runPropertyStorm(
	t testHarness,
	ctx context.Context,
	command propertyCommand,
	version *int,
	management *managementServer,
	fleet []propertyTenantFleet,
	backends [propertyTenantCount]propertyBackends,
	disrupt func(),
) [propertyTenantCount]propertyTenantState {
	t.Helper()
	stop := make(chan struct{})
	type result struct {
		final     [propertyTenantCount]propertyTenantState
		publishes int
		err       error
	}
	done := make(chan result, 1)
	go func() {
		var r result
		ticker := time.NewTicker(command.period)
		defer ticker.Stop()
		for i := 0; ; i++ {
			tenant := i % propertyTenantCount
			// The test goroutine reads version only after receiving from done.
			*version++
			state := newPropertyTenantState(command.configs[(i/propertyTenantCount)%len(command.configs)],
				*version, backends[tenant])
			if r.err = setPropertySnapshots(ctx, management, fleet[tenant].all(), state, backends[tenant]); r.err != nil {
				done <- r
				return
			}
			r.final[tenant] = state
			r.publishes++
			if i%propertyTenantCount == propertyTenantCount-1 {
				select {
				case <-stop:
					done <- r
					return
				case <-ctx.Done():
					r.err = ctx.Err()
					done <- r
					return
				case <-ticker.C:
				}
			}
		}
	}()
	sleepContext(t, ctx, command.duration/2)
	disrupt()
	sleepContext(t, ctx, command.duration/2)
	close(stop)
	r := <-done
	require.NoError(t, r.err)
	t.Logf("storm published %d tenant snapshots; final: %v", r.publishes, r.final)
	return r.final
}

func appendPropertyService(
	resources map[resourcev3.Type][]types.Resource,
	envoy *envoyTenant,
	service int,
	backends [propertyEndpointCount]*httptest.Server,
	state propertyTenantState,
) {
	name := propertyServiceNames[service]
	metadata := propertyMetadata(state)
	cluster := testresourcev3.MakeCluster(testresourcev3.Xds, name)
	cluster.Metadata = metadata
	endpoint := testresourcev3.MakeEndpoint(name, 1)
	endpoint.Endpoints[0].LbEndpoints = nil
	mask, routeCount := state.endpointMask, state.routesPerService
	if service == propertySentinelIndex {
		mask, routeCount = 1, 1
	}
	for i, backend := range backends {
		if mask&(1<<i) != 0 {
			host := testresourcev3.MakeEndpoint(name, checkedPort(portOf(backend.Listener))).Endpoints[0].LbEndpoints[0]
			host.Metadata = metadata
			endpoint.Endpoints[0].LbEndpoints = append(endpoint.Endpoints[0].LbEndpoints, host)
		}
	}
	route := testresourcev3.MakeRouteConfig(name+"-route", name)
	route.Metadata = metadata
	base := route.VirtualHosts[0].Routes[0]
	route.VirtualHosts[0].Routes = nil
	for i := 1; i < routeCount; i++ {
		extra := proto.Clone(base).(*routev3.Route)
		extra.Match.PathSpecifier = &routev3.RouteMatch_Prefix{Prefix: fmt.Sprintf("/payload-%03d/", i)}
		route.VirtualHosts[0].Routes = append(route.VirtualHosts[0].Routes, extra)
	}
	if routeCount > 0 {
		route.VirtualHosts[0].Routes = append(route.VirtualHosts[0].Routes, base)
	}
	listener := testresourcev3.MakeRouteHTTPListener(testresourcev3.Xds, name+"-listener",
		checkedPort(envoy.ports[service]), name+"-route")
	listener.Metadata = metadata
	resources[resourcev3.ClusterType] = append(resources[resourcev3.ClusterType],
		cluster)
	resources[resourcev3.EndpointType] = append(resources[resourcev3.EndpointType],
		endpoint)
	resources[resourcev3.RouteType] = append(resources[resourcev3.RouteType],
		route)
	resources[resourcev3.ListenerType] = append(resources[resourcev3.ListenerType],
		listener)
}

func propertyMetadata(state propertyTenantState) *corev3.Metadata {
	return &corev3.Metadata{FilterMetadata: map[string]*structpb.Struct{
		"xds-relay-property": {Fields: map[string]*structpb.Value{
			"generation": structpb.NewStringValue(strconv.Itoa(state.version)),
			"padding":    structpb.NewStringValue(strings.Repeat("x", state.paddingBytes)),
		}},
	}}
}

func logPropertyPayloads(
	t testHarness, fleet []propertyTenantFleet, desired [propertyTenantCount]propertyTenantState,
	backends [propertyTenantCount]propertyBackends,
) {
	t.Helper()
	for tenant, state := range desired {
		resources := propertyResources(fleet[tenant].witness, state, backends[tenant])
		sizes := make(map[string]int)
		for kind, entries := range resources {
			for _, entry := range entries {
				sizes[kind] += proto.Size(entry)
			}
		}
		t.Logf("tenant %d generation %d: %d resources/type; protobuf resource bytes by type: %v; %s",
			tenant, state.version, len(resources[resourcev3.ClusterType]), sizes, state.propertyConfig)
	}
}

func assertPropertyConvergence(
	t testHarness,
	ctx context.Context,
	client *http.Client,
	relays []*relayInstance,
	fleet []propertyTenantFleet,
	desired [propertyTenantCount]propertyTenantState,
	started time.Time,
) {
	t.Helper()
	processes := make([]*managedProcess, 0, len(relays)+propertyTenantCount*(propertyEnvoysPerTenant+1))
	for _, relay := range relays {
		processes = append(processes, relay.process)
	}
	for _, tenant := range fleet {
		for _, envoy := range tenant.all() {
			processes = append(processes, envoy.process)
		}
	}
	observations := make(map[string]propertyConvergenceObservation)

	// check reports the first divergent Envoy. Rapid matches failures by text, so the
	// returned error names stable node IDs while port-bearing detail is logged separately.
	check := func() (error, error) {
		samples := samplePropertyFleet(client, fleet, desired)
		var firstSummary, firstDetail error
		recordError := func(summary, detail error) {
			if firstSummary == nil {
				firstSummary, firstDetail = summary, detail
			}
		}
		for tenant, members := range fleet {
			witness := samples[members.witness.nodeID]
			for _, envoy := range members.all() {
				sample := samples[envoy.nodeID]
				switch {
				case sample.err != nil:
					delete(observations, envoy.nodeID)
					recordError(fmt.Errorf("%s differs from desired state", envoy.nodeID), sample.err)
				case witness.err == nil && sample.fingerprint != witness.fingerprint:
					delete(observations, envoy.nodeID)
					recordError(fmt.Errorf("%s applied config differs from direct witness", envoy.nodeID),
						fmt.Errorf("tenant %d generation %d: %x vs witness %x",
							tenant, desired[tenant].version, sample.fingerprint, witness.fingerprint))
				default:
					observation := observations[envoy.nodeID]
					if !observation.matched {
						observations[envoy.nodeID] = propertyConvergenceObservation{
							firstMatch: sample.observedAt.Sub(started), matched: true,
						}
					}
				}
			}
		}
		return firstSummary, firstDetail
	}

	var lastDetail error
	defer func() {
		if lastDetail != nil {
			t.Logf("last convergence mismatch: %v", lastDetail)
			logRelayCaches(t, client, relays)
		}
	}()
	convergenceCtx, cancel := context.WithDeadline(ctx, started.Add(propertyConvergenceBound))
	defer cancel()
	waitUntil(t, convergenceCtx, "all Envoys converging to control-plane model", processes, func() error {
		summary, detail := check()
		lastDetail = detail
		return summary
	})
	elapsed := time.Since(started)
	spread := propertyObservationSpread(observations)
	t.Logf("fleet coherent: elapsed=%s/%s observed spread=%s/%s observations=%v",
		elapsed, propertyConvergenceBound, spread, propertySpreadBound, observations)
	require.LessOrEqual(t, elapsed, propertyConvergenceBound, "fleet exceeded convergence budget after action completed")
	require.LessOrEqual(t, spread, propertySpreadBound, "fleet exceeded observed matching-run spread budget")

	for sample := 0; sample < propertyStabilitySamples; sample++ {
		if summary, detail := check(); summary != nil {
			t.Logf("stability mismatch: %v", detail)
			t.Fatalf("%v after convergence", summary)
		}
		if sample != propertyStabilitySamples-1 {
			sleepContext(t, ctx, propertyStabilityGap)
		}
	}
}

func logRelayCaches(t testHarness, client *http.Client, relays []*relayInstance) {
	t.Helper()
	for i, relay := range relays {
		_, body, err := readHTTP(client, http.MethodGet, relay.adminURL+"/cache/keys")
		if err != nil {
			t.Logf("relay %d cache keys unavailable: %v", i, err)
			continue
		}
		t.Logf("relay %d cache keys: %s", i, strings.Join(strings.Fields(string(body)), " "))
	}
}

func expectPropertyEnvoyState(
	client *http.Client,
	envoy *envoyTenant,
	tenant int,
	desired propertyTenantState,
) (propertyAppliedConfig, error) {
	applied, err := readPropertyAppliedConfig(client, envoy)
	if err != nil {
		return nil, err
	}
	if err := applied.expectModel(desired); err != nil {
		return nil, err
	}
	for service, active := range desired.active {
		port := envoy.ports[service]
		if !active {
			if err := expectTCPState(fmt.Sprintf("127.0.0.1:%d", port), false); err != nil {
				return nil, err
			}
			continue
		}
		if desired.routesPerService == 0 || desired.endpointMask == 0 {
			wantStatus := http.StatusServiceUnavailable
			if desired.routesPerService == 0 {
				wantStatus = http.StatusNotFound
			}
			url := fmt.Sprintf("http://127.0.0.1:%d/", port)
			if err := expectHTTPStatus(client, http.MethodGet, url, wantStatus); err != nil {
				return nil, err
			}
			continue
		}
		url := fmt.Sprintf("http://127.0.0.1:%d/", port)
		if err := expectPropertyBackendResponse(client, url, tenant, service, desired); err != nil {
			return nil, err
		}
		if desired.routesPerService > 1 {
			for _, route := range []int{1, desired.routesPerService - 1} {
				url := fmt.Sprintf("http://127.0.0.1:%d/payload-%03d/probe", port, route)
				if err := expectPropertyBackendResponse(client, url, tenant, service, desired); err != nil {
					return nil, err
				}
			}
		}
	}
	err = expectUpstreamResponse(client, envoy.ports[propertySentinelIndex],
		propertyBackendBody(tenant, propertySentinelIndex, 0, 0))
	return applied, err
}

func expectPropertyBackendResponse(
	client *http.Client, url string, tenant, service int, desired propertyTenantState,
) error {
	status, body, err := readHTTP(client, http.MethodGet, url)
	if err != nil {
		return err
	}
	if status == http.StatusOK {
		for endpoint := range propertyEndpointCount {
			if desired.endpointMask&(1<<endpoint) != 0 &&
				string(body) == propertyBackendBody(tenant, service, desired.backendRevisions[service], endpoint) {
				return nil
			}
		}
	}
	return fmt.Errorf("%s returned %d %q, want an active backend endpoint from mask %04b",
		url, status, body, desired.endpointMask)
}
