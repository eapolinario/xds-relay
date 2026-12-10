//go:build end2end && docker

package integration

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	bootstrapv3 "github.com/envoyproxy/go-control-plane/envoy/config/bootstrap/v3"
	clusterv3 "github.com/envoyproxy/go-control-plane/envoy/config/cluster/v3"
	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"

	// Register the HTTP/2 Any in the shared Envoy bootstrap.
	_ "github.com/envoyproxy/go-control-plane/envoy/extensions/upstreams/http/v3"
	typev3 "github.com/envoyproxy/go-control-plane/envoy/type/v3"
	resourcev3 "github.com/envoyproxy/go-control-plane/pkg/resource/v3"
	testresourcev3 "github.com/envoyproxy/go-control-plane/pkg/test/resource/v3"
	"github.com/ghodss/yaml"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const (
	fleetGroupA = "fleet-a"
	fleetGroupB = "fleet-b"
)

func TestThreeRelaysSixEnvoysFailoverAndRecovery(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	const (
		blueBody  = "fleet-a/blue\n"
		greenBody = "fleet-a/green\n"
		bBody     = "fleet-b\n"
	)
	blue := startTestBackend(t, blueBody)
	green := startTestBackend(t, greenBody)
	bBackend := startTestBackend(t, bBody)
	management := startManagementServer(t)
	client := &http.Client{
		Timeout:   500 * time.Millisecond,
		Transport: &http.Transport{DisableKeepAlives: true},
	}
	t.Cleanup(client.CloseIdleConnections)

	var relays []*relayInstance
	for range 3 {
		relays = append(relays, startRelayInstance(t, ctx, management.address))
	}
	for _, relay := range relays {
		relay.waitReady(t, ctx, client)
	}
	var aEnvoys, bEnvoys []*envoyTenant
	for i := range relays {
		order := []*relayInstance{relays[i], relays[(i+1)%3], relays[(i+2)%3]}
		aEnvoys = append(aEnvoys, startFailoverEnvoy(t, ctx, fmt.Sprintf("node-a-%d", i), fleetGroupA, order))
		bEnvoys = append(bEnvoys, startFailoverEnvoy(t, ctx, fmt.Sprintf("node-b-%d", i), fleetGroupB, order))
	}
	publishFleet(t, ctx, management, aEnvoys, "initial", blue, 2)
	publishFleet(t, ctx, management, bEnvoys, "initial", bBackend, 2)
	waitForFleet(t, ctx, client, aEnvoys, blueBody, 2)
	waitForFleet(t, ctx, client, bEnvoys, bBody, 2)
	for _, relay := range relays {
		waitForRelayWatches(t, ctx, client, relay, map[string]int{fleetGroupA: 1, fleetGroupB: 1})
	}
	waitForOriginStreams(t, ctx, management, resourcev3.ClusterType, 6)
	waitForOriginStreams(t, ctx, management, resourcev3.ListenerType, 6)
	for _, envoy := range bEnvoys {
		monitorTenantTraffic(t, ctx, client, envoy, bBody)
	}
	t.Log("phase 1: three independent relays each serve one Envoy from each of two isolated aggregation groups")

	publishFleet(t, ctx, management, aEnvoys, "cutover", green, 2)
	waitForFleet(t, ctx, client, aEnvoys, greenBody, 2)
	waitForFleet(t, ctx, client, bEnvoys, bBody, 2)
	relays[0].crash(t, ctx)
	waitForRelayWatches(t, ctx, client, relays[1], map[string]int{fleetGroupA: 2, fleetGroupB: 2})
	waitForOriginStreams(t, ctx, management, resourcev3.ClusterType, 4)
	publishFleet(t, ctx, management, aEnvoys, "after-relay-loss", blue, 2)
	waitForFleet(t, ctx, client, aEnvoys, blueBody, 2)
	waitForFleet(t, ctx, client, bEnvoys, bBody, 2)
	t.Log("phase 2: relay 1 crashes; its Envoys migrate to relay 2 and receive a subsequent endpoint update")

	management.stop(t)
	require.NoError(t, expectTCPState(management.address, false))
	relays[1].crash(t, ctx)
	waitForRelayWatches(t, ctx, client, relays[2], map[string]int{fleetGroupA: 3, fleetGroupB: 3})
	waitForFleet(t, ctx, client, aEnvoys, blueBody, 2)
	waitForFleet(t, ctx, client, bEnvoys, bBody, 2)
	aNode := &corev3.Node{Id: "late-a", Cluster: fleetGroupA}
	bNode := &corev3.Node{Id: "late-b", Cluster: fleetGroupB}
	aObserver, closeA := openClusterClient(t, ctx, relays[2].address(), aNode)
	bObserver, closeB := openClusterClient(t, ctx, relays[2].address(), bNode)
	ackTenantClusters(t, ctx, aObserver, aNode, "after-relay-loss", "service", "retired")
	ackTenantClusters(t, ctx, bObserver, bNode, "initial", "service", "retired")
	require.NoError(t, expectTCPState(management.address, false))
	t.Log("phase 3: origin and relay 2 are offline; all six Envoys use relay 3 and late clients receive cached CDS")

	management = startManagementServerAt(t, management.address)
	publishFleet(t, ctx, management, aEnvoys, "recovered", green, 1)
	publishFleet(t, ctx, management, bEnvoys, "recovered", bBackend, 2)
	waitForFleet(t, ctx, client, aEnvoys, greenBody, 1)
	waitForFleet(t, ctx, client, bEnvoys, bBody, 2)
	ackTenantClusters(t, ctx, aObserver, aNode, "recovered", "service")
	ackTenantClusters(t, ctx, bObserver, bNode, "recovered", "service", "retired")
	waitForRelayWatches(t, ctx, client, relays[2], map[string]int{fleetGroupA: 4, fleetGroupB: 4})
	waitForOriginStreams(t, ctx, management, resourcev3.ClusterType, 2)
	waitForOriginStreams(t, ctx, management, resourcev3.ListenerType, 6)
	closeA()
	closeB()
	waitForRelayWatches(t, ctx, client, relays[2], map[string]int{fleetGroupA: 3, fleetGroupB: 3})
	t.Log("phase 4: origin recovers; six Envoys share two upstream CDS streams and remove only group A's retired service")

	for _, relay := range relays[:2] {
		relay.start(t, ctx)
		relay.waitReady(t, ctx, client)
	}
	for i, envoy := range aEnvoys[:2] {
		stopProcess(t, ctx, envoy.process, syscall.SIGTERM)
		envoy.start(t, ctx)
		waitForRelayWatches(t, ctx, client, relays[i], map[string]int{fleetGroupA: 1})
	}
	waitForFleet(t, ctx, client, aEnvoys, greenBody, 1)
	for _, relay := range relays {
		require.NoError(t, expectCacheVersion(client, relay.adminURL, fleetGroupA+"_cds", "recovered"))
	}
	publishFleet(t, ctx, management, aEnvoys, "final", blue, 2)
	waitForFleet(t, ctx, client, aEnvoys, blueBody, 2)
	waitForFleet(t, ctx, client, bEnvoys, bBody, 2)
	for _, relay := range relays {
		waitUntil(t, ctx, "relay convergence", []*managedProcess{relay.process}, func() error {
			return expectCacheVersion(client, relay.adminURL, fleetGroupA+"_cds", "final")
		})
	}
	t.Log("phase 5: both crashed relays cold-start; all three relays and six Envoys converge after resources are re-added")
}

type relayInstance struct {
	grpcPort int
	adminURL string
	config   string
	process  *managedProcess
}

func startRelayInstance(t testHarness, ctx context.Context, origin string) *relayInstance {
	t.Helper()
	return startRelayInstanceWithTTL(t, ctx, origin, 0)
}

func startRelayInstanceWithTTL(t testHarness, ctx context.Context, origin string, ttl time.Duration) *relayInstance {
	t.Helper()
	grpcListener, adminListener := reservePorts(t, 1), reservePorts(t, 1)
	grpcPort, adminPort := portOf(grpcListener[0]), portOf(adminListener[0])
	relay := &relayInstance{
		grpcPort: grpcPort,
		adminURL: fmt.Sprintf("http://127.0.0.1:%d", adminPort),
		config:   writeRelayConfigWithTTL(t, origin, grpcPort, adminPort, ttl),
	}
	releasePorts(t, grpcListener)
	releasePorts(t, adminListener)
	relay.start(t, ctx)
	return relay
}

func (r *relayInstance) address() string {
	return fmt.Sprintf("127.0.0.1:%d", r.grpcPort)
}

func (r *relayInstance) start(t testHarness, ctx context.Context) {
	t.Helper()
	// #nosec G204 -- The executable and bootstrap path are fixed or generated by the test.
	r.process = startProcess(t, exec.CommandContext(ctx, filepath.Join("bin", "xds-relay"),
		"-c", r.config, "-a", "integration/testdata/keyer_configuration_multirelay.yaml", "-l", "info"))
}

func (r *relayInstance) waitReady(t testHarness, ctx context.Context, client *http.Client) {
	t.Helper()
	waitUntil(t, ctx, "relay readiness", []*managedProcess{r.process}, func() error {
		if err := expectHTTPStatus(client, http.MethodGet, r.adminURL+"/ready", http.StatusOK); err != nil {
			return err
		}
		return expectTCPState(r.address(), true)
	})
}

func (r *relayInstance) crash(t testHarness, ctx context.Context) {
	t.Helper()
	require.NoError(t, r.process.cmd.Process.Kill())
	select {
	case <-r.process.done:
		require.Error(t, r.process.waitErr, "a killed relay must not exit successfully")
	case <-ctx.Done():
		t.Fatal("timed out waiting for crashed relay")
	}
	require.NoError(t, expectTCPState(r.address(), false))
}

func startFailoverEnvoy(
	t testHarness, ctx context.Context, nodeID, group string, relays []*relayInstance,
) *envoyTenant {
	t.Helper()
	envoy := newEnvoyTenant(t, relays[0].grpcPort, nodeID)
	data, err := os.ReadFile(envoy.config)
	require.NoError(t, err)
	data, err = yaml.YAMLToJSON(data)
	require.NoError(t, err)
	var bootstrap bootstrapv3.Bootstrap
	require.NoError(t, protojson.Unmarshal(data, &bootstrap))
	bootstrap.Node.Cluster = group
	cluster := bootstrap.StaticResources.Clusters[0]
	cluster.ConnectTimeout = durationpb.New(250 * time.Millisecond)
	cluster.LoadAssignment.Endpoints = nil
	priority := uint32(0)
	for _, relay := range relays {
		assignment := testresourcev3.MakeEndpoint(cluster.GetName(), checkedPort(relay.grpcPort))
		assignment.Endpoints[0].Priority = priority
		cluster.LoadAssignment.Endpoints = append(cluster.LoadAssignment.Endpoints, assignment.Endpoints[0])
		priority++
	}
	cluster.CommonLbConfig = &clusterv3.Cluster_CommonLbConfig{HealthyPanicThreshold: &typev3.Percent{}}
	// The first check can run before xDS traffic, so bound the default 60s idle interval too.
	cluster.HealthChecks = []*corev3.HealthCheck{{
		Timeout:            durationpb.New(100 * time.Millisecond),
		Interval:           durationpb.New(100 * time.Millisecond),
		NoTrafficInterval:  durationpb.New(100 * time.Millisecond),
		UnhealthyThreshold: wrapperspb.UInt32(1),
		HealthyThreshold:   wrapperspb.UInt32(1),
		HealthChecker: &corev3.HealthCheck_TcpHealthCheck_{
			TcpHealthCheck: &corev3.HealthCheck_TcpHealthCheck{},
		},
	}}
	data, err = protojson.Marshal(&bootstrap)
	require.NoError(t, err)
	envoy.config = filepath.Join(t.TempDir(), "failover-envoy.json")
	// #nosec G703 -- The path is a fixed name inside the test's temporary directory.
	require.NoError(t, os.WriteFile(envoy.config, data, 0600))
	envoy.start(t, ctx)
	return envoy
}

func publishFleet(
	t *testing.T, ctx context.Context, management *managementServer, envoys []*envoyTenant,
	version string, backend *httptest.Server, serviceCount int,
) {
	t.Helper()
	for _, envoy := range envoys {
		envoy.publish(t, ctx, management, version, backend, serviceCount)
	}
}

func waitForFleet(
	t *testing.T, ctx context.Context, client *http.Client, envoys []*envoyTenant, body string, serviceCount int,
) {
	t.Helper()
	processes := make([]*managedProcess, 0, len(envoys))
	for _, envoy := range envoys {
		processes = append(processes, envoy.process)
	}
	waitUntil(t, ctx, "fleet data-plane convergence", processes, func() error {
		for _, envoy := range envoys {
			if err := envoy.expectDataPlane(client, body, serviceCount); err != nil {
				return fmt.Errorf("%s: %w", envoy.nodeID, err)
			}
		}
		return nil
	})
}

func waitForRelayWatches(
	t *testing.T, ctx context.Context, client *http.Client, relay *relayInstance, expected map[string]int,
) {
	t.Helper()
	waitUntil(t, ctx, "downstream migration to "+relay.address(), []*managedProcess{relay.process}, func() error {
		for group, count := range expected {
			if err := expectCacheRequests(client, relay.adminURL, group+"_cds", count); err != nil {
				return err
			}
		}
		return nil
	})
}

func waitForOriginStreams(t *testing.T, ctx context.Context, management *managementServer, typeURL string, count int) {
	t.Helper()
	waitUntil(t, ctx, "upstream stream aggregation", nil, func() error {
		if actual := management.activeStreamCount(typeURL); actual != count {
			return fmt.Errorf("%s has %d active streams, want %d", typeURL, actual, count)
		}
		return nil
	})
}
