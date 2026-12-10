//go:build end2end && docker

package integration

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const (
	propertyCDS              = "CDS"
	propertyEDS              = "EDS"
	propertyRDS              = "RDS"
	propertyLDS              = "LDS"
	propertyConvergenceBound = 15 * time.Second
	propertySpreadBound      = 5 * time.Second
	propertyStabilitySamples = 5
	propertyStabilityGap     = 125 * time.Millisecond
)

// Only resource bodies participate: dump versions, timestamps, warming resources,
// and node-local bootstrap resources are not evidence of applied equivalence.
type propertyAppliedConfig map[string]map[string]string

func readPropertyAppliedConfig(client *http.Client, envoy *envoyTenant) (propertyAppliedConfig, error) {
	status, body, err := readHTTP(client, http.MethodGet, envoy.adminURL+"/config_dump?include_eds")
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("config dump returned %d: %s", status, body)
	}
	return parsePropertyAppliedConfig(body, envoy.ports)
}

func parsePropertyAppliedConfig(body []byte, ports []int) (propertyAppliedConfig, error) {
	var dump struct {
		Configs []struct {
			Clusters []struct {
				Cluster json.RawMessage `json:"cluster"`
			} `json:"dynamic_active_clusters"`
			Endpoints []struct {
				Endpoint json.RawMessage `json:"endpoint_config"`
			} `json:"dynamic_endpoint_configs"`
			Routes []struct {
				Route json.RawMessage `json:"route_config"`
			} `json:"dynamic_route_configs"`
			Listeners []struct {
				Active *struct {
					Listener json.RawMessage `json:"listener"`
				} `json:"active_state"`
			} `json:"dynamic_listeners"`
		} `json:"configs"`
	}
	if err := json.Unmarshal(body, &dump); err != nil {
		return nil, err
	}
	applied := propertyAppliedConfig{
		propertyCDS: {}, propertyEDS: {}, propertyRDS: {}, propertyLDS: {},
	}
	for _, config := range dump.Configs {
		for _, cluster := range config.Clusters {
			if err := applied.add(propertyCDS, cluster.Cluster, ports); err != nil {
				return nil, err
			}
		}
		for _, endpoint := range config.Endpoints {
			if err := applied.add(propertyEDS, endpoint.Endpoint, ports); err != nil {
				return nil, err
			}
		}
		for _, route := range config.Routes {
			if err := applied.add(propertyRDS, route.Route, ports); err != nil {
				return nil, err
			}
		}
		for _, listener := range config.Listeners {
			if listener.Active != nil {
				if err := applied.add(propertyLDS, listener.Active.Listener, ports); err != nil {
					return nil, err
				}
			}
		}
	}
	return applied, nil
}

func (a propertyAppliedConfig) add(kind string, raw json.RawMessage, ports []int) error {
	var resource map[string]any
	if err := json.Unmarshal(raw, &resource); err != nil {
		return err
	}
	nameField := "name"
	if kind == propertyEDS {
		nameField = "cluster_name"
	}
	name, _ := resource[nameField].(string)
	if name == "" {
		return fmt.Errorf("%s resource has no %s", kind, nameField)
	}
	if _, exists := a[kind][name]; exists {
		return fmt.Errorf("duplicate %s resource %s", kind, name)
	}
	if kind == propertyLDS {
		if err := normalizePropertyListener(resource, name, ports); err != nil {
			return err
		}
	}
	if kind == propertyEDS {
		localities, _ := resource["endpoints"].([]any)
		for _, locality := range localities {
			fields, _ := locality.(map[string]any)
			endpoints, _ := fields["lb_endpoints"].([]any)
			sort.Slice(endpoints, func(i, j int) bool {
				left, _ := json.Marshal(endpoints[i])
				right, _ := json.Marshal(endpoints[j])
				return string(left) < string(right)
			})
		}
	}
	canonical, err := json.Marshal(resource)
	if err != nil {
		return err
	}
	a[kind][name] = string(canonical)
	return nil
}

func normalizePropertyListener(resource map[string]any, name string, ports []int) error {
	service := slices.Index(propertyServiceNames[:], strings.TrimSuffix(name, "-listener"))
	if service < 0 || service >= len(ports) {
		return fmt.Errorf("unexpected listener %s", name)
	}
	address, _ := resource["address"].(map[string]any)
	socket, _ := address["socket_address"].(map[string]any)
	port, _ := socket["port_value"].(float64)
	if port != float64(ports[service]) {
		return fmt.Errorf("listener %s port is %v, want %d", name, port, ports[service])
	}
	// Listener sockets must differ across processes. Check each local port before
	// normalizing only that field; endpoint ports and all filter content stay intact.
	socket["port_value"] = float64(0)
	return nil
}

func (a propertyAppliedConfig) expectModel(desired propertyTenantState) error {
	var names []string
	for service, active := range desired.active {
		if active {
			names = append(names, propertyServiceNames[service])
		}
	}
	names = append(names, propertyServiceNames[propertySentinelIndex])
	for _, kind := range []string{propertyCDS, propertyEDS, propertyRDS, propertyLDS} {
		if len(a[kind]) != len(names) {
			return fmt.Errorf("%s has %d resources, want %d", kind, len(a[kind]), len(names))
		}
		for _, name := range names {
			key := name
			switch kind {
			case propertyRDS:
				key += "-route"
			case propertyLDS:
				key += "-listener"
			}
			body, ok := a[kind][key]
			if !ok {
				return fmt.Errorf("missing %s resource %s", kind, key)
			}
			expected := desired
			if name == propertyServiceNames[propertySentinelIndex] {
				expected.routesPerService, expected.endpointMask = 1, 1
			}
			if err := expectPropertyResourceModel(kind, body, expected); err != nil {
				return fmt.Errorf("%s %s: %w", kind, key, err)
			}
		}
	}
	return nil
}

type propertyResourceMetadata struct {
	FilterMetadata map[string]struct {
		Generation string `json:"generation"`
		Padding    string `json:"padding"`
	} `json:"filter_metadata"`
}

func expectPropertyResourceModel(kind, body string, desired propertyTenantState) error {
	if kind == propertyEDS {
		return expectPropertyEndpointModel(body, desired)
	}
	var resource struct {
		Metadata     propertyResourceMetadata `json:"metadata"`
		VirtualHosts []struct {
			Routes []json.RawMessage `json:"routes"`
		} `json:"virtual_hosts"`
	}
	if err := json.Unmarshal([]byte(body), &resource); err != nil {
		return err
	}
	if err := expectPropertyMetadata(resource.Metadata, desired); err != nil {
		return err
	}
	if kind == propertyRDS && (len(resource.VirtualHosts) != 1 ||
		len(resource.VirtualHosts[0].Routes) != desired.routesPerService) {
		return fmt.Errorf("applied route count differs from %d-route model", desired.routesPerService)
	}
	return nil
}

func expectPropertyMetadata(applied propertyResourceMetadata, desired propertyTenantState) error {
	metadata, exists := applied.FilterMetadata["xds-relay-property"]
	if !exists || metadata.Generation != strconv.Itoa(desired.version) {
		return fmt.Errorf("applied generation %q, want %d", metadata.Generation, desired.version)
	}
	if len(metadata.Padding) != desired.paddingBytes ||
		strings.Count(metadata.Padding, "x") != desired.paddingBytes {
		return fmt.Errorf("applied padding differs from %d-byte model", desired.paddingBytes)
	}
	return nil
}

func expectPropertyEndpointModel(body string, desired propertyTenantState) error {
	var resource struct {
		Name       string `json:"cluster_name"`
		Localities []struct {
			Endpoints []struct {
				Metadata propertyResourceMetadata `json:"metadata"`
				Endpoint struct {
					Address struct {
						Socket struct {
							Address string `json:"address"`
							Port    int    `json:"port_value"`
						} `json:"socket_address"`
					} `json:"address"`
				} `json:"endpoint"`
			} `json:"lb_endpoints"`
		} `json:"endpoints"`
	}
	if err := json.Unmarshal([]byte(body), &resource); err != nil {
		return err
	}
	service := slices.Index(propertyServiceNames[:], resource.Name)
	if service < 0 {
		return fmt.Errorf("unexpected EDS resource %s", resource.Name)
	}
	want := make(map[int]bool)
	for endpoint, port := range desired.endpointPorts[service] {
		if desired.endpointMask&(1<<endpoint) != 0 {
			want[port] = true
		}
	}
	for _, locality := range resource.Localities {
		for _, endpoint := range locality.Endpoints {
			socket := endpoint.Endpoint.Address.Socket
			if socket.Address != "127.0.0.1" || !want[socket.Port] {
				return fmt.Errorf("unexpected or duplicate endpoint %s:%d", socket.Address, socket.Port)
			}
			delete(want, socket.Port)
			if err := expectPropertyMetadata(endpoint.Metadata, desired); err != nil {
				return err
			}
		}
	}
	if len(want) != 0 {
		return fmt.Errorf("missing backend endpoint ports %v", want)
	}
	return nil
}

func (a propertyAppliedConfig) fingerprint() [sha256.Size]byte {
	// Map keys are JSON-sorted; resource array order remains significant.
	body, _ := json.Marshal(a)
	return sha256.Sum256(body)
}

type propertyConvergenceObservation struct {
	firstMatch time.Duration
	matched    bool
}

type propertyEnvoySample struct {
	envoy       *envoyTenant
	fingerprint [sha256.Size]byte
	err         error
	observedAt  time.Time
}

func samplePropertyFleet(
	client *http.Client, fleet []propertyTenantFleet, desired [propertyTenantCount]propertyTenantState,
) map[string]propertyEnvoySample {
	count := 0
	for _, members := range fleet {
		count += len(members.relayed) + 1
	}
	results := make(chan propertyEnvoySample, count)
	for tenant, members := range fleet {
		for _, envoy := range members.all() {
			go func() {
				applied, err := expectPropertyEnvoyState(client, envoy, tenant, desired[tenant])
				results <- propertyEnvoySample{
					envoy: envoy, fingerprint: applied.fingerprint(), err: err, observedAt: time.Now(),
				}
			}()
		}
	}
	samples := make(map[string]propertyEnvoySample, count)
	for range count {
		sample := <-results
		samples[sample.envoy.nodeID] = sample
	}
	return samples
}

func propertyObservationSpread(observations map[string]propertyConvergenceObservation) time.Duration {
	var earliest, latest time.Duration
	first := true
	for _, observation := range observations {
		if !observation.matched {
			continue
		}
		if first || observation.firstMatch < earliest {
			earliest = observation.firstMatch
		}
		if first || observation.firstMatch > latest {
			latest = observation.firstMatch
		}
		first = false
	}
	return latest - earliest
}

func TestPropertyAppliedConfigComparison(t *testing.T) {
	fixture := func(listenerPort, endpointPort int, target string) []byte {
		return []byte(fmt.Sprintf(`{"configs":[
			{"dynamic_active_clusters":[{"version_info":"opaque","last_updated":"ignored",
				"cluster":{"name":"alpha-property"}}]},
			{"dynamic_endpoint_configs":[{"endpoint_config":{"cluster_name":"alpha-property",
				"endpoints":[{"address":{"port_value":%d}}]}}]},
			{"dynamic_route_configs":[{"route_config":{"name":"alpha-property-route","target":"%s"}}]},
			{"dynamic_listeners":[
				{"active_state":{"listener":{"name":"alpha-property-listener",
					"address":{"socket_address":{"address":"127.0.0.1","port_value":%d}}}}},
				{"warming_state":{"listener":{"name":"not-active"}}}
			]}
		]}`, endpointPort, target, listenerPort))
	}
	first, err := parsePropertyAppliedConfig(fixture(20000, 21000, "correct"), []int{20000})
	require.NoError(t, err)
	secondBody := strings.ReplaceAll(string(fixture(20001, 21000, "correct")), `"opaque"`, `"different-version"`)
	secondBody = strings.ReplaceAll(secondBody, `"ignored"`, `"different-timestamp"`)
	second, err := parsePropertyAppliedConfig([]byte(secondBody), []int{20001})
	require.NoError(t, err)
	require.Equal(t, first.fingerprint(), second.fingerprint(), "process-local listener ports must not cause divergence")

	for _, change := range []struct {
		name         string
		endpointPort int
		target       string
	}{
		{name: "wrong endpoint", endpointPort: 21001, target: "correct"},
		{name: "wrong route", endpointPort: 21000, target: "stale"},
	} {
		t.Run(change.name, func(t *testing.T) {
			changed, err := parsePropertyAppliedConfig(fixture(20001, change.endpointPort, change.target), []int{20001})
			require.NoError(t, err)
			require.NotEqual(t, first.fingerprint(), changed.fingerprint())
		})
	}
	_, err = parsePropertyAppliedConfig(fixture(20001, 21000, "correct"), []int{20000})
	require.ErrorContains(t, err, "want 20000", "normalization must not hide an incorrectly applied listener port")
}

func TestPropertyAppliedResourceModel(t *testing.T) {
	desired := propertyTenantState{
		propertyConfig: propertyConfig{routesPerService: 2, paddingBytes: 4, endpointMask: 1},
		version:        7,
	}
	valid := `{"metadata":{"filter_metadata":{"xds-relay-property":{"generation":"7","padding":"xxxx"}}},
		"virtual_hosts":[{"routes":[{},{}]}]}`
	require.NoError(t, expectPropertyResourceModel(propertyRDS, valid, desired))
	const validPadding = `"xxxx"`
	for _, change := range []struct {
		name string
		old  string
		new  string
	}{
		{name: "stale generation", old: `"7"`, new: `"6"`},
		{name: "wrong payload", old: validPadding, new: `"xxxy"`},
		{name: "short payload", old: validPadding, new: `"xxx"`},
		{name: "long payload", old: validPadding, new: `"xxxxx"`},
		{name: "missing routes", old: `[{},{}]`, new: `[{}]`},
	} {
		t.Run(change.name, func(t *testing.T) {
			body := strings.Replace(valid, change.old, change.new, 1)
			require.Error(t, expectPropertyResourceModel(propertyRDS, body, desired))
		})
	}
	desired.endpointPorts[0][0] = 21000
	endpoints := `{"cluster_name":"alpha-property","endpoints":[{"lb_endpoints":[{
		"endpoint":{"address":{"socket_address":{"address":"127.0.0.1","port_value":21000}}},
		"metadata":{"filter_metadata":{"xds-relay-property":{"generation":"7","padding":"xxxx"}}}}]}]}`
	require.NoError(t, expectPropertyResourceModel(propertyEDS, endpoints, desired))
	stale := strings.Replace(endpoints, `"7"`, `"6"`, 1)
	require.ErrorContains(t, expectPropertyResourceModel(propertyEDS, stale, desired), "applied generation")
	require.Error(t, expectPropertyResourceModel(propertyEDS, `{"endpoints":[]}`, desired))
	missing := `{"cluster_name":"alpha-property","endpoints":[]}`
	require.ErrorContains(t, expectPropertyResourceModel(propertyEDS, missing, desired), "missing backend")
	desired.endpointMask = 0
	require.NoError(t, expectPropertyResourceModel(propertyEDS, missing, desired))
	require.ErrorContains(t, expectPropertyResourceModel(propertyEDS, endpoints, desired), "unexpected or duplicate")
}

func TestPropertyEndpointSetsAreUnordered(t *testing.T) {
	fixture := func(first, second int) []byte {
		return []byte(fmt.Sprintf(`{"configs":[{"dynamic_endpoint_configs":[{
			"endpoint_config":{"cluster_name":"alpha-property","endpoints":[{"lb_endpoints":[
				{"endpoint":{"address":{"socket_address":{"port_value":%d}}}},
				{"endpoint":{"address":{"socket_address":{"port_value":%d}}}}
			]}]}}]}]}`, first, second))
	}
	first, err := parsePropertyAppliedConfig(fixture(21000, 21001), nil)
	require.NoError(t, err)
	reordered, err := parsePropertyAppliedConfig(fixture(21001, 21000), nil)
	require.NoError(t, err)
	require.Equal(t, first.fingerprint(), reordered.fingerprint())
	changed, err := parsePropertyAppliedConfig(fixture(21000, 21002), nil)
	require.NoError(t, err)
	require.NotEqual(t, first.fingerprint(), changed.fingerprint())
}

func TestPropertyTrafficRejectsRemovedEndpoints(t *testing.T) {
	backend := startTestBackend(t, propertyBackendBody(0, 0, 1, 2))
	desired := propertyTenantState{propertyConfig: propertyConfig{endpointMask: 1 << 2}}
	desired.backendRevisions[0] = 1
	client := backend.Client()
	require.NoError(t, expectPropertyBackendResponse(client, backend.URL, 0, 0, desired))
	desired.endpointMask = 1
	require.Error(t, expectPropertyBackendResponse(client, backend.URL, 0, 0, desired))
	require.Error(t, expectPropertyBackendResponse(client, backend.URL, 1, 0, desired))
}

func TestReadHTTPRejectsTruncatedResponse(t *testing.T) {
	backend := startTestBackend(t, "12345")
	client := backend.Client()
	status, body, err := readHTTPWithLimit(client, http.MethodGet, backend.URL, 5)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, "12345", string(body))

	_, _, err = readHTTPWithLimit(client, http.MethodGet, backend.URL, 4)
	require.ErrorContains(t, err, "exceeded 4-byte response limit")
}

func TestEnvoyFleetPayloadBounds(t *testing.T) {
	large := propertyConfig{routesPerService: 64, paddingBytes: 32768, endpointMask: propertyAllEndpoints}
	for i := range large.active {
		large.active[i] = true
		large.backendRevisions[i] = 2
	}
	small := propertyConfig{routesPerService: 1}
	runPropertyTrace(t, time.Minute, [propertyTenantCount]propertyConfig{large, small}, []propertyCommand{
		{kind: propertyCommandBurst, target: 0, configs: []propertyConfig{small}, disruption: propertyDisruptionNone},
		{kind: propertyCommandBurst, target: 1, configs: []propertyConfig{large}, disruption: propertyDisruptionNone},
	})
}
