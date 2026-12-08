//go:build integration

package integration

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type synchronizedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *synchronizedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *synchronizedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestServerShutdown(t *testing.T) {
	bootstrap, err := os.ReadFile("integration/testdata/bootstrap_configuration_complete_tech_spec.yaml")
	require.NoError(t, err)
	config := strings.NewReplacer("port_value: 9991", "port_value: 0", "port_value: 6070", "port_value: 0").
		Replace(string(bootstrap))
	configPath := filepath.Join(t.TempDir(), "bootstrap.yaml")
	require.NoError(t, os.WriteFile(configPath, []byte(config), 0600))

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, filepath.Join("bin", "xds-relay"),
		"-c", configPath,
		"-a", "integration/testdata/keyer_configuration_complete_tech_spec.yaml",
		"-l", "debug",
		"-m", "serve")
	var output synchronizedBuffer
	cmd.Stdout = &output
	cmd.Stderr = &output
	require.NoError(t, cmd.Start())
	done := make(chan struct{})
	var waitErr error
	go func() {
		waitErr = cmd.Wait()
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("timed out waiting for relay process cleanup")
		}
	})

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for !strings.Contains(output.String(), "Initializing server") {
		select {
		case <-done:
			t.Fatalf("relay exited before starting: %v\n%s", waitErr, output.String())
		case <-ctx.Done():
			t.Fatalf("timed out waiting for relay startup: %s", output.String())
		case <-ticker.C:
		}
	}

	require.NoError(t, cmd.Process.Signal(os.Interrupt))
	select {
	case <-done:
		require.NoError(t, waitErr, output.String())
	case <-ctx.Done():
		t.Fatalf("timed out waiting for relay shutdown: %s", output.String())
	}
}
