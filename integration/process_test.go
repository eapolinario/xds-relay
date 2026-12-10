//go:build integration || (end2end && docker)

package integration

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/stretchr/testify/require"
)

type testHarness interface {
	Helper()
	Cleanup(func())
	TempDir() string
	Error(args ...any)
	Errorf(format string, args ...any)
	Fatal(args ...any)
	Fatalf(format string, args ...any)
	FailNow()
	Failed() bool
	Logf(format string, args ...any)
}

type synchronizedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *synchronizedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	const maxOutput = 1 << 20
	length := len(p)
	if len(p) >= maxOutput {
		b.buf.Reset()
		p = p[len(p)-maxOutput:]
	} else if extra := b.buf.Len() + len(p) - maxOutput; extra > 0 {
		b.buf.Next(extra)
	}
	_, err := b.buf.Write(p)
	return length, err
}

func (b *synchronizedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type managedProcess struct {
	cmd     *exec.Cmd
	output  synchronizedBuffer
	done    chan struct{}
	waitErr error
}

func startProcess(t testHarness, cmd *exec.Cmd) *managedProcess {
	t.Helper()
	process := &managedProcess{cmd: cmd, done: make(chan struct{})}
	cmd.Stdout = &process.output
	cmd.Stderr = &process.output
	require.NoError(t, cmd.Start())
	go func() {
		process.waitErr = cmd.Wait()
		close(process.done)
	}()
	t.Cleanup(func() {
		select {
		case <-process.done:
		default:
			if err := cmd.Process.Signal(syscall.SIGTERM); err != nil && !errors.Is(err, os.ErrProcessDone) {
				t.Errorf("stopping %s: %v", cmd.Path, err)
			}
			select {
			case <-process.done:
			case <-time.After(5 * time.Second):
				if err := cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
					t.Errorf("killing %s: %v", cmd.Path, err)
				}
				select {
				case <-process.done:
				case <-time.After(5 * time.Second):
					t.Errorf("timed out waiting for %s", cmd.Path)
				}
			}
		}
		output := process.output.String()
		// Fault-injection tests can kill a process before the race detector sets its exit status.
		if strings.Contains(output, "WARNING: DATA RACE") {
			t.Errorf("%s reported a data race", cmd.Path)
		}
		if t.Failed() {
			t.Logf("%s output:\n%s", cmd.Path, output)
		}
	})
	return process
}
