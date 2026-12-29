package seed

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"
)

// launchEmulatorProcess starts the current jaiscloud-aws binary as a disposable
// ephemeral emulator on a free local port (or opts.Port when set).
func launchEmulatorProcess(ctx context.Context, opts EmulatorLaunchOptions) (*EmulatorInstance, error) {
	bin := opts.BinaryPath
	if bin == "" {
		var err error
		bin, err = os.Executable()
		if err != nil {
			return nil, fmt.Errorf("resolve emulator binary: %w", err)
		}
	}
	if _, err := os.Stat(bin); err != nil {
		return nil, fmt.Errorf("emulator binary %s: %w", bin, err)
	}
	port := opts.Port
	if port <= 0 {
		p, err := freeTCPPort()
		if err != nil {
			return nil, err
		}
		port = p
	}
	stateDir, err := os.MkdirTemp("", "jaiscloud-seed-emulator-*")
	if err != nil {
		return nil, fmt.Errorf("create emulator state dir: %w", err)
	}
	endpoint := "http://127.0.0.1:" + strconv.Itoa(port)

	cmd := exec.Command(bin, "start", "--port", strconv.Itoa(port), "--ephemeral", "--https-port", "0")
	env := os.Environ()
	env = setEnvValue(env, "JAISCLOUD_STATE_DIR", stateDir)
	if opts.KMSMasterKey != "" {
		env = setEnvValue(env, "JAISCLOUD_KMS_MASTER_KEY", opts.KMSMasterKey)
	}
	cmd.Env = env

	logs := &boundedBuffer{limit: 256 * 1024}
	cmd.Stdout = logs
	cmd.Stderr = logs
	if err := cmd.Start(); err != nil {
		os.RemoveAll(stateDir)
		return nil, fmt.Errorf("start emulator: %w", err)
	}
	done := make(chan struct{})
	var waitErr error
	go func() {
		waitErr = cmd.Wait()
		close(done)
	}()

	stopOnce := sync.Once{}
	stop := func() {
		stopOnce.Do(func() {
			select {
			case <-done:
				// Already exited.
			default:
				_ = cmd.Process.Signal(os.Interrupt)
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					_ = cmd.Process.Kill()
					select {
					case <-done:
					case <-time.After(2 * time.Second):
					}
				}
			}
			_ = os.RemoveAll(stateDir)
		})
	}

	// Wait for the admin health endpoint, or detect an early process exit.
	deadline := time.Now().Add(20 * time.Second)
	client := &http.Client{Timeout: 500 * time.Millisecond}
	for {
		select {
		case <-done:
			stop()
			return nil, fmt.Errorf("emulator exited before becoming ready: %v\n%s", waitErr, tailString(logs.String(), 2000))
		default:
		}
		if time.Now().After(deadline) {
			stop()
			return nil, fmt.Errorf("emulator did not become healthy at %s\n%s", endpoint, tailString(logs.String(), 2000))
		}
		req, _ := http.NewRequestWithContext(ctxOrBackground(ctx), http.MethodGet, endpoint+"/_jaiscloud/health", nil)
		resp, herr := client.Do(req)
		if herr == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		select {
		case <-time.After(50 * time.Millisecond):
		case <-ctx.Done():
			stop()
			return nil, ctx.Err()
		}
	}

	return &EmulatorInstance{
		Endpoint: endpoint,
		Port:     port,
		Stop:     stop,
		Logs:     logs.String,
	}, nil
}

func ctxOrBackground(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

func freeTCPPort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, fmt.Errorf("find free TCP port: %w", err)
	}
	defer l.Close()
	addr, ok := l.Addr().(*net.TCPAddr)
	if !ok {
		return 0, fmt.Errorf("unexpected listener address %T", l.Addr())
	}
	return addr.Port, nil
}

func setEnvValue(env []string, key, value string) []string {
	prefix := key + "="
	for i, e := range env {
		if strings.HasPrefix(e, prefix) {
			env[i] = prefix + value
			return env
		}
	}
	return append(env, prefix+value)
}

type boundedBuffer struct {
	mu    sync.Mutex
	buf   bytes.Buffer
	limit int
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.buf.Len()+len(p) > b.limit && b.limit > 0 {
		// Drop oldest bytes to keep the tail.
		all := append(b.buf.Bytes(), p...)
		if len(all) > b.limit {
			all = all[len(all)-b.limit:]
		}
		b.buf.Reset()
		b.buf.Write(all)
		return len(p), nil
	}
	return b.buf.Write(p)
}

func (b *boundedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func tailString(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[len(s)-max:]
}
