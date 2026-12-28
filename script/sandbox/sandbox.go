// Package sandbox evaluates untrusted scripts in a short-lived child process with a memory limit and a deadline,
// for hosts that must not share a process with them (goja has no heap limit, see script.MemoryLimitEnv).
//
// The embedding program provides the child: a command of its own binary whose main calls Serve (ServeReplay for
// rule replays). The parent calls Run (RunReplay) with that command. Request and response are JSON on stdin and
// stdout.
//
// The limit is enforced three ways: on Linux the kernel refuses further data memory (RLIMIT_DATA, the child dies),
// the child watches its own heap and exits, and the parent kills a child whose resident memory passes the limit.
package sandbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime/debug"
	"runtime/metrics"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/pkg/childenv"
	"github.com/banbox/banbot/script"
)

const (
	// memEnv carries the memory limit to the child, in bytes.
	memEnv = "BanSandboxMemory"

	DefaultMemory  = 512 << 20
	DefaultTimeout = 60 * time.Second
	maxResponse    = 32 << 20
	exitMemory     = 42
	pollEvery      = 20 * time.Millisecond
)

var (
	// ErrMemory reports a child killed for its memory.
	ErrMemory = errors.New("sandbox: the script exceeded the memory limit")
	// ErrTimeout reports a child killed at its deadline.
	ErrTimeout = errors.New("sandbox: the script exceeded the time limit")
)

// Limits bound one child. Zero values select the defaults.
type Limits struct {
	MemoryBytes int64
	Timeout     time.Duration
}

type envelope struct {
	Result json.RawMessage `json:"result,omitempty"`
	Error  string          `json:"error,omitempty"`
}

// Run starts cmd (not yet started; Stdin and Stdout are taken over), sends it request and decodes its answer into
// response. An error of the handler comes back as an error with the same text; a child that broke a limit is
// killed and reported as ErrMemory or ErrTimeout.
func Run(ctx context.Context, cmd *exec.Cmd, request, response any, lim Limits) error {
	if lim.MemoryBytes <= 0 {
		lim.MemoryBytes = DefaultMemory
	}
	if lim.Timeout <= 0 {
		lim.Timeout = DefaultTimeout
	}
	raw, err := json.Marshal(request)
	if err != nil {
		return fmt.Errorf("sandbox: encode request: %w", err)
	}
	if cmd.Env == nil {
		cmd.Env = childenv.Strategy() // the child runs user scripts: never the parent's environment
	}
	cmd.Env = append(cmd.Env, memEnv+"="+strconv.FormatInt(lim.MemoryBytes, 10))
	var stdout, stderr capped
	stdout.max, stderr.max = maxResponse, 64<<10
	cmd.Stdin, cmd.Stdout, cmd.Stderr = bytes.NewReader(raw), &stdout, &stderr
	cmd.WaitDelay = time.Second
	ctx, cancel := context.WithTimeout(ctx, lim.Timeout)
	defer cancel()
	if err = cmd.Start(); err != nil {
		return fmt.Errorf("sandbox: start child: %w", err)
	}
	done := make(chan error, 1)
	goroutine.Detached("sandbox.Run.wait", func() { done <- cmd.Wait() })
	tick := time.NewTicker(pollEvery)
	defer tick.Stop()
	for {
		select {
		case werr := <-done:
			return answer(werr, &stdout, &stderr, response)
		case <-ctx.Done():
			_ = cmd.Process.Kill()
			<-done
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return ErrTimeout
			}
			return ctx.Err()
		case <-tick.C:
			if rss := residentBytes(cmd.Process.Pid); rss > lim.MemoryBytes+rssHeadroom {
				_ = cmd.Process.Kill()
				<-done
				return ErrMemory
			}
		}
	}
}

// rssHeadroom is what a child's binary and runtime hold besides the script's memory.
const rssHeadroom = 256 << 20

func answer(werr error, stdout, stderr *capped, response any) error {
	var env envelope
	if err := json.Unmarshal(stdout.Bytes(), &env); err == nil && (env.Error != "" || env.Result != nil) {
		if env.Error != "" {
			return errors.New(env.Error)
		}
		if response == nil {
			return nil
		}
		return json.Unmarshal(env.Result, response)
	}
	var exit *exec.ExitError
	text := stderr.String()
	if errors.As(werr, &exit) && exit.ExitCode() == exitMemory || strings.Contains(text, "out of memory") ||
		strings.Contains(text, "cannot allocate memory") {
		return ErrMemory
	}
	if len(text) > 2000 {
		text = text[:2000]
	}
	if werr == nil {
		werr = errors.New("no answer")
	}
	return fmt.Errorf("sandbox: the child failed: %w: %s", werr, strings.TrimSpace(text))
}

// capped keeps the first max bytes written to it.
type capped struct {
	bytes.Buffer
	max int
}

func (c *capped) Write(p []byte) (int, error) {
	if room := c.max - c.Len(); room > 0 {
		c.Buffer.Write(p[:min(room, len(p))])
	}
	return len(p), nil
}

// Serve is the body of the child: it applies the limit of the parent, reads the request from stdin, runs handle and
// writes the answer to stdout. The caller exits when it returns.
func Serve(ctx context.Context, handle func(ctx context.Context, request []byte) (any, error)) error {
	return serve(ctx, os.Stdin, os.Stdout, handle)
}

func serve(ctx context.Context, in io.Reader, out io.Writer, handle func(ctx context.Context, request []byte) (any, error)) error {
	if limit, err := strconv.ParseInt(os.Getenv(memEnv), 10, 64); err == nil && limit > 0 {
		restrict(limit)
	}
	raw, err := io.ReadAll(in)
	if err != nil {
		return err
	}
	var env envelope
	res, err := handle(ctx, raw)
	if err == nil {
		env.Result, err = json.Marshal(res)
	}
	if err != nil {
		env = envelope{Error: err.Error()}
	}
	return json.NewEncoder(out).Encode(env)
}

// restrict limits this process: it exits once its heap and stacks pass limit.
func restrict(limit int64) {
	debug.SetMemoryLimit(limit * 9 / 10)
	setDataLimit(limit + rssHeadroom)
	script.SetHeapLimit(limit / 2)
	goroutine.Detached("sandbox.restrict", func() {
		s := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}, {Name: "/memory/classes/heap/stacks:bytes"}}
		for range time.Tick(time.Millisecond) {
			metrics.Read(s)
			if s[0].Value.Uint64()+s[1].Value.Uint64() > uint64(limit) {
				fmt.Fprintln(os.Stderr, "sandbox: out of memory")
				os.Exit(exitMemory)
			}
		}
	})
}
