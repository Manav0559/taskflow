package integration

// Shared harness for the failure-injection tests in failure_test.go.
//
// Those tests kill real OS processes (SIGKILL, no graceful shutdown), so TestMain
// builds the actual cmd/worker and cmd/scheduler binaries once and the tests exec
// them as subprocesses. Each failure test also gets its own freshly created database:
// PromoteOnce promotes every active job and a worker leases any pending run, so
// sharing one database with other tests would let them interfere.

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/manavsingla/taskflow/internal/store"
)

var (
	workerBin    string
	schedulerBin string
	// repoRoot is the working directory for subprocesses: cmd/* run migrations
	// from the relative path "migrations".
	repoRoot string
)

func TestMain(m *testing.M) {
	os.Exit(runMain(m))
}

func runMain(m *testing.M) int {
	if os.Getenv("DATABASE_URL") == "" {
		// Every test in this package skips without a database; don't pay for a build.
		return m.Run()
	}

	root, err := filepath.Abs("..")
	if err != nil {
		fmt.Fprintln(os.Stderr, "resolve repo root:", err)
		return 1
	}
	repoRoot = root

	binDir, err := os.MkdirTemp("", "taskflow-integration-bin-")
	if err != nil {
		fmt.Fprintln(os.Stderr, "create bin dir:", err)
		return 1
	}
	defer func() { _ = os.RemoveAll(binDir) }()

	workerBin = filepath.Join(binDir, "worker")
	schedulerBin = filepath.Join(binDir, "scheduler")
	for bin, pkg := range map[string]string{workerBin: "./cmd/worker", schedulerBin: "./cmd/scheduler"} {
		cmd := exec.Command("go", "build", "-o", bin, pkg)
		cmd.Dir = repoRoot
		if out, err := cmd.CombinedOutput(); err != nil {
			fmt.Fprintf(os.Stderr, "go build %s: %v\n%s", pkg, err, out)
			return 1
		}
	}

	return m.Run()
}

// requireDB skips the test unless DATABASE_URL points at a real Postgres.
func requireDB(t *testing.T) string {
	t.Helper()
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		t.Skip("DATABASE_URL not set; skipping integration test (requires a real Postgres)")
	}
	return dbURL
}

// freshDatabase creates an empty database on the DATABASE_URL server, runs the
// migrations in it, and drops it (forcibly disconnecting any leftover sessions)
// when the test ends. It returns the new database's URL and a store bound to it.
func freshDatabase(t *testing.T, ctx context.Context) (string, *store.PostgresStore) {
	t.Helper()
	adminURL := requireDB(t)

	name := fmt.Sprintf("tf_fi_%d_%d", time.Now().UnixNano(), rand.IntN(1_000_000))

	admin, err := pgx.Connect(ctx, adminURL)
	if err != nil {
		t.Fatalf("connect admin: %v", err)
	}
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		_ = admin.Close(ctx)
		t.Fatalf("create database %s: %v", name, err)
	}
	_ = admin.Close(ctx)

	u, err := url.Parse(adminURL)
	if err != nil {
		t.Fatalf("parse DATABASE_URL: %v", err)
	}
	u.Path = "/" + name
	dbURL := u.String()

	st, err := store.New(ctx, dbURL)
	if err != nil {
		t.Fatalf("connect to %s: %v", name, err)
	}

	t.Cleanup(func() {
		st.Close()
		cctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		admin, err := pgx.Connect(cctx, adminURL)
		if err != nil {
			t.Logf("cleanup: connect admin: %v", err)
			return
		}
		defer func() { _ = admin.Close(cctx) }()
		if _, err := admin.Exec(cctx, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)"); err != nil {
			t.Logf("cleanup: drop database %s: %v", name, err)
		}
	})

	if err := store.RunMigrations(ctx, st.Pool(), "../migrations"); err != nil {
		t.Fatalf("run migrations: %v", err)
	}
	return dbURL, st
}

// withAppName returns dbURL with application_name set, so a subprocess's sessions
// can be identified in pg_stat_activity.
func withAppName(t *testing.T, dbURL, appName string) string {
	t.Helper()
	u, err := url.Parse(dbURL)
	if err != nil {
		t.Fatalf("parse url: %v", err)
	}
	q := u.Query()
	q.Set("application_name", appName)
	u.RawQuery = q.Encode()
	return u.String()
}

// proc is a running service binary whose output is kept for failure diagnostics.
type proc struct {
	name string
	cmd  *exec.Cmd
	out  *syncBuffer

	waitOnce sync.Once
}

// startProc execs bin from the repo root with env added to the parent's environment.
// The process is SIGKILLed at test end if the test hasn't already done so, and its
// output is logged if the test failed.
func startProc(t *testing.T, name, bin string, env ...string) *proc {
	t.Helper()
	out := &syncBuffer{}
	cmd := exec.Command(bin)
	cmd.Dir = repoRoot
	cmd.Env = append(os.Environ(), env...)
	cmd.Stdout = out
	cmd.Stderr = out
	if err := cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", name, err)
	}
	p := &proc{name: name, cmd: cmd, out: out}
	t.Cleanup(func() {
		p.kill()
		if t.Failed() {
			t.Logf("---- %s output ----\n%s", name, out.String())
		}
	})
	return p
}

// kill sends SIGKILL (no signal handler runs, no deferred cleanup, no chance to
// report anything to the database) and reaps the process.
func (p *proc) kill() {
	_ = p.cmd.Process.Kill()
	p.waitOnce.Do(func() { _ = p.cmd.Wait() })
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// eventually polls cond every 20ms until it returns true or timeout elapses, and
// returns how long it took.
func eventually(t *testing.T, timeout time.Duration, what string, cond func() bool) time.Duration {
	t.Helper()
	start := time.Now()
	for time.Since(start) < timeout {
		if cond() {
			return time.Since(start)
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for: %s", timeout, what)
	return 0
}
