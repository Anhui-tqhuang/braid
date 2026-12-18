package braid

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Anhui-tqhuang/eddy"
)

// waitFor bounds how long a test waits for an event before failing.
const waitFor = 20 * time.Second

// quiet discards logs unless BRAID_TEST_LOG is set.
var quiet = func() *slog.Logger {
	if os.Getenv("BRAID_TEST_LOG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return slog.New(slog.DiscardHandler)
}()

// testPool returns a pool on a fresh, empty schema. It skips the test unless
// BRAID_TEST_DATABASE_URL is set.
func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("BRAID_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("BRAID_TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	schema := "braid_" + uuid.NewString()[:8]
	admin, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
		_ = admin.Close(context.Background())
	})
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// testBraid opens eddy and braid on a fresh schema.
func testBraid(t *testing.T, reg *Registry, opts ...Option) *Braid {
	t.Helper()
	pool := testPool(t)
	ctx := context.Background()
	db, err := eddy.Open(ctx, pool, eddy.WithLogger(quiet))
	if err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	b, err := New(db, reg, append([]Option{WithLogger(quiet)}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// testRegistry is net, vm (referencing a net as "network"), disk, key,
// attach (vm -> disk) and mount (vm -> disk, referencing a key), all with
// no-op drivers.
func testRegistry(t *testing.T) *Registry {
	t.Helper()
	r := NewRegistry()
	must(t, r.Node("net", nopNode{}))
	must(t, r.Node("vm", nopNode{}, Ref("network", "net")))
	must(t, r.Node("disk", nopNode{}))
	must(t, r.Node("key", nopNode{}))
	must(t, r.Edge("attach", "vm", "disk", nopEdge{}))
	must(t, r.Edge("mount", "vm", "disk", nopEdge{}, Ref("key", "key")))
	return r
}

func jobCount(t *testing.T, b *Braid, where string, args ...any) int {
	t.Helper()
	var n int
	if err := b.db.QueryRow(context.Background(), "SELECT count(*) FROM river_job WHERE "+where, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func get(t *testing.T, b *Braid, instance string) State {
	t.Helper()
	s, err := b.Get(context.Background(), b.db, instance)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func nodeStatus(t *testing.T, s State, key NodeKey) NodeStatus {
	t.Helper()
	for _, n := range s.Nodes {
		if n.Key == key {
			return n
		}
	}
	t.Fatalf("instance %s has no node %s: %+v", s.Instance, key, s.Nodes)
	return NodeStatus{}
}
