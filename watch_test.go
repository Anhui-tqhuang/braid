package braid

import (
	"context"
	"testing"
	"time"
)

func next(t *testing.T, w *Watcher) State {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	s, err := w.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestWatch_startsWithFullStateOfMatchingInstances(t *testing.T) {
	ctx := context.Background()
	b := testBraid(t, testRegistry(t))
	for _, inst := range []string{"t1/a", "t1/b", "t2/a"} {
		if _, err := b.Apply(ctx, b.db, inst, fullA); err != nil {
			t.Fatal(err)
		}
	}
	w := watch(t, b, Filter{Prefix: "t1/"})
	got := map[string]State{}
	for range 2 {
		s := next(t, w)
		got[s.Instance] = s
	}
	for _, inst := range []string{"t1/a", "t1/b"} {
		if s, ok := got[inst]; !ok || len(s.Nodes) != 3 {
			t.Fatalf("initial states = %+v, want full state of %s", got, inst)
		}
	}

	// Changes outside the filter are not delivered; changes inside are.
	if _, err := b.Apply(ctx, b.db, "t2/a", Desired{}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Apply(ctx, b.db, "t1/b", Desired{Nodes: []Node{netA}}); err != nil {
		t.Fatal(err)
	}
	if s := next(t, w); s.Instance != "t1/b" || s.Generation != 2 {
		t.Fatalf("next = %+v, want t1/b at generation 2", s)
	}
}

func TestWatch_reconnectsAndCatchesUp(t *testing.T) {
	ctx := context.Background()
	b := testBraid(t, testRegistry(t))
	if _, err := b.Apply(ctx, b.db, "i1", fullA); err != nil {
		t.Fatal(err)
	}
	w := watch(t, b, Filter{})
	if s := next(t, w); s.Instance != "i1" {
		t.Fatalf("first = %+v", s)
	}

	// Kill the watcher's connection, then change things while it is down.
	pid := w.conn.PgConn().PID()
	if _, err := b.db.Exec(ctx, "SELECT pg_terminate_backend($1)", pid); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Apply(ctx, b.db, "i1", Desired{Nodes: []Node{netA}}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Apply(ctx, b.db, "i2", fullA); err != nil {
		t.Fatal(err)
	}
	if err := b.Delete(ctx, b.db, "i1"); err != nil {
		t.Fatal(err)
	}

	got := map[string]State{}
	for len(got) < 2 || got["i1"].Phase != PhaseDeleting {
		s := next(t, w)
		got[s.Instance] = s
	}
	if w.conn.PgConn().PID() == pid {
		t.Fatal("watcher did not reconnect")
	}
	if got["i2"].Generation != 1 {
		t.Fatalf("i2 = %+v", got["i2"])
	}
}

func TestWatch_pollFindsChangesWithoutNotify(t *testing.T) {
	ctx := context.Background()
	b := testBraid(t, testRegistry(t), WithWatchPoll(50*time.Millisecond))
	if _, err := b.Apply(ctx, b.db, "i1", fullA); err != nil {
		t.Fatal(err)
	}
	w := watch(t, b, Filter{})
	first := next(t, w)

	// A change that sends no notification, as if it were lost.
	if _, err := b.db.Exec(ctx, "UPDATE braid_instance SET version = version + 1, phase = 'ready'"); err != nil {
		t.Fatal(err)
	}
	if s := next(t, w); s.Version != first.Version+1 || s.Phase != PhaseReady {
		t.Fatalf("polled state = %+v", s)
	}

	// An instance that vanishes without notice is reported deleted.
	if _, err := b.db.Exec(ctx, "DELETE FROM braid_edge; DELETE FROM braid_node_ref; DELETE FROM braid_node; DELETE FROM braid_instance"); err != nil {
		t.Fatal(err)
	}
	if s := next(t, w); s.Phase != PhaseDeleted || s.Instance != "i1" {
		t.Fatalf("state = %+v, want i1 deleted", s)
	}
}

func TestWatch_pollRunsUnderConstantNotifications(t *testing.T) {
	ctx := context.Background()
	b := testBraid(t, testRegistry(t), WithWatchPoll(50*time.Millisecond))
	if _, err := b.Apply(ctx, b.db, "i1", fullA); err != nil {
		t.Fatal(err)
	}
	w := watch(t, b, Filter{Instances: []string{"i1"}})
	first := next(t, w)

	// Notifications for another instance keep arriving faster than the poll
	// interval; the poll must still run.
	spam, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	defer func() { stop(); <-done }()
	go func() {
		defer close(done)
		for spam.Err() == nil {
			if _, err := b.db.Exec(spam, "SELECT pg_notify('braid', 'other')"); err != nil && spam.Err() == nil {
				t.Error(err)
			}
		}
	}()
	if _, err := b.db.Exec(ctx, "UPDATE braid_instance SET version = version + 1, phase = 'ready'"); err != nil {
		t.Fatal(err)
	}
	if s := next(t, w); s.Version <= first.Version || s.Phase != PhaseReady {
		t.Fatalf("polled state = %+v", s)
	}
}

func TestWatch_recreatedInstanceIsNews(t *testing.T) {
	ctx := context.Background()
	b := testBraid(t, testRegistry(t))
	if _, err := b.Apply(ctx, b.db, "i1", Desired{}); err != nil {
		t.Fatal(err)
	}
	before := get(t, b, "i1").Version
	if _, err := b.db.Exec(ctx, "DELETE FROM braid_instance"); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Apply(ctx, b.db, "i1", Desired{}); err != nil {
		t.Fatal(err)
	}
	// Versions never repeat, so a watcher that missed the delete still sees
	// the new instance as a change.
	if after := get(t, b, "i1").Version; after <= before {
		t.Fatalf("version after re-create = %d, want above %d", after, before)
	}
}

func TestWatch_nextHonoursContext(t *testing.T) {
	b := testBraid(t, testRegistry(t))
	w := watch(t, b, Filter{})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := w.Next(ctx); err == nil {
		t.Fatal("Next on a cancelled context returned no error")
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal("second Close:", err)
	}
}
