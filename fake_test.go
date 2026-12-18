package braid

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/Anhui-tqhuang/eddy"
)

// world is a fake outside world: drivers record what exists in it, and
// every call is reported on calls so tests can wait for it.
type world struct {
	mu      sync.Mutex
	exists  map[string]json.RawMessage  // key -> spec
	inputs  map[string]map[string]Input // element key -> what its driver last got
	fail    map[string]error            // next Ensure of key returns this, then it is cleared unless sticky
	sticky  map[string]bool
	pending map[string]int // Ensure of key returns Pending this many more times
	calls   chan string
}

func newWorld() *world {
	return &world{
		exists:  map[string]json.RawMessage{},
		inputs:  map[string]map[string]Input{},
		fail:    map[string]error{},
		sticky:  map[string]bool{},
		pending: map[string]int{},
		calls:   make(chan string, 10000),
	}
}

func (w *world) has(key string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	_, ok := w.exists[key]
	return ok
}

func (w *world) forget(key string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.exists, key)
}

func (w *world) failWith(key string, err error, sticky bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.fail[key], w.sticky[key] = err, sticky
}

func (w *world) heal(key string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.fail, key)
	delete(w.sticky, key)
}

func (w *world) pendFor(key string, times int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.pending[key] = times
}

func (w *world) inputsOf(key string) map[string]Input {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.inputs[key]
}

// ensure is the shared body of both Ensure methods.
func (w *world) ensure(key string, spec json.RawMessage) (Result, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err, ok := w.fail[key]; ok {
		if !w.sticky[key] {
			delete(w.fail, key)
		}
		w.report("fail " + key)
		return Result{}, err
	}
	if n := w.pending[key]; n > 0 {
		w.pending[key] = n - 1
		w.report("pending " + key)
		return Result{Status: json.RawMessage(fmt.Sprintf(`{"left":%d}`, n-1))}, Pending(10 * time.Millisecond)
	}
	w.exists[key] = spec
	w.report("ensure " + key)
	// Outputs carry the spec, so a new spec means new outputs for whatever
	// references this element.
	out, _ := json.Marshal(map[string]any{"id": key, "spec": specOrNull(spec)})
	return Result{Status: json.RawMessage(`{"ok":true}`), Outputs: out}, nil
}

func (w *world) remove(verb, key string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.exists, key)
	w.report(verb + " " + key)
}

// report must be called with mu held.
func (w *world) report(call string) {
	select {
	case w.calls <- call:
	default:
		panic("world: calls channel full")
	}
}

type fakeNode struct{ w *world }

func (f fakeNode) Ensure(_ context.Context, r NodeRequest) (Result, error) {
	key := r.Key.String()
	f.w.mu.Lock()
	f.w.inputs[key] = r.Inputs
	f.w.mu.Unlock()
	return f.w.ensure(key, r.Spec)
}

func (f fakeNode) Read(_ context.Context, r NodeRequest) (Result, error) {
	key := r.Key.String()
	if !f.w.has(key) {
		f.w.mu.Lock()
		f.w.report("gone " + key)
		f.w.mu.Unlock()
		return Result{}, ErrGone
	}
	return r.Last, nil
}

func (f fakeNode) Delete(_ context.Context, r NodeRequest) error {
	f.w.remove("delete", r.Key.String())
	return nil
}

type fakeEdge struct{ w *world }

func edgeKey(kind string, from, to NodeKey) string {
	return kind + " " + from.String() + "->" + to.String()
}

func (f fakeEdge) Ensure(_ context.Context, r EdgeRequest) (Result, error) {
	if len(r.Inputs[RoleFrom].Outputs) == 0 || len(r.Inputs[RoleTo].Outputs) == 0 {
		return Result{}, Permanent(errors.New("edge ensured before its nodes have outputs"))
	}
	key := edgeKey(r.Kind, r.From, r.To)
	f.w.mu.Lock()
	f.w.inputs[key] = r.Inputs
	f.w.mu.Unlock()
	return f.w.ensure(key, r.Spec)
}

func (f fakeEdge) Remove(_ context.Context, r EdgeRequest) error {
	f.w.remove("remove", edgeKey(r.Kind, r.From, r.To))
	return nil
}

// outputID returns the "id" a fake driver put in its outputs.
func outputID(t *testing.T, out json.RawMessage) string {
	t.Helper()
	var v struct{ ID string }
	if err := json.Unmarshal(out, &v); err != nil {
		t.Fatalf("outputs %s: %v", out, err)
	}
	return v.ID
}

// worldRegistry is testRegistry with drivers that act on w.
func worldRegistry(t *testing.T, w *world) *Registry {
	t.Helper()
	r := NewRegistry()
	must(t, r.Node("net", fakeNode{w}))
	must(t, r.Node("vm", fakeNode{w}, Ref("network", "net")))
	must(t, r.Node("disk", fakeNode{w}))
	must(t, r.Node("key", fakeNode{w}))
	must(t, r.Edge("attach", "vm", "disk", fakeEdge{w}))
	must(t, r.Edge("mount", "vm", "disk", fakeEdge{w}, Ref("key", "key")))
	return r
}

// runController runs the controller as the only replica until the test
// ends.
func runController(t *testing.T, b *Braid) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	opts := append(b.Options(), eddy.WithElector(eddy.Solo()), eddy.WithLogger(quiet))
	go func() { done <- b.db.Run(ctx, opts...) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run: %v", err)
		}
	})
}

// watch opens a Watcher for the test.
func watch(t *testing.T, b *Braid, f Filter) *Watcher {
	t.Helper()
	w, err := b.Watch(context.Background(), f)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	return w
}

// await reads states from w until one of instance satisfies cond.
func await(t *testing.T, w *Watcher, instance string, cond func(State) bool) State {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	var last State
	for {
		s, err := w.Next(ctx)
		if err != nil {
			t.Fatalf("waiting for %s (last seen %+v): %v", instance, last, err)
		}
		if s.Instance != instance {
			continue
		}
		last = s
		if cond(s) {
			return s
		}
	}
}

func caught(s State) bool { return s.Caught() }

// calls drains what the world has seen so far, waiting until want (if
// given) has been seen.
func (w *world) callsUntil(t *testing.T, want string) []string {
	t.Helper()
	var got []string
	timeout := time.After(waitFor)
	for {
		select {
		case c := <-w.calls:
			got = append(got, c)
			if c == want {
				return got
			}
		case <-timeout:
			t.Fatalf("never saw %q; saw %v", want, got)
		}
	}
}

// drain returns the calls already reported, without waiting.
func (w *world) drain() []string {
	var got []string
	for {
		select {
		case c := <-w.calls:
			got = append(got, c)
		default:
			return got
		}
	}
}
