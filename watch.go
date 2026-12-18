package braid

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Anhui-tqhuang/eddy"
)

// Watcher follows the state of the instances a Filter selects. Its first
// Next calls return every matching instance as it is now; after that, Next
// returns an instance's state each time it changes. Delivery is by state,
// not by event: changes that come close together may arrive as one, and
// only the latest state is returned.
//
// It listens for braid's notifications on a connection of its own, checks
// for changes every WithWatchPoll interval in case one was missed, and, if
// its connection drops, connects again and catches up with every instance
// that changed meanwhile. A Watcher is not safe for concurrent use.
type Watcher struct {
	b     *Braid
	f     Filter
	conn  *pgx.Conn
	known map[string]int64 // instance -> version last returned
	queue []State
	poll  time.Time // when the next catch-up is due
}

// Watch starts following the instances f selects. Close the Watcher when
// done with it.
func (b *Braid) Watch(ctx context.Context, f Filter) (*Watcher, error) {
	w := &Watcher{b: b, f: f, known: map[string]int64{}}
	if err := w.connect(ctx); err != nil {
		return nil, err
	}
	return w, nil
}

// Next returns the next state, waiting until there is one or ctx is done.
// A deleted instance is returned once more with PhaseDeleted.
func (w *Watcher) Next(ctx context.Context) (State, error) {
	for len(w.queue) == 0 {
		if err := w.wait(ctx); err != nil {
			return State{}, err
		}
	}
	s := w.queue[0]
	w.queue = w.queue[1:]
	return s, nil
}

// Close stops watching and closes the Watcher's connection.
func (w *Watcher) Close() error {
	if w.conn == nil {
		return nil
	}
	err := w.conn.Close(context.Background())
	w.conn = nil
	return err
}

// connect opens a listening connection and then catches up: listening
// first means no change committed after the catch-up read is missed.
func (w *Watcher) connect(ctx context.Context) error {
	pc, err := w.b.db.Pool().Acquire(ctx)
	if err != nil {
		return fmt.Errorf("braid: watch: connect: %w", err)
	}
	// The connection leaves the pool: a listening connection must not be
	// handed to anyone else.
	conn := pc.Hijack()
	if _, err := conn.Exec(ctx, "LISTEN "+notifyChannel); err != nil {
		_ = conn.Close(context.WithoutCancel(ctx))
		return fmt.Errorf("braid: watch: listen: %w", err)
	}
	w.conn = conn
	return w.catchUp(ctx)
}

// wait blocks for one notification or one poll interval, and queues what
// changed.
func (w *Watcher) wait(ctx context.Context) error {
	if w.conn == nil {
		if err := w.connect(ctx); err != nil {
			return err
		}
		if len(w.queue) > 0 {
			return nil
		}
	}
	// The poll runs on its own clock: notifications, even ones the filter
	// drops, do not put it off.
	if !time.Now().Before(w.poll) {
		return w.catchUp(ctx)
	}
	wctx, cancel := context.WithDeadline(ctx, w.poll)
	defer cancel()
	n, err := w.conn.WaitForNotification(wctx)
	switch {
	case err == nil:
		if !w.f.match(n.Payload) {
			return nil
		}
		return w.refresh(ctx, []string{n.Payload})
	case ctx.Err() != nil:
		return ctx.Err()
	case errors.Is(err, context.DeadlineExceeded):
		return w.catchUp(ctx)
	default:
		// The connection is broken: drop it and connect again on the next
		// wait, catching up then.
		w.b.cfg.logger.WarnContext(ctx, "braid: watch connection lost, reconnecting", "error", err)
		_ = w.Close()
		return nil
	}
}

// catchUp compares every matching instance's version with what was last
// returned, and queues the ones that changed or disappeared.
func (w *Watcher) catchUp(ctx context.Context) error {
	w.poll = time.Now().Add(w.b.cfg.poll)
	ids, err := matchingIDs(ctx, w.b.db, w.f)
	if err != nil {
		return fmt.Errorf("braid: watch: %w", err)
	}
	present := make(map[string]bool, len(ids))
	for _, id := range ids {
		present[id] = true
	}
	var gone []string
	for id := range w.known {
		if !present[id] {
			gone = append(gone, id)
		}
	}
	rows, err := w.b.db.Query(ctx, `SELECT id FROM braid_instance i
		WHERE id = ANY($1::text[]) AND version IS DISTINCT FROM ($2::jsonb ->> id)::bigint`, ids, w.known)
	if err != nil {
		return fmt.Errorf("braid: watch: %w", err)
	}
	changed, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return fmt.Errorf("braid: watch: %w", err)
	}
	return w.refresh(ctx, append(changed, gone...))
}

// refresh reads the listed instances and queues those newer than what was
// last returned, and a deleted state for those that are gone.
func (w *Watcher) refresh(ctx context.Context, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	var states []State
	err := readTx(ctx, w.b.db, func(q eddy.Querier) error {
		var err error
		states, err = loadStates(ctx, q, ids)
		return err
	})
	if err != nil {
		return fmt.Errorf("braid: watch: %w", err)
	}
	found := make(map[string]bool, len(states))
	for _, s := range states {
		found[s.Instance] = true
		// Versions only go up and are never reused, so a different one is
		// news.
		if v, seen := w.known[s.Instance]; !seen || s.Version != v {
			w.known[s.Instance] = s.Version
			w.queue = append(w.queue, s)
		}
	}
	for _, id := range ids {
		if _, seen := w.known[id]; seen && !found[id] {
			delete(w.known, id)
			w.queue = append(w.queue, State{Instance: id, Phase: PhaseDeleted})
		}
	}
	return nil
}
