package braid

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Anhui-tqhuang/eddy"
)

// Errors returned by Braid methods.
var (
	ErrNotFound = errors.New("braid: not found")
	// ErrDeleting: Apply on an instance that Delete is removing.
	ErrDeleting = errors.New("braid: instance is being deleted")
	// ErrSharedConflict: a shared node declared with another spec than the
	// one it was created with.
	ErrSharedConflict = errors.New("braid: shared node exists with a different spec")
	// ErrSharedReleased: a shared node declared after ReleaseShared.
	ErrSharedReleased = errors.New("braid: shared node has been released")
)

// MaxInstanceLen is the longest instance id Apply accepts, in bytes. An id
// travels as a NOTIFY payload, which Postgres limits to 8000 bytes.
const MaxInstanceLen = 1000

// Defaults for the options below.
const (
	DefaultResync    = 10 * time.Minute
	DefaultReadEvery = 10 * time.Minute
	DefaultPoll      = 30 * time.Second
)

// eddy kind names. Node and edge kinds get one eddy kind each, so each
// driver has its own retries and scheduling.
const (
	instanceKindName = "braid.instance"
	nodeKindPrefix   = "braid.node."
	edgeKindPrefix   = "braid.edge."
	notifyChannel    = "braid"
)

// Braid is a graph reconciler: callers Apply the desired nodes and edges of
// an instance, and the controller (db.Run with Options) calls drivers until
// the recorded state matches. Build one per process with New, with the same
// registrations on the API and controller sides.
type Braid struct {
	db        *eddy.DB
	reg       *compiled
	cfg       config
	instances eddy.Kind[string]
	nodeKinds map[string]eddy.Kind[int64]
	edgeKinds map[string]eddy.Kind[int64]
}

type config struct {
	resync    time.Duration
	readEvery time.Duration
	poll      time.Duration
	logger    *slog.Logger
}

// Option configures New.
type Option func(*config)

// WithResync sets how often every instance is planned again, to repair
// anything missed. Zero turns it off. The default is DefaultResync.
func WithResync(d time.Duration) Option { return func(c *config) { c.resync = d } }

// WithReadEvery sets how often each ready node is read through its driver
// to notice drift. Zero turns it off. The default is DefaultReadEvery.
func WithReadEvery(d time.Duration) Option { return func(c *config) { c.readEvery = d } }

// WithWatchPoll sets how often a Watcher checks for changes it may have
// missed, as a safety net under LISTEN/NOTIFY. The default is DefaultPoll.
func WithWatchPoll(d time.Duration) Option { return func(c *config) { c.poll = d } }

// WithLogger sets the logger; the default is slog.Default().
func WithLogger(l *slog.Logger) Option { return func(c *config) { c.logger = l } }

// New returns a Braid for the kinds in reg. It checks the registry (unknown
// kinds, cycles) and takes a copy, so later registrations do not reach it.
// Call Migrate first to create braid's tables.
func New(db *eddy.DB, reg *Registry, opts ...Option) (*Braid, error) {
	if db == nil || reg == nil {
		return nil, errors.New("braid: New: nil db or registry")
	}
	c, err := reg.compile()
	if err != nil {
		return nil, err
	}
	cfg := config{resync: DefaultResync, readEvery: DefaultReadEvery, poll: DefaultPoll, logger: slog.Default()}
	for _, opt := range opts {
		opt(&cfg)
	}
	if cfg.resync < 0 || cfg.readEvery < 0 || cfg.poll <= 0 || cfg.logger == nil {
		return nil, errors.New("braid: New: negative interval, non-positive poll or nil logger")
	}
	b := &Braid{
		db: db, reg: c, cfg: cfg,
		instances: eddy.NewKind[string](instanceKindName),
		nodeKinds: map[string]eddy.Kind[int64]{},
		edgeKinds: map[string]eddy.Kind[int64]{},
	}
	for name, nk := range c.nodes {
		b.nodeKinds[name] = eddy.NewKind[int64](nodeKindPrefix+name, kindOpts(nk.sched)...)
	}
	for name, ek := range c.edges {
		b.edgeKinds[name] = eddy.NewKind[int64](edgeKindPrefix+name, kindOpts(ek.sched)...)
	}
	return b, nil
}

func kindOpts(s []eddy.SchedulingOption) []eddy.KindOption {
	out := make([]eddy.KindOption, len(s))
	for i, o := range s {
		out[i] = o
	}
	return out
}

// Apply replaces the desired state of instance with d and schedules its
// reconcile, in one transaction: on a *eddy.Tx it joins the caller's
// transaction, on a *eddy.DB it runs its own. It returns the new generation.
//
// Elements of d that are new or whose spec changed are ensured; recorded
// elements missing from d are removed; elements that failed for good are
// tried again. A shared node in d is created if absent and must otherwise
// have the same spec (ErrSharedConflict).
func (b *Braid) Apply(ctx context.Context, s eddy.Session, instance string, d Desired) (int64, error) {
	if instance == "" {
		return 0, invalid("empty instance id")
	}
	if len(instance) > MaxInstanceLen {
		return 0, invalid("instance id longer than %d bytes", MaxInstanceLen)
	}
	if err := b.reg.validate(d); err != nil {
		return 0, err
	}
	var gen int64
	err := inTx(ctx, s, func(tx *eddy.Tx) error {
		var err error
		gen, err = b.apply(ctx, tx, instance, d)
		if err != nil {
			return err
		}
		return b.changed(ctx, tx, instance)
	})
	if err != nil {
		return 0, fmt.Errorf("braid: apply %s: %w", instance, err)
	}
	return gen, nil
}

// Delete removes every element of instance, in reverse dependency order,
// and then the instance itself. Shared nodes it used are kept. Calling it
// again is harmless and retries elements that failed for good.
func (b *Braid) Delete(ctx context.Context, s eddy.Session, instance string) error {
	err := inTx(ctx, s, func(tx *eddy.Tx) error {
		if err := markDeleting(ctx, tx, instance); err != nil {
			return err
		}
		return b.changed(ctx, tx, instance)
	})
	if err != nil {
		return fmt.Errorf("braid: delete %s: %w", instance, err)
	}
	return nil
}

// ReleaseShared lets a shared node be deleted: its driver's Delete runs
// once no instance uses it. Instances can no longer declare it
// (ErrSharedReleased).
func (b *Braid) ReleaseShared(ctx context.Context, s eddy.Session, key NodeKey) error {
	k, ok := b.nodeKinds[key.Kind]
	if !ok {
		return fmt.Errorf("braid: release %s: %w: unknown node kind", key, ErrInvalid)
	}
	err := inTx(ctx, s, func(tx *eddy.Tx) error {
		var id int64
		err := tx.QueryRow(ctx, `UPDATE braid_node SET removed = true, updated_at = now()
			WHERE instance = '' AND kind = $1 AND name = $2 RETURNING id`, key.Kind, key.Name).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		return tx.Enqueue(ctx, k.Of(id))
	})
	if err != nil {
		return fmt.Errorf("braid: release %s: %w", key, err)
	}
	return nil
}

// Get returns the recorded state of instance, or ErrNotFound. q may be the
// *eddy.DB or a transaction (to read what it wrote).
func (b *Braid) Get(ctx context.Context, q eddy.Querier, instance string) (State, error) {
	var states []State
	err := readTx(ctx, q, func(q eddy.Querier) error {
		var err error
		states, err = loadStates(ctx, q, []string{instance})
		return err
	})
	if err != nil {
		return State{}, fmt.Errorf("braid: get %s: %w", instance, err)
	}
	if len(states) == 0 {
		return State{}, fmt.Errorf("braid: get %s: %w", instance, ErrNotFound)
	}
	return states[0], nil
}

// Snapshot returns the state of every instance f matches, ordered by id, as
// of one moment.
func (b *Braid) Snapshot(ctx context.Context, f Filter) ([]State, error) {
	var states []State
	err := readTx(ctx, b.db, func(q eddy.Querier) error {
		ids, err := matchingIDs(ctx, q, f)
		if err != nil {
			return err
		}
		states, err = loadStates(ctx, q, ids)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("braid: snapshot: %w", err)
	}
	return states, nil
}

// changed records that instance changed (its version goes up and watchers
// are told when tx commits) and schedules its planner.
func (b *Braid) changed(ctx context.Context, tx *eddy.Tx, instances ...string) error {
	if err := touch(ctx, tx, instances); err != nil {
		return err
	}
	refs := make([]eddy.Ref, len(instances))
	for i, id := range instances {
		refs[i] = b.instances.Of(id)
	}
	return tx.Enqueue(ctx, refs...)
}

// inTx runs f in s's transaction, or in a new one when s is the DB. eddy
// has exactly these two Sessions.
func inTx(ctx context.Context, s eddy.Session, f func(tx *eddy.Tx) error) error {
	switch v := s.(type) {
	case *eddy.Tx:
		return f(v)
	case *eddy.DB:
		return v.InTx(ctx, f)
	default:
		return fmt.Errorf("braid: unsupported session %T", s)
	}
}

// readTx runs f in one repeatable-read snapshot when q is the DB, so a
// multi-query read is consistent; otherwise on q itself.
func readTx(ctx context.Context, q eddy.Querier, f func(q eddy.Querier) error) error {
	db, ok := q.(*eddy.DB)
	if !ok {
		return f(q)
	}
	return pgx.BeginTxFunc(ctx, db.Pool(), pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly},
		func(tx pgx.Tx) error { return f(tx) })
}
