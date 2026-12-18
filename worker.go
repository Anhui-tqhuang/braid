package braid

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/Anhui-tqhuang/eddy"
)

// maxErrorLen bounds a stored driver error, in bytes.
const maxErrorLen = 2048

// Options returns the eddy options that run braid's controller: give them
// to db.Run, alongside any options of your own.
//
//	db.Run(ctx, b.Options()...)
//
// The planner of each instance (kind braid.instance) only reads and writes
// braid's tables. Drivers run in jobs of their own, one eddy kind per braid
// kind (braid.node.<kind>, braid.edge.<kind>), so each has its own retries
// and scheduling.
func (b *Braid) Options() []eddy.Option {
	opts := []eddy.Option{eddy.Handle(b.instances, b.planInstance)}
	if b.cfg.resync > 0 {
		opts = append(opts, eddy.Resync(b.instances, b.cfg.resync, b.listInstances))
	}
	for name, k := range b.nodeKinds {
		opts = append(opts,
			eddy.Handle(k, func(ctx context.Context, id int64) error { return b.runNode(ctx, name, id) }),
			eddy.Record(k, func(ctx context.Context, id int64, o eddy.Outcome) error {
				return b.recordFailure(ctx, "braid_node", id, o)
			}))
	}
	for name, k := range b.edgeKinds {
		opts = append(opts,
			eddy.Handle(k, func(ctx context.Context, id int64) error { return b.runEdge(ctx, name, id) }),
			eddy.Record(k, func(ctx context.Context, id int64, o eddy.Outcome) error {
				return b.recordFailure(ctx, "braid_edge", id, o)
			}))
	}
	return opts
}

func (b *Braid) listInstances(ctx context.Context) ([]string, error) {
	rows, err := b.db.Query(ctx, `SELECT id FROM braid_instance`)
	if err != nil {
		return nil, fmt.Errorf("braid: list instances: %w", err)
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// planInstance is one planner pass over an instance: it hands every element
// that can proceed to its driver's job and records the phase.
func (b *Braid) planInstance(ctx context.Context, instance string) error {
	return b.db.InTx(ctx, func(tx *eddy.Tx) error {
		var deleting bool
		var phase Phase
		var gen, observed int64
		err := tx.QueryRow(ctx, `SELECT deleting, phase, generation, observed_generation
			FROM braid_instance WHERE id = $1 FOR UPDATE`, instance).Scan(&deleting, &phase, &gen, &observed)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("braid: plan %s: %w", instance, err)
		}
		in, kinds, err := b.planInput(ctx, tx, instance, deleting)
		if err != nil {
			return fmt.Errorf("braid: plan %s: %w", instance, err)
		}
		p := makePlan(in)
		if p.Done {
			return finishDelete(ctx, tx, instance)
		}
		if err := b.carryOut(ctx, tx, instance, p, kinds); err != nil {
			return fmt.Errorf("braid: plan %s: %w", instance, err)
		}
		newObserved := observed
		if p.Phase == PhaseReady {
			newObserved = gen
		}
		if p.Phase == phase && newObserved == observed && !p.marks() {
			return nil
		}
		if _, err := tx.Exec(ctx, `UPDATE braid_instance SET phase = $2, observed_generation = $3 WHERE id = $1`,
			instance, p.Phase, newObserved); err != nil {
			return fmt.Errorf("braid: plan %s: record phase: %w", instance, err)
		}
		return touch(ctx, tx, []string{instance})
	})
}

// marks reports whether carrying out p changes element states that callers
// can see.
func (p plan) marks() bool {
	return len(p.EnsureNodes)+len(p.RemoveNodes)+len(p.EnsureEdges)+len(p.RemoveEdges)+len(p.DropUses) > 0
}

// planInput reads what the planner needs, and the kind of each element so
// jobs can be enqueued.
func (b *Braid) planInput(ctx context.Context, tx *eddy.Tx, instance string, deleting bool) (planInput, map[int64]string, error) {
	in := planInput{Deleting: deleting}
	kinds := map[int64]string{}
	readEvery := b.cfg.readEvery.Seconds()
	rows, err := tx.Query(ctx, `
		SELECT id, kind, false, NOT removed, braid_node_hash(id) <> applied_hash, state,
			$2::float8 > 0 AND (read_at IS NULL OR read_at < now() - make_interval(secs => $2::float8)),
			ARRAY(SELECT target FROM braid_node_ref WHERE node = id AND NOT stale ORDER BY role),
			ARRAY(SELECT target FROM braid_node_ref WHERE node = id AND stale ORDER BY target)
		FROM braid_node WHERE instance = $1 AND instance <> ''
		UNION ALL
		SELECT n.id, n.kind, true, u.wanted, braid_node_hash(n.id) <> n.applied_hash, n.state,
			$2::float8 > 0 AND (n.read_at IS NULL OR n.read_at < now() - make_interval(secs => $2::float8)),
			'{}'::bigint[], '{}'::bigint[]
		FROM braid_node_use u JOIN braid_node n ON n.id = u.node WHERE u.instance = $1`, instance, readEvery)
	if err != nil {
		return in, nil, err
	}
	in.Nodes, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (pNode, error) {
		var n pNode
		err := r.Scan(&n.ID, &n.Kind, &n.Shared, &n.Want, &n.Dirty, &n.State, &n.ReadDue, &n.Refs, &n.Holds)
		return n, err
	})
	if err != nil {
		return in, nil, err
	}
	for _, n := range in.Nodes {
		kinds[n.ID] = n.Kind
	}
	rows, err = tx.Query(ctx, `SELECT id, kind, from_node, to_node, NOT removed, braid_edge_hash(id) <> applied_hash, state,
			ARRAY(SELECT target FROM braid_edge_ref WHERE edge = id AND NOT stale ORDER BY role),
			ARRAY(SELECT target FROM braid_edge_ref WHERE edge = id AND stale ORDER BY target)
		FROM braid_edge WHERE instance = $1`, instance)
	if err != nil {
		return in, nil, err
	}
	in.Edges, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (pEdge, error) {
		var e pEdge
		err := r.Scan(&e.ID, &e.Kind, &e.From, &e.To, &e.Want, &e.Dirty, &e.State, &e.Refs, &e.Holds)
		return e, err
	})
	if err != nil {
		return in, nil, err
	}
	for _, e := range in.Edges {
		kinds[-e.ID] = e.Kind // edges keyed by negated id
	}
	return in, kinds, nil
}

// carryOut marks the planned elements and enqueues their drivers' jobs.
func (b *Braid) carryOut(ctx context.Context, tx *eddy.Tx, instance string, p plan, kinds map[int64]string) error {
	marks := []struct {
		table, state string
		ids          []int64
	}{
		{"braid_node", string(StateEnsuring), p.EnsureNodes},
		{"braid_node", string(StateRemoving), p.RemoveNodes},
		{"braid_edge", string(StateEnsuring), p.EnsureEdges},
		{"braid_edge", string(StateRemoving), p.RemoveEdges},
	}
	for _, m := range marks {
		if len(m.ids) == 0 {
			continue
		}
		if _, err := tx.Exec(ctx, `UPDATE `+m.table+` SET state = $2, updated_at = now()
			WHERE id = ANY($1) AND state <> $2`, m.ids, m.state); err != nil {
			return fmt.Errorf("mark elements: %w", err)
		}
	}
	if len(p.DropUses) > 0 {
		if _, err := tx.Exec(ctx, `DELETE FROM braid_node_use WHERE instance = $1 AND node = ANY($2)`,
			instance, p.DropUses); err != nil {
			return fmt.Errorf("drop shared node uses: %w", err)
		}
		// Dropping a use changes only braid's tables, so nothing else wakes
		// this planner to take the next step.
		if err := tx.Enqueue(ctx, b.instances.Of(instance)); err != nil {
			return err
		}
	}
	var refs []eddy.Ref
	for _, ids := range [][]int64{p.EnsureNodes, p.RemoveNodes, p.ReadNodes, p.DropUses} {
		for _, id := range ids {
			refs = append(refs, b.nodeKinds[kinds[id]].Of(id))
		}
	}
	for _, ids := range [][]int64{p.EnsureEdges, p.RemoveEdges} {
		for _, id := range ids {
			refs = append(refs, b.edgeKinds[kinds[-id]].Of(id))
		}
	}
	if len(refs) == 0 {
		return nil
	}
	return tx.Enqueue(ctx, refs...)
}

// finishDelete removes a deleted instance once nothing of it is left, and
// tells watchers.
func finishDelete(ctx context.Context, tx *eddy.Tx, instance string) error {
	if _, err := tx.Exec(ctx, `DELETE FROM braid_instance WHERE id = $1`, instance); err != nil {
		return fmt.Errorf("braid: finish deleting %s: %w", instance, err)
	}
	if _, err := tx.Exec(ctx, `SELECT pg_notify('`+notifyChannel+`', $1)`, instance); err != nil {
		return fmt.Errorf("braid: finish deleting %s: %w", instance, err)
	}
	return nil
}

// settledSQL is true for a node t that can be relied on: ready, ensured
// with its current spec and inputs, and still wanted (a shared node stays
// usable after ReleaseShared while instances use it).
const settledSQL = `(t.state = 'ready' AND braid_node_hash(t.id) = t.applied_hash AND (t.instance = '' OR NOT t.removed))`

// nodeRow is a node as its job reads it.
type nodeRow struct {
	id                  int64
	instance            string
	key                 NodeKey
	spec                json.RawMessage
	want, applied       string // hash to ensure with; hash last ensured
	state               ElementState
	removed             bool
	last                Result
	readDue, dependents bool
}

func (n nodeRow) shared() bool  { return n.instance == "" }
func (n nodeRow) settled() bool { return n.state == StateReady && n.want == n.applied }

// runNode is the job of one node: delete it, ensure it, or read it,
// whichever its row calls for. A job that finds nothing to do (a duplicate,
// or one whose references changed since it was planned) does nothing; the
// planner enqueues it again when it can proceed.
func (b *Braid) runNode(ctx context.Context, kind string, id int64) error {
	n, err := b.loadNode(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("braid: node %d: %w", id, err)
	}
	driver := b.reg.nodes[kind].driver
	switch {
	case n.removed:
		return b.deleteNode(ctx, driver, n)
	case n.settled():
		if !n.readDue {
			return nil
		}
		return b.readNode(ctx, driver, n)
	default:
		return b.ensureNode(ctx, driver, n)
	}
}

func (b *Braid) loadNode(ctx context.Context, id int64) (nodeRow, error) {
	var n nodeRow
	var status, outputs []byte
	err := b.db.QueryRow(ctx, `
		SELECT n.id, n.instance, n.kind, n.name, n.spec, braid_node_hash(n.id), n.applied_hash, n.state, n.removed,
			n.status, n.outputs,
			$2::float8 > 0 AND (n.read_at IS NULL OR n.read_at < now() - make_interval(secs => $2::float8)),
			EXISTS (SELECT 1 FROM braid_node_use u WHERE u.node = n.id)
			OR EXISTS (SELECT 1 FROM braid_node_ref r WHERE r.target = n.id)
			OR EXISTS (SELECT 1 FROM braid_edge_ref r WHERE r.target = n.id)
			OR EXISTS (SELECT 1 FROM braid_edge e WHERE e.from_node = n.id OR e.to_node = n.id)
		FROM braid_node n WHERE n.id = $1`, id, b.cfg.readEvery.Seconds()).Scan(
		&n.id, &n.instance, &n.key.Kind, &n.key.Name, &n.spec, &n.want, &n.applied, &n.state, &n.removed,
		&status, &outputs, &n.readDue, &n.dependents)
	n.last = Result{Status: raw(status), Outputs: raw(outputs)}
	return n, err
}

// inputs returns the nodes an element references, by role, and whether all
// of them are settled. table and col name the element's reference table.
func (b *Braid) inputs(ctx context.Context, table, col string, id int64) (map[string]Input, bool, error) {
	rows, err := b.db.Query(ctx, `SELECT r.role, t.kind, t.name, t.outputs, `+settledSQL+`
		FROM `+table+` r JOIN braid_node t ON t.id = r.target WHERE r.`+col+` = $1 AND NOT r.stale`, id)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	in := map[string]Input{}
	ready := true
	for rows.Next() {
		var role string
		var k NodeKey
		var out []byte
		var ok bool
		if err := rows.Scan(&role, &k.Kind, &k.Name, &out, &ok); err != nil {
			return nil, false, err
		}
		ready = ready && ok
		in[role] = Input{Key: k, Outputs: raw(out)}
	}
	if len(in) == 0 {
		in = nil
	}
	return in, ready, rows.Err()
}

func (b *Braid) ensureNode(ctx context.Context, d NodeDriver, n nodeRow) error {
	in, ready, err := b.inputs(ctx, "braid_node_ref", "node", n.id)
	if err != nil {
		return fmt.Errorf("braid: node %s: read inputs: %w", n.key, err)
	}
	if !ready {
		return nil
	}
	res, derr := d.Ensure(ctx, NodeRequest{Instance: n.instance, Key: n.key, Spec: n.spec, Last: n.last, Inputs: in})
	return b.recordResult(ctx, "braid_node", n.id, n.instance, n.want, res, derr)
}

func (b *Braid) readNode(ctx context.Context, d NodeDriver, n nodeRow) error {
	in, _, err := b.inputs(ctx, "braid_node_ref", "node", n.id)
	if err != nil {
		return fmt.Errorf("braid: node %s: read inputs: %w", n.key, err)
	}
	res, derr := d.Read(ctx, NodeRequest{Instance: n.instance, Key: n.key, Spec: n.spec, Last: n.last, Inputs: in})
	if errors.Is(derr, ErrGone) {
		// Drifted away: forget it was ensured, so the planner ensures it again.
		return b.db.InTx(ctx, func(tx *eddy.Tx) error {
			if _, err := tx.Exec(ctx, `UPDATE braid_node SET applied_hash = '', state = 'pending', read_at = now(),
				updated_at = now() WHERE id = $1`, n.id); err != nil {
				return fmt.Errorf("braid: node %s: record drift: %w", n.key, err)
			}
			return b.changedElement(ctx, tx, n.id, n.instance, true)
		})
	}
	if derr != nil {
		return derr
	}
	_, err = b.db.Exec(ctx, `UPDATE braid_node SET read_at = now() WHERE id = $1`, n.id)
	if err != nil {
		return fmt.Errorf("braid: node %s: record read: %w", n.key, err)
	}
	if string(res.Status) == string(n.last.Status) && string(res.Outputs) == string(n.last.Outputs) {
		return nil
	}
	return b.recordResult(ctx, "braid_node", n.id, n.instance, n.want, res, nil)
}

func (b *Braid) deleteNode(ctx context.Context, d NodeDriver, n nodeRow) error {
	if n.dependents {
		return nil // a use, a reference or an edge still holds it
	}
	if err := d.Delete(ctx, NodeRequest{Instance: n.instance, Key: n.key, Spec: n.spec, Last: n.last}); err != nil {
		return b.recordResult(ctx, "braid_node", n.id, n.instance, n.want, Result{}, err)
	}
	return b.db.InTx(ctx, func(tx *eddy.Tx) error {
		tag, err := tx.Exec(ctx, `DELETE FROM braid_node WHERE id = $1 AND removed`, n.id)
		if err != nil {
			return fmt.Errorf("braid: node %s: remove row: %w", n.key, err)
		}
		if tag.RowsAffected() == 0 {
			// Declared again while being deleted: it must be created anew.
			if _, err := tx.Exec(ctx, `UPDATE braid_node SET applied_hash = '', state = 'pending', status = NULL,
				outputs = NULL, updated_at = now() WHERE id = $1`, n.id); err != nil {
				return fmt.Errorf("braid: node %s: reset: %w", n.key, err)
			}
		}
		if n.shared() {
			return nil
		}
		return b.changed(ctx, tx, n.instance)
	})
}

// runEdge is the job of one edge: remove it or ensure it.
func (b *Braid) runEdge(ctx context.Context, kind string, id int64) error {
	var instance, want, applied string
	var from, to NodeKey
	var spec json.RawMessage
	var state ElementState
	var removed bool
	var status, outputs []byte
	err := b.db.QueryRow(ctx, `
		SELECT e.instance, f.kind, f.name, t.kind, t.name, e.spec, braid_edge_hash(e.id), e.applied_hash,
			e.state, e.removed, e.status, e.outputs
		FROM braid_edge e
		JOIN braid_node f ON f.id = e.from_node
		JOIN braid_node t ON t.id = e.to_node
		WHERE e.id = $1`, id).Scan(&instance, &from.Kind, &from.Name, &to.Kind, &to.Name,
		&spec, &want, &applied, &state, &removed, &status, &outputs)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("braid: edge %d: %w", id, err)
	}
	in, ready, err := b.edgeInputs(ctx, id)
	if err != nil {
		return fmt.Errorf("braid: edge %d: read inputs: %w", id, err)
	}
	driver := b.reg.edges[kind].driver
	req := EdgeRequest{Instance: instance, Kind: kind, From: from, To: to, Spec: spec, Inputs: in,
		Last: Result{Status: raw(status), Outputs: raw(outputs)}}
	switch {
	case removed:
		if err := driver.Remove(ctx, req); err != nil {
			return b.recordResult(ctx, "braid_edge", id, instance, want, Result{}, err)
		}
		return b.db.InTx(ctx, func(tx *eddy.Tx) error {
			if _, err := tx.Exec(ctx, `DELETE FROM braid_edge WHERE id = $1 AND removed`, id); err != nil {
				return fmt.Errorf("braid: edge %d: remove row: %w", id, err)
			}
			if _, err := tx.Exec(ctx, `UPDATE braid_edge SET applied_hash = '', state = 'pending', updated_at = now()
				WHERE id = $1`, id); err != nil {
				return fmt.Errorf("braid: edge %d: reset: %w", id, err)
			}
			return b.changed(ctx, tx, instance)
		})
	case state == StateReady && want == applied, !ready:
		return nil
	default:
		res, derr := driver.Ensure(ctx, req)
		return b.recordResult(ctx, "braid_edge", id, instance, want, res, derr)
	}
}

// edgeInputs returns an edge's two nodes and the nodes it references, by
// role, and whether all of them are settled.
func (b *Braid) edgeInputs(ctx context.Context, id int64) (map[string]Input, bool, error) {
	in, ready, err := b.inputs(ctx, "braid_edge_ref", "edge", id)
	if err != nil {
		return nil, false, err
	}
	if in == nil {
		in = map[string]Input{}
	}
	rows, err := b.db.Query(ctx, `
		SELECT '`+RoleFrom+`', t.kind, t.name, t.outputs, `+settledSQL+`
		FROM braid_edge e JOIN braid_node t ON t.id = e.from_node WHERE e.id = $1
		UNION ALL
		SELECT '`+RoleTo+`', t.kind, t.name, t.outputs, `+settledSQL+`
		FROM braid_edge e JOIN braid_node t ON t.id = e.to_node WHERE e.id = $1`, id)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	for rows.Next() {
		var role string
		var k NodeKey
		var out []byte
		var ok bool
		if err := rows.Scan(&role, &k.Kind, &k.Name, &out, &ok); err != nil {
			return nil, false, err
		}
		ready = ready && ok
		in[role] = Input{Key: k, Outputs: raw(out)}
	}
	return in, ready, rows.Err()
}

// recordResult saves what a driver returned for an element, in the same
// transaction as telling watchers and, when it matters, the planner. It
// returns derr, so eddy retries a failure or polls a Pending.
func (b *Braid) recordResult(ctx context.Context, table string, id int64, instance, used string, res Result, derr error) error {
	_, pending := eddy.RetryDelay(derr)
	err := b.db.InTx(ctx, func(tx *eddy.Tx) error {
		var err error
		switch {
		case derr == nil:
			readAt := ""
			if table == "braid_node" {
				readAt = ", read_at = now()"
			}
			_, err = tx.Exec(ctx, `UPDATE `+table+` SET applied_hash = $2, status = $3, outputs = $4, error = NULL,
				state = CASE WHEN `+table+`_hash(id) = $2 AND NOT removed THEN 'ready' ELSE 'pending' END,
				updated_at = now()`+readAt+` WHERE id = $1`, id, used, jsonOrNull(res.Status), jsonOrNull(res.Outputs))
		case pending:
			_, err = tx.Exec(ctx, `UPDATE `+table+` SET status = coalesce($2, status), error = NULL, updated_at = now()
				WHERE id = $1`, id, jsonOrNull(res.Status))
		default:
			_, err = tx.Exec(ctx, `UPDATE `+table+` SET error = $2, updated_at = now() WHERE id = $1`,
				id, truncate(derr.Error(), maxErrorLen))
		}
		if err != nil {
			return fmt.Errorf("braid: record result of %s %d: %w", table, id, err)
		}
		if derr == nil {
			// Ensured with its current references: let go of the old ones.
			refTable, col := "braid_node_ref", "node"
			if table == "braid_edge" {
				refTable, col = "braid_edge_ref", "edge"
			}
			if _, err := tx.Exec(ctx, `DELETE FROM `+refTable+` WHERE `+col+` = $1 AND stale
				AND `+table+`_hash($1) = $2`, id, used); err != nil {
				return fmt.Errorf("braid: release old references of %s %d: %w", table, id, err)
			}
		}
		// Readiness changes only on success; the rest is news for watchers.
		return b.changedElement(ctx, tx, id, instance, derr == nil)
	})
	if err != nil {
		return errors.Join(derr, err)
	}
	return derr
}

// recordFailure marks an element failed once eddy gives up on it: a
// Permanent error, or its last attempt.
func (b *Braid) recordFailure(ctx context.Context, table string, id int64, o eddy.Outcome) error {
	if !o.Final || o.Err == nil {
		return nil
	}
	return b.db.InTx(ctx, func(tx *eddy.Tx) error {
		var instance string
		err := tx.QueryRow(ctx, `UPDATE `+table+` SET state = 'failed', updated_at = now() WHERE id = $1
			RETURNING instance`, id).Scan(&instance)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("braid: mark %s %d failed: %w", table, id, err)
		}
		return b.changedElement(ctx, tx, id, instance, true)
	})
}

// changedElement records a change to an element for every instance that
// sees it: its own, or every instance using a shared node. plan also wakes
// their planners.
func (b *Braid) changedElement(ctx context.Context, tx *eddy.Tx, id int64, instance string, plan bool) error {
	instances := []string{instance}
	if instance == "" {
		rows, err := tx.Query(ctx, `SELECT instance FROM braid_node_use WHERE node = $1`, id)
		if err != nil {
			return fmt.Errorf("braid: users of node %d: %w", id, err)
		}
		if instances, err = pgx.CollectRows(rows, pgx.RowTo[string]); err != nil {
			return fmt.Errorf("braid: users of node %d: %w", id, err)
		}
	}
	if !plan {
		return touch(ctx, tx, instances)
	}
	return b.changed(ctx, tx, instances...)
}

// jsonOrNull is a driver's JSON as a query argument: SQL NULL when empty.
func jsonOrNull(m json.RawMessage) any {
	if len(m) == 0 {
		return nil
	}
	return string(m)
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && s[n]&0xC0 == 0x80 { // do not cut a UTF-8 sequence
		n--
	}
	return s[:n]
}
