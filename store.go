package braid

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/Anhui-tqhuang/eddy"
)

// apply writes d as instance's desired state. It runs inside the caller's
// transaction.
func (b *Braid) apply(ctx context.Context, tx *eddy.Tx, instance string, d Desired) (int64, error) {
	gen, err := upsertInstance(ctx, tx, instance)
	if err != nil {
		return 0, err
	}
	ids, err := upsertNodes(ctx, tx, instance, d.Nodes)
	if err != nil {
		return 0, err
	}
	if err := upsertEdges(ctx, tx, instance, d.Edges, ids); err != nil {
		return 0, err
	}
	// An Apply is a new write: elements that failed for good get another go.
	for _, table := range []string{"braid_node", "braid_edge"} {
		if _, err := tx.Exec(ctx, `UPDATE `+table+` SET state = 'pending', updated_at = now()
			WHERE instance = $1 AND state = 'failed'`, instance); err != nil {
			return 0, fmt.Errorf("retry failed elements: %w", err)
		}
	}
	return gen, nil
}

// upsertInstance creates the instance, or bumps its generation, holding its
// row lock for the rest of the transaction.
func upsertInstance(ctx context.Context, tx *eddy.Tx, instance string) (int64, error) {
	var deleting bool
	err := tx.QueryRow(ctx, `SELECT deleting FROM braid_instance WHERE id = $1 FOR UPDATE`, instance).Scan(&deleting)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
	case err != nil:
		return 0, fmt.Errorf("lock instance: %w", err)
	case deleting:
		return 0, ErrDeleting
	}
	var gen int64
	err = tx.QueryRow(ctx, `INSERT INTO braid_instance (id) VALUES ($1)
		ON CONFLICT (id) DO UPDATE SET generation = braid_instance.generation + 1, phase = 'waiting'
		RETURNING generation`, instance).Scan(&gen)
	if err != nil {
		return 0, fmt.Errorf("write instance: %w", err)
	}
	return gen, nil
}

// upsertNodes writes the instance's own nodes and its uses of shared nodes,
// marks the rest removed, and returns the id of every declared node.
func upsertNodes(ctx context.Context, tx *eddy.Tx, instance string, nodes []Node) (map[NodeKey]int64, error) {
	var kinds, names, specs []string
	var shared []Node
	for _, n := range nodes {
		if n.Shared {
			shared = append(shared, n)
			continue
		}
		kinds, names, specs = append(kinds, n.Kind), append(names, n.Name), append(specs, string(specOrNull(n.Spec)))
	}
	ids := make(map[NodeKey]int64, len(nodes))
	rows, err := tx.Query(ctx, `INSERT INTO braid_node (instance, kind, name, spec)
		SELECT $1, k, n, s::jsonb FROM unnest($2::text[], $3::text[], $4::text[]) AS t(k, n, s)
		ON CONFLICT (instance, kind, name) DO UPDATE SET
			spec = excluded.spec,
			removed = false,
			state = CASE WHEN braid_node.state = 'ready' AND braid_node.applied_hash <> md5(excluded.spec::text)
				THEN 'pending' ELSE braid_node.state END,
			updated_at = now()
		RETURNING kind, name, id`, instance, kinds, names, specs)
	if err != nil {
		return nil, fmt.Errorf("write nodes: %w", err)
	}
	if err := collectIDs(rows, ids); err != nil {
		return nil, fmt.Errorf("write nodes: %w", err)
	}
	if _, err := tx.Exec(ctx, `UPDATE braid_node SET removed = true, updated_at = now()
		WHERE instance = $1 AND NOT removed
		AND (kind, name) NOT IN (SELECT * FROM unnest($2::text[], $3::text[]))`, instance, kinds, names); err != nil {
		return nil, fmt.Errorf("mark dropped nodes: %w", err)
	}
	used := []int64{}
	for _, n := range shared {
		id, err := useShared(ctx, tx, instance, n)
		if err != nil {
			return nil, err
		}
		ids[n.Key()] = id
		used = append(used, id)
	}
	if _, err := tx.Exec(ctx, `UPDATE braid_node_use SET wanted = false
		WHERE instance = $1 AND wanted AND node <> ALL($2::bigint[])`, instance, used); err != nil {
		return nil, fmt.Errorf("mark dropped shared nodes: %w", err)
	}
	return ids, nil
}

// useShared creates the shared node if absent, checks its spec, and records
// that instance uses it.
func useShared(ctx context.Context, tx *eddy.Tx, instance string, n Node) (int64, error) {
	s := string(specOrNull(n.Spec))
	if _, err := tx.Exec(ctx, `INSERT INTO braid_node (instance, kind, name, spec) VALUES ('', $1, $2, $3::jsonb)
		ON CONFLICT (instance, kind, name) DO NOTHING`, n.Kind, n.Name, s); err != nil {
		return 0, fmt.Errorf("write shared node %s: %w", n.Key(), err)
	}
	var id int64
	var same, removed bool
	err := tx.QueryRow(ctx, `SELECT id, spec_hash = md5($3::jsonb::text), removed FROM braid_node
		WHERE instance = '' AND kind = $1 AND name = $2 FOR SHARE`, n.Kind, n.Name, s).Scan(&id, &same, &removed)
	if err != nil {
		return 0, fmt.Errorf("read shared node %s: %w", n.Key(), err)
	}
	switch {
	case removed:
		return 0, fmt.Errorf("%w: %s", ErrSharedReleased, n.Key())
	case !same:
		return 0, fmt.Errorf("%w: %s", ErrSharedConflict, n.Key())
	}
	if _, err := tx.Exec(ctx, `INSERT INTO braid_node_use (instance, node) VALUES ($1, $2)
		ON CONFLICT (instance, node) DO UPDATE SET wanted = true`, instance, id); err != nil {
		return 0, fmt.Errorf("use shared node %s: %w", n.Key(), err)
	}
	if _, err := tx.Exec(ctx, `UPDATE braid_node SET state = 'pending', updated_at = now()
		WHERE id = $1 AND state = 'failed'`, id); err != nil {
		return 0, fmt.Errorf("retry shared node %s: %w", n.Key(), err)
	}
	return id, nil
}

func collectIDs(rows pgx.Rows, ids map[NodeKey]int64) error {
	defer rows.Close()
	for rows.Next() {
		var k NodeKey
		var id int64
		if err := rows.Scan(&k.Kind, &k.Name, &id); err != nil {
			return err
		}
		ids[k] = id
	}
	return rows.Err()
}

// upsertEdges writes the instance's edges and marks the rest removed.
func upsertEdges(ctx context.Context, tx *eddy.Tx, instance string, edges []Edge, ids map[NodeKey]int64) error {
	kinds := make([]string, len(edges))
	froms := make([]int64, len(edges))
	tos := make([]int64, len(edges))
	specs := make([]string, len(edges))
	for i, e := range edges {
		kinds[i], froms[i], tos[i], specs[i] = e.Kind, ids[e.From], ids[e.To], string(specOrNull(e.Spec))
	}
	rows, err := tx.Query(ctx, `INSERT INTO braid_edge (instance, kind, from_node, to_node, spec)
		SELECT $1, k, f, t, s::jsonb FROM unnest($2::text[], $3::bigint[], $4::bigint[], $5::text[]) AS x(k, f, t, s)
		ON CONFLICT (instance, kind, from_node, to_node) DO UPDATE SET
			spec = excluded.spec,
			removed = false,
			state = CASE WHEN braid_edge.state = 'ready' AND braid_edge.applied_hash <> md5(excluded.spec::text)
				THEN 'pending' ELSE braid_edge.state END,
			updated_at = now()
		RETURNING id`, instance, kinds, froms, tos, specs)
	if err != nil {
		return fmt.Errorf("write edges: %w", err)
	}
	kept, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return fmt.Errorf("write edges: %w", err)
	}
	if _, err := tx.Exec(ctx, `UPDATE braid_edge SET removed = true, updated_at = now()
		WHERE instance = $1 AND NOT removed AND id <> ALL(coalesce($2::bigint[], '{}'))`, instance, kept); err != nil {
		return fmt.Errorf("mark dropped edges: %w", err)
	}
	return nil
}

// markDeleting starts deleting instance: every element is unwanted, and
// elements that failed for good are tried again.
func markDeleting(ctx context.Context, tx *eddy.Tx, instance string) error {
	tag, err := tx.Exec(ctx, `UPDATE braid_instance
		SET deleting = true, phase = 'deleting', generation = generation + (NOT deleting)::int
		WHERE id = $1`, instance)
	if err != nil {
		return fmt.Errorf("mark instance: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	stmts := []string{
		`UPDATE braid_node SET removed = true, updated_at = now() WHERE instance = $1 AND NOT removed`,
		`UPDATE braid_edge SET removed = true, updated_at = now() WHERE instance = $1 AND NOT removed`,
		`UPDATE braid_node_use SET wanted = false WHERE instance = $1 AND wanted`,
		`UPDATE braid_node SET state = 'pending', updated_at = now() WHERE instance = $1 AND state = 'failed'`,
		`UPDATE braid_edge SET state = 'pending', updated_at = now() WHERE instance = $1 AND state = 'failed'`,
	}
	for _, stmt := range stmts {
		if _, err := tx.Exec(ctx, stmt, instance); err != nil {
			return fmt.Errorf("mark elements: %w", err)
		}
	}
	return nil
}

// touch bumps the version of each instance and tells watchers once the
// transaction commits. The version update takes the instance's row lock, so
// versions of one instance only go up.
func touch(ctx context.Context, q eddy.Querier, instances []string) error {
	if len(instances) == 0 {
		return nil
	}
	_, err := q.Exec(ctx, `WITH t AS (
			UPDATE braid_instance SET version = version + 1, updated_at = now()
			WHERE id = ANY($1::text[]) RETURNING id)
		SELECT count(pg_notify('`+notifyChannel+`', id)) FROM t`, instances)
	if err != nil {
		return fmt.Errorf("record change: %w", err)
	}
	return nil
}

// matchingIDs lists the ids of the instances f selects, in order.
func matchingIDs(ctx context.Context, q eddy.Querier, f Filter) ([]string, error) {
	rows, err := q.Query(ctx, `SELECT id FROM braid_instance
		WHERE (coalesce(cardinality($1::text[]), 0) = 0 OR id = ANY($1::text[])) AND starts_with(id, $2)
		ORDER BY id`, f.Instances, f.Prefix)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// loadStates reads the state of each listed instance that exists, ordered
// by id.
func loadStates(ctx context.Context, q eddy.Querier, ids []string) ([]State, error) {
	rows, err := q.Query(ctx, `SELECT id, phase, generation, observed_generation, version
		FROM braid_instance WHERE id = ANY($1::text[]) ORDER BY id`, ids)
	if err != nil {
		return nil, fmt.Errorf("read instances: %w", err)
	}
	states, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (State, error) {
		var s State
		err := r.Scan(&s.Instance, &s.Phase, &s.Generation, &s.ObservedGeneration, &s.Version)
		return s, err
	})
	if err != nil || len(states) == 0 {
		return nil, err
	}
	at := make(map[string]int, len(states))
	for i, s := range states {
		at[s.Instance] = i
	}
	if err := loadNodes(ctx, q, ids, states, at); err != nil {
		return nil, err
	}
	if err := loadEdges(ctx, q, ids, states, at); err != nil {
		return nil, err
	}
	return states, nil
}

func loadNodes(ctx context.Context, q eddy.Querier, ids []string, states []State, at map[string]int) error {
	rows, err := q.Query(ctx, `
		SELECT instance, kind, name, false, spec, state, removed, status, outputs, coalesce(error, ''), updated_at
		FROM braid_node WHERE instance = ANY($1::text[]) AND instance <> ''
		UNION ALL
		SELECT u.instance, n.kind, n.name, true, n.spec, n.state, NOT u.wanted, n.status, n.outputs, coalesce(n.error, ''), n.updated_at
		FROM braid_node_use u JOIN braid_node n ON n.id = u.node WHERE u.instance = ANY($1::text[])
		ORDER BY 1, 2, 3`, ids)
	if err != nil {
		return fmt.Errorf("read nodes: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var inst string
		var n NodeStatus
		var status, outputs []byte
		if err := rows.Scan(&inst, &n.Key.Kind, &n.Key.Name, &n.Shared, &n.Spec, &n.State, &n.Removed,
			&status, &outputs, &n.Error, &n.UpdatedAt); err != nil {
			return fmt.Errorf("read nodes: %w", err)
		}
		n.Result = Result{Status: raw(status), Outputs: raw(outputs)}
		s := &states[at[inst]]
		s.Nodes = append(s.Nodes, n)
	}
	return rows.Err()
}

func loadEdges(ctx context.Context, q eddy.Querier, ids []string, states []State, at map[string]int) error {
	rows, err := q.Query(ctx, `
		SELECT e.instance, e.kind, f.kind, f.name, t.kind, t.name, e.spec, e.state, e.removed,
			e.status, e.outputs, coalesce(e.error, ''), e.updated_at
		FROM braid_edge e
		JOIN braid_node f ON f.id = e.from_node
		JOIN braid_node t ON t.id = e.to_node
		WHERE e.instance = ANY($1::text[])
		ORDER BY e.instance, e.kind, f.kind, f.name, t.kind, t.name`, ids)
	if err != nil {
		return fmt.Errorf("read edges: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var inst string
		var e EdgeStatus
		var status, outputs []byte
		if err := rows.Scan(&inst, &e.Kind, &e.From.Kind, &e.From.Name, &e.To.Kind, &e.To.Name, &e.Spec,
			&e.State, &e.Removed, &status, &outputs, &e.Error, &e.UpdatedAt); err != nil {
			return fmt.Errorf("read edges: %w", err)
		}
		e.Result = Result{Status: raw(status), Outputs: raw(outputs)}
		s := &states[at[inst]]
		s.Edges = append(s.Edges, e)
	}
	return rows.Err()
}

// raw turns a NULL jsonb column into a nil RawMessage.
func raw(b []byte) json.RawMessage {
	if b == nil {
		return nil
	}
	return json.RawMessage(b)
}
