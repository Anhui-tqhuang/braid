package braid

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

// migrateLock serialises Migrate when several processes start at once.
const migrateLock int64 = 0x6272_6169_646d_6967 // "braidmig"

// schema is braid's tables. Each statement is idempotent, so Migrate can run
// on every start. Tables go in the connection's current schema, as eddy's do.
const schema = `
-- Versions come from one sequence, so they never repeat: an instance deleted
-- and created again does not start over at a version a watcher has seen.
CREATE SEQUENCE IF NOT EXISTS braid_version;

CREATE TABLE IF NOT EXISTS braid_instance (
    id                  text PRIMARY KEY CHECK (id <> ''),
    generation          bigint NOT NULL DEFAULT 1,
    observed_generation bigint NOT NULL DEFAULT 0,
    phase               text NOT NULL DEFAULT 'waiting',
    deleting            boolean NOT NULL DEFAULT false,
    version             bigint NOT NULL DEFAULT nextval('braid_version'),
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE braid_instance ALTER COLUMN version SET DEFAULT nextval('braid_version');
CREATE INDEX IF NOT EXISTS braid_instance_updated_at ON braid_instance (updated_at);

-- instance is '' for a shared node.
CREATE TABLE IF NOT EXISTS braid_node (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    instance     text NOT NULL,
    kind         text NOT NULL,
    name         text NOT NULL,
    spec         jsonb NOT NULL,
    spec_hash    text NOT NULL GENERATED ALWAYS AS (md5(spec::text)) STORED,
    applied_hash text NOT NULL DEFAULT '',
    state        text NOT NULL DEFAULT 'pending',
    status       jsonb,
    outputs      jsonb,
    error        text,
    removed      boolean NOT NULL DEFAULT false,
    read_at      timestamptz,
    updated_at   timestamptz NOT NULL DEFAULT now(),
    UNIQUE (instance, kind, name)
);

CREATE TABLE IF NOT EXISTS braid_node_use (
    instance text NOT NULL REFERENCES braid_instance (id) ON DELETE CASCADE,
    node     bigint NOT NULL REFERENCES braid_node (id),
    wanted   boolean NOT NULL DEFAULT true,
    PRIMARY KEY (instance, node)
);
CREATE INDEX IF NOT EXISTS braid_node_use_node ON braid_node_use (node);

CREATE TABLE IF NOT EXISTS braid_edge (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    instance     text NOT NULL REFERENCES braid_instance (id),
    kind         text NOT NULL,
    from_node    bigint NOT NULL REFERENCES braid_node (id),
    to_node      bigint NOT NULL REFERENCES braid_node (id),
    spec         jsonb NOT NULL,
    spec_hash    text NOT NULL GENERATED ALWAYS AS (md5(spec::text)) STORED,
    applied_hash text NOT NULL DEFAULT '',
    state        text NOT NULL DEFAULT 'pending',
    status       jsonb,
    outputs      jsonb,
    error        text,
    removed      boolean NOT NULL DEFAULT false,
    updated_at   timestamptz NOT NULL DEFAULT now(),
    UNIQUE (instance, kind, from_node, to_node)
);
CREATE INDEX IF NOT EXISTS braid_edge_from ON braid_edge (from_node);
CREATE INDEX IF NOT EXISTS braid_edge_to ON braid_edge (to_node);

-- References, by role, from a node or an edge to the nodes it needs. A stale
-- reference is one the owner had before its last change: it is no longer an
-- input, but it holds its target until the owner is ensured again, so a
-- moved node is moved before what it moved away from can be deleted.
CREATE TABLE IF NOT EXISTS braid_node_ref (
    node   bigint NOT NULL REFERENCES braid_node (id) ON DELETE CASCADE,
    role   text NOT NULL,
    target bigint NOT NULL REFERENCES braid_node (id),
    stale  boolean NOT NULL DEFAULT false,
    PRIMARY KEY (node, role, target)
);
CREATE INDEX IF NOT EXISTS braid_node_ref_target ON braid_node_ref (target);

CREATE TABLE IF NOT EXISTS braid_edge_ref (
    edge   bigint NOT NULL REFERENCES braid_edge (id) ON DELETE CASCADE,
    role   text NOT NULL,
    target bigint NOT NULL REFERENCES braid_node (id),
    stale  boolean NOT NULL DEFAULT false,
    PRIMARY KEY (edge, role, target)
);
CREATE INDEX IF NOT EXISTS braid_edge_ref_target ON braid_edge_ref (target);

-- What a node or edge should be ensured with: its spec and the current
-- outputs of every node it references (for an edge, its two nodes too). An
-- element whose applied_hash differs is ensured again, so a change to a
-- referenced node's outputs reaches the elements that use them.
CREATE OR REPLACE FUNCTION braid_node_hash(node_id bigint) RETURNS text
LANGUAGE sql STABLE AS $$
    SELECT md5(n.spec_hash || coalesce((
        SELECT string_agg(r.role || '=' || t.id || ':' || coalesce(t.outputs::text, ''), ',' ORDER BY r.role)
        FROM braid_node_ref r JOIN braid_node t ON t.id = r.target
        WHERE r.node = n.id AND NOT r.stale), ''))
    FROM braid_node n WHERE n.id = node_id
$$;

CREATE OR REPLACE FUNCTION braid_edge_hash(edge_id bigint) RETURNS text
LANGUAGE sql STABLE AS $$
    SELECT md5(e.spec_hash
        || ',from=' || f.id || ':' || coalesce(f.outputs::text, '')
        || ',to=' || t.id || ':' || coalesce(t.outputs::text, '')
        || coalesce((
            SELECT string_agg(r.role || '=' || x.id || ':' || coalesce(x.outputs::text, ''), ',' ORDER BY r.role)
            FROM braid_edge_ref r JOIN braid_node x ON x.id = r.target
            WHERE r.edge = e.id AND NOT r.stale), ''))
    FROM braid_edge e
    JOIN braid_node f ON f.id = e.from_node
    JOIN braid_node t ON t.id = e.to_node
    WHERE e.id = edge_id
$$;
`

// Migrate creates braid's tables in pool's current schema if they do not
// exist. eddy's own tables are created by eddy.Open (or eddy.Migrate).
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("braid: migrate: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", migrateLock); err != nil {
		return fmt.Errorf("braid: migrate: lock: %w", err)
	}
	if _, err := tx.Exec(ctx, schema); err != nil {
		return fmt.Errorf("braid: migrate: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("braid: migrate: commit: %w", err)
	}
	return nil
}
