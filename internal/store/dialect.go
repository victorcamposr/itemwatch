package store

import (
	"hash/fnv"
	"strconv"
	"strings"
)

// Dialect is the SQL flavour of the state database. The game database is
// always MariaDB; only itemwatch's own schema can live in PostgreSQL.
type Dialect int

const (
	MariaDB Dialect = iota
	Postgres
)

// DialectOf picks the dialect from the DSN: a postgres:// or postgresql:// URL
// is PostgreSQL, anything else is a MariaDB DSN.
func DialectOf(dsn string) Dialect {
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		return Postgres
	}
	return MariaDB
}

// Driver is the database/sql driver that opens a DSN of this dialect.
func (d Dialect) Driver() string {
	if d == Postgres {
		return "pgx"
	}
	return "mysql"
}

func (d Dialect) String() string {
	if d == Postgres {
		return "postgres"
	}
	return "mariadb"
}

// bind rewrites the ? placeholders the queries are written with into the
// $1, $2... that PostgreSQL expects. No query has a literal question mark.
func (d Dialect) bind(q string) string {
	if d != Postgres {
		return q
	}
	var b strings.Builder
	n := 0
	for _, r := range q {
		if r != '?' {
			b.WriteRune(r)
			continue
		}
		n++
		b.WriteByte('$')
		b.WriteString(strconv.Itoa(n))
	}
	return b.String()
}

// lockKey turns a lock name into the 64-bit key of a PostgreSQL advisory lock.
func lockKey(name string) int64 {
	h := fnv.New64a()
	h.Write([]byte(name))
	return int64(h.Sum64())
}

// queries holds the statements whose syntax differs between the dialects.
type queries struct {
	migrationsTable  string
	upsertAlert      string
	upsertCheckpoint string
	heartbeat        string

	// Leader lock: take it without waiting, check this session still holds
	// it, release it. The lock argument comes from lockArg.
	lock, lockHeld, unlock string
}

func (d Dialect) queries() queries {
	if d == Postgres {
		return postgresQueries
	}
	return mariadbQueries
}

// lockArg is what the lock queries receive: the name for MariaDB, a key
// derived from it for PostgreSQL, whose advisory locks are numbered.
func (d Dialect) lockArg(name string) any {
	if d == Postgres {
		return lockKey(name)
	}
	return name
}

var mariadbQueries = queries{
	migrationsTable: `CREATE TABLE IF NOT EXISTS schema_migrations (
		version VARCHAR(64) NOT NULL PRIMARY KEY,
		applied_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3)
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,

	// A resolved incident that happens again is reopened, gets a new
	// generation and is published again. MariaDB evaluates these assignments
	// left to right, so status goes last: the expressions before it still see
	// the old status.
	upsertAlert: `INSERT INTO alerts
	(dedup_key, rule, severity, title, details, player_id, player_name, item_hash, origin, occurrences, first_seen, last_seen)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON DUPLICATE KEY UPDATE
	occurrences  = occurrences + VALUES(occurrences),
	last_seen    = GREATEST(last_seen, VALUES(last_seen)),
	severity     = GREATEST(severity, VALUES(severity)),
	generation   = generation + IF(status = 'resolved', 1, 0),
	published_at = IF(status = 'resolved', NULL, published_at),
	status       = 'open'`,

	upsertCheckpoint: `INSERT INTO checkpoints (name, cursor_id, rule_state, updated_at)
	VALUES (?, ?, ?, ?)
	ON DUPLICATE KEY UPDATE cursor_id = VALUES(cursor_id), rule_state = VALUES(rule_state), updated_at = VALUES(updated_at)`,

	heartbeat: `INSERT INTO probe_heartbeat (name, beat_at) VALUES (?, ?)
	ON DUPLICATE KEY UPDATE beat_at = VALUES(beat_at), beats = beats + 1`,

	lock:     "SELECT GET_LOCK(?, 0)",
	lockHeld: "SELECT IS_USED_LOCK(?) = CONNECTION_ID()",
	unlock:   "SELECT RELEASE_LOCK(?)",
}

var postgresQueries = queries{
	migrationsTable: `CREATE TABLE IF NOT EXISTS schema_migrations (
		version VARCHAR(64) NOT NULL PRIMARY KEY,
		applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
	)`,

	// Same upsert as MariaDB. Every expression in DO UPDATE sees the old row,
	// so the order of the assignments does not matter here.
	upsertAlert: `INSERT INTO alerts
	(dedup_key, rule, severity, title, details, player_id, player_name, item_hash, origin, occurrences, first_seen, last_seen)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (dedup_key) DO UPDATE SET
	occurrences  = alerts.occurrences + EXCLUDED.occurrences,
	last_seen    = GREATEST(alerts.last_seen, EXCLUDED.last_seen),
	severity     = GREATEST(alerts.severity, EXCLUDED.severity),
	generation   = alerts.generation + CASE WHEN alerts.status = 'resolved' THEN 1 ELSE 0 END,
	published_at = CASE WHEN alerts.status = 'resolved' THEN NULL ELSE alerts.published_at END,
	status       = 'open'`,

	upsertCheckpoint: `INSERT INTO checkpoints (name, cursor_id, rule_state, updated_at)
	VALUES (?, ?, ?, ?)
	ON CONFLICT (name) DO UPDATE SET cursor_id = EXCLUDED.cursor_id, rule_state = EXCLUDED.rule_state, updated_at = EXCLUDED.updated_at`,

	heartbeat: `INSERT INTO probe_heartbeat (name, beat_at) VALUES (?, ?)
	ON CONFLICT (name) DO UPDATE SET beat_at = EXCLUDED.beat_at, beats = probe_heartbeat.beats + 1`,

	// A session-level advisory lock, like GET_LOCK: it lives until it is
	// released or the session ends. pg_locks shows a 64-bit key split in two
	// 32-bit halves, classid (high) and objid (low), with objsubid = 1.
	lock: "SELECT pg_try_advisory_lock(?)",
	lockHeld: `SELECT EXISTS (SELECT 1 FROM pg_locks
		WHERE locktype = 'advisory' AND granted AND pid = pg_backend_pid() AND objsubid = 1
		AND ((classid::bigint << 32) | objid::bigint) = ?)`,
	unlock: "SELECT pg_advisory_unlock(?)",
}
