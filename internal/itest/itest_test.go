//go:build integration

// Package itest runs the service against real MariaDB, PostgreSQL and Redis
// containers. The game database is MariaDB; every test that touches
// itemwatch's own schema runs once with it in MariaDB and once in PostgreSQL.
// Run with: go test -tags integration ./internal/itest/
package itest

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go/modules/mariadb"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"

	"github.com/victorcamposr/itemwatch/internal/detect"
	"github.com/victorcamposr/itemwatch/internal/dispatch"
	"github.com/victorcamposr/itemwatch/internal/ledger"
	"github.com/victorcamposr/itemwatch/internal/metrics"
	"github.com/victorcamposr/itemwatch/internal/probe"
	"github.com/victorcamposr/itemwatch/internal/queue"
	"github.com/victorcamposr/itemwatch/internal/render"
	"github.com/victorcamposr/itemwatch/internal/store"
	"github.com/victorcamposr/itemwatch/internal/watcher"
)

var (
	gameDB *sql.DB
	pgDSN  string
	states []stateBackend
	rdb    *redis.Client
	quiet  = slog.New(slog.NewTextHandler(io.Discard, nil))
)

// stateBackend is a database that can hold itemwatch's own schema.
type stateBackend struct {
	name    string
	db      *sql.DB
	dialect store.Dialect
}

// eachState runs the same test against every state backend.
func eachState(t *testing.T, fn func(t *testing.T, sb stateBackend)) {
	for _, sb := range states {
		t.Run(sb.name, func(t *testing.T) { fn(t, sb) })
	}
}

// stateWanted reports whether a state backend should run. ITEMWATCH_ITEST_STATE
// narrows the suite to one of them (CI runs each in its own step); empty runs both.
func stateWanted(name string) bool {
	only := os.Getenv("ITEMWATCH_ITEST_STATE")
	return only == "" || only == name
}

func TestMain(m *testing.M) { os.Exit(runSuite(m)) }

// runSuite starts the containers, runs the tests and stops the containers. A
// container that does not start ends the run at once; Ryuk removes the rest.
func runSuite(m *testing.M) int {
	ctx := context.Background()
	fail := func(what string, err error) {
		fmt.Fprintln(os.Stderr, what+":", err)
		os.Exit(1)
	}
	// The game database is MariaDB in every run.
	db, err := mariadb.Run(ctx, "mariadb:10.11",
		mariadb.WithDatabase("game"), mariadb.WithUsername("root"), mariadb.WithPassword("test"),
		mariadb.WithScripts("../../testdata/game_schema.sql"))
	if err != nil {
		fail("mariadb", err)
	}
	defer db.Terminate(ctx)
	rc, err := tcredis.Run(ctx, "redis:7.4-alpine")
	if err != nil {
		fail("redis", err)
	}
	defer rc.Terminate(ctx)

	dsn, _ := db.ConnectionString(ctx, "parseTime=true", "loc=UTC", "multiStatements=false")
	gameDB = mustOpen("mysql", dsn)
	if stateWanted("mariadb") {
		if _, err := gameDB.Exec("CREATE DATABASE itemwatch"); err != nil {
			fail("state database", err)
		}
		states = append(states, stateBackend{"mariadb", mustOpen("mysql", strings.Replace(dsn, "/game?", "/itemwatch?", 1)), store.MariaDB})
	}
	if stateWanted("postgres") {
		pg, err := postgres.Run(ctx, "postgres:17-alpine",
			postgres.WithDatabase("itemwatch"), postgres.WithUsername("itemwatch"), postgres.WithPassword("test"),
			postgres.BasicWaitStrategies())
		if err != nil {
			fail("postgres", err)
		}
		defer pg.Terminate(ctx)
		pgDSN, _ = pg.ConnectionString(ctx, "sslmode=disable")
		if store.DialectOf(pgDSN) != store.Postgres {
			fail("postgres", fmt.Errorf("DSN %q not detected as postgres", pgDSN))
		}
		states = append(states, stateBackend{"postgres", mustOpen("pgx", pgDSN), store.Postgres})
	}
	if len(states) == 0 {
		fail("ITEMWATCH_ITEST_STATE", errors.New("must be mariadb, postgres or empty"))
	}
	url, _ := rc.ConnectionString(ctx)
	opts, _ := redis.ParseURL(url)
	rdb = redis.NewClient(opts)

	return m.Run()
}

func mustOpen(driver, dsn string) *sql.DB {
	db, err := sql.Open(driver, dsn)
	if err != nil {
		panic(err)
	}
	if err := db.Ping(); err != nil {
		panic(err)
	}
	return db
}

func exec(t *testing.T, db *sql.DB, q string, args ...any) {
	t.Helper()
	if _, err := db.Exec(q, args...); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

// reset empties the game tables, the queue and, when given, a state database.
func reset(t *testing.T, state *sql.DB) {
	t.Helper()
	for _, table := range []string{"players", "item_hash_log", "player_items", "player_depotitems", "player_inboxitems",
		"player_rewards", "market_offers", "market_offer_items"} {
		exec(t, gameDB, "DELETE FROM "+table)
	}
	for _, table := range []string{"alerts", "checkpoints"} {
		if state != nil {
			state.Exec("DELETE FROM " + table)
		}
	}
	if err := rdb.FlushAll(context.Background()).Err(); err != nil {
		t.Fatal(err)
	}
}

func logRow(t *testing.T, hash, event, origin string, player int64, at time.Time) {
	exec(t, gameDB, "INSERT INTO item_hash_log (hash, event, itemtype, origin, player_id, created_at) VALUES (?, ?, 3031, ?, ?, ?)",
		hash, event, origin, player, at.Unix())
}

type fixture struct {
	store  *store.Store
	reader *ledger.Reader
}

func setup(t *testing.T, sb stateBackend) fixture {
	t.Helper()
	reset(t, sb.db)
	st := store.New(sb.db, sb.dialect)
	if err := st.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	reader, err := ledger.NewReader(gameDB, "item_hash_log", nil)
	if err != nil {
		t.Fatal(err)
	}
	return fixture{store: st, reader: reader}
}

func (f fixture) newWatcher(t *testing.T) *watcher.Watcher {
	limits, err := detect.ParseLimits("quest:=2/24h,*=1000/10m")
	if err != nil {
		t.Fatal(err)
	}
	return &watcher.Watcher{
		Ledger:    f.reader,
		Store:     f.store,
		Publisher: queue.NewPublisher(rdb, "itemwatch:alerts", 1000),
		Rules:     []detect.Rule{detect.Unhashed{}, detect.NewBurst(limits, nil), detect.StaffCreation{}},
		Dupes:     detect.NewDupeTracker(0),
		Lang:      render.English,
		BatchSize: 100,
		Log:       quiet,
		Metrics:   metrics.New(),
	}
}

// restored mimics a process restart: fresh rules, state from the checkpoint.
func restored(t *testing.T, f fixture) (*watcher.Watcher, uint64) {
	w := f.newWatcher(t)
	cp, ok, err := f.store.LoadCheckpoint(context.Background(), watcher.CheckpointName)
	if err != nil || !ok {
		t.Fatalf("checkpoint: ok=%v err=%v", ok, err)
	}
	for _, r := range w.Rules {
		if s, ok := r.(detect.Stateful); ok {
			if raw, saved := cp.RuleState[r.Name()]; saved {
				if err := s.LoadState(raw); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	return w, cp.Cursor
}

func alertsByRule(t *testing.T, st *store.Store) map[string]store.Alert {
	t.Helper()
	list, err := st.ListAlerts(context.Background(), store.Filter{Limit: 200})
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]store.Alert{}
	for _, a := range list {
		out[a.Rule] = a
	}
	return out
}

func TestEndToEnd(t *testing.T) { eachState(t, testEndToEnd) }

func testEndToEnd(t *testing.T, sb stateBackend) {
	ctx := context.Background()
	f := setup(t, sb)
	now := time.Now().UTC()

	exec(t, gameDB, "INSERT INTO players (id, name) VALUES (1, 'Knight'), (2, 'Druid')")
	logRow(t, "0000000000000001", "unhashed", "script", 0, now)
	for i := range 3 {
		logRow(t, fmt.Sprintf("00000000000001%02d", i), "birth", "quest:Annihilator", 1, now)
	}
	logRow(t, "0000000000000200", "birth", "gm:Admin /i 3031", 2, now)
	exec(t, gameDB, "INSERT INTO player_items (player_id, sid, itemtype, hash) VALUES (1, 1, 3031, 'dddddddddddddddd')")
	exec(t, gameDB, "INSERT INTO player_depotitems (player_id, sid, itemtype, hash) VALUES (2, 1, 3031, 'dddddddddddddddd')")

	w := f.newWatcher(t)
	cursor, n, err := w.Step(ctx, 0)
	if err != nil || n != 5 {
		t.Fatalf("step: n=%d err=%v", n, err)
	}
	if err := w.ScanDupesOnce(ctx); err != nil {
		t.Fatal(err)
	}

	got := alertsByRule(t, f.store)
	for _, rule := range []string{"unhashed", "burst", "staff", "dupe"} {
		if _, ok := got[rule]; !ok {
			t.Errorf("missing %s alert; have %v", rule, keys(got))
		}
	}
	if b := got["burst"]; b.PlayerName != "Knight" || b.Severity != int8(detect.Warning) {
		t.Errorf("burst alert %+v", b)
	}
	if d := got["dupe"]; !strings.Contains(string(d.Details), `"player_name":"Druid"`) {
		t.Errorf("dupe holders not named: %s", d.Details)
	}

	// Every alert reached the stream exactly once.
	if l := rdb.XLen(ctx, "itemwatch:alerts").Val(); l != int64(len(got)) {
		t.Fatalf("stream length %d, want %d", l, len(got))
	}
	if pending, _ := f.store.Unpublished(ctx, 10); len(pending) != 0 {
		t.Fatalf("%d alerts left unpublished", len(pending))
	}

	// Restart: the checkpoint brings back cursor and rule state, so a fourth
	// reward inside the same window is not a new incident.
	w2, restoredCursor := restored(t, f)
	if restoredCursor != cursor {
		t.Fatalf("restored cursor %d, want %d", restoredCursor, cursor)
	}
	logRow(t, "0000000000000199", "birth", "quest:Annihilator", 1, now)
	if _, n, err := w2.Step(ctx, restoredCursor); err != nil || n != 1 {
		t.Fatalf("second step: n=%d err=%v", n, err)
	}
	if after := alertsByRule(t, f.store); len(after) != len(got) {
		t.Fatalf("restart produced new alerts: %v", keys(after))
	}
	if l := rdb.XLen(ctx, "itemwatch:alerts").Val(); l != int64(len(got)) {
		t.Fatalf("restart republished: stream length %d", l)
	}
}

func TestResolvedIncidentReopens(t *testing.T) { eachState(t, testResolvedIncidentReopens) }

func testResolvedIncidentReopens(t *testing.T, sb stateBackend) {
	ctx := context.Background()
	f := setup(t, sb)
	exec(t, gameDB, "INSERT INTO player_items (player_id, sid, itemtype, hash) VALUES (1, 1, 3031, 'eeeeeeeeeeeeeeee'), (1, 2, 3031, 'eeeeeeeeeeeeeeee')")

	w := f.newWatcher(t)
	if err := w.ScanDupesOnce(ctx); err != nil {
		t.Fatal(err)
	}
	dupe := alertsByRule(t, f.store)["dupe"]
	if _, err := f.store.Resolve(ctx, dupe.ID, "staff", "looked fine"); err != nil {
		t.Fatal(err)
	}

	// The copies are still there after a restart: the incident comes back.
	w2 := f.newWatcher(t)
	if err := w2.ScanDupesOnce(ctx); err != nil {
		t.Fatal(err)
	}
	again, err := f.store.GetAlert(ctx, dupe.ID)
	if err != nil {
		t.Fatal(err)
	}
	if again.Status != "open" || again.Generation != 1 || again.Occurrences != 2 {
		t.Fatalf("not reopened: %+v", again)
	}
	if l := rdb.XLen(ctx, "itemwatch:alerts").Val(); l != 2 {
		t.Fatalf("reopen not published: stream length %d", l)
	}
}

func TestDispatcherRetriesAndDeduplicates(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	reset(t, nil)

	var calls, failures atomic.Int32
	failures.Store(2)
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if strings.Contains(readAll(r), "#13 ") {
			w.WriteHeader(http.StatusNotFound) // revoked webhook: permanent
			return
		}
		if failures.Add(-1) >= 0 {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer hook.Close()

	d := dispatch.New(rdb, dispatch.Config{
		Stream: "itemwatch:alerts", DeadLetter: "itemwatch:alerts:dead", Group: "notifiers", Consumer: "test",
		BaseBackoff: 100 * time.Millisecond, MaxBackoff: time.Second, RetryEvery: 50 * time.Millisecond,
		Block: 100 * time.Millisecond,
	}, []dispatch.Notifier{&dispatch.Discord{URL: hook.URL, Min: detect.Info}}, quiet, nil)
	go d.Run(ctx)

	pub := queue.NewPublisher(rdb, "itemwatch:alerts", 1000)
	n := queue.Notification{AlertID: 12, Rule: "dupe", Severity: int8(detect.Critical), Title: "x", FirstSeen: time.Now()}
	if _, err := pub.Publish(ctx, n); err != nil {
		t.Fatal(err)
	}
	waitFor(t, ctx, "delivery after two failures", func() bool { return calls.Load() == 3 && pendingCount(ctx) == 0 })

	// The same generation published again (crash before marking it) is acked
	// without a second post.
	if _, err := pub.Publish(ctx, n); err != nil {
		t.Fatal(err)
	}
	waitFor(t, ctx, "duplicate acked", func() bool { return pendingCount(ctx) == 0 && rdb.XLen(ctx, "itemwatch:alerts").Val() == 2 })
	time.Sleep(300 * time.Millisecond)
	if c := calls.Load(); c != 3 {
		t.Fatalf("duplicate was posted again: %d calls", c)
	}

	// A permanent rejection goes to the dead-letter stream.
	if _, err := pub.Publish(ctx, queue.Notification{AlertID: 13, Rule: "dupe", Severity: 3, Title: "y", FirstSeen: time.Now()}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, ctx, "dead letter", func() bool { return rdb.XLen(ctx, "itemwatch:alerts:dead").Val() == 1 && pendingCount(ctx) == 0 })
}

func TestLeaderLock(t *testing.T) { eachState(t, testLeaderLock) }

func testLeaderLock(t *testing.T, sb stateBackend) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	st := store.New(sb.db, sb.dialect)

	aCtx, stopA := context.WithCancel(ctx)
	aRunning := make(chan struct{})
	go st.RunAsLeader(aCtx, "itemwatch:test", 100*time.Millisecond, func(bool) {}, func(c context.Context) error {
		close(aRunning)
		<-c.Done()
		return nil
	})
	<-aRunning

	var bRan atomic.Bool
	go st.RunAsLeader(ctx, "itemwatch:test", 100*time.Millisecond, func(bool) {}, func(c context.Context) error {
		bRan.Store(true)
		<-c.Done()
		return nil
	})
	time.Sleep(500 * time.Millisecond)
	if bRan.Load() {
		t.Fatal("second replica ran while the first held the lock")
	}
	stopA()
	waitFor(t, ctx, "standby takeover", bRan.Load)
}

// Every few seconds the leader asks the database whether its session still
// holds the lock. A healthy leader must pass that check and keep running.
func TestLeaderKeepsTheLock(t *testing.T) { eachState(t, testLeaderKeepsTheLock) }

func testLeaderKeepsTheLock(t *testing.T, sb stateBackend) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	st := store.New(sb.db, sb.dialect)
	errHeld := errors.New("held past the check")
	var terms atomic.Int32

	err := st.RunAsLeader(ctx, "itemwatch:keep", 100*time.Millisecond, func(bool) {}, func(c context.Context) error {
		terms.Add(1)
		select {
		case <-c.Done():
			return context.Cause(c)
		case <-time.After(6 * time.Second):
			return errHeld
		}
	})
	if !errors.Is(err, errHeld) || terms.Load() != 1 {
		t.Fatalf("leader lost the lock it holds: err=%v, terms=%d", err, terms.Load())
	}
}

func pendingCount(ctx context.Context) int64 {
	p, err := rdb.XPending(ctx, "itemwatch:alerts", "notifiers").Result()
	if err != nil {
		return -1
	}
	return p.Count
}

func TestProbeAlertLifecycle(t *testing.T) { eachState(t, testProbeAlertLifecycle) }

func testProbeAlertLifecycle(t *testing.T, sb stateBackend) {
	ctx := context.Background()
	f := setup(t, sb)
	w := f.newWatcher(t)
	queued := func() int64 { return rdb.XLen(ctx, "itemwatch:alerts").Val() }
	inc := probe.Incident{Check: "ot-status", Since: time.Now().UTC().Add(-6 * time.Minute), Error: "connection refused"}

	if err := w.ClearProbe(ctx, "ot-status"); err != nil {
		t.Fatalf("clearing with nothing open: %v", err)
	}
	if err := w.RaiseProbe(ctx, inc); err != nil {
		t.Fatal(err)
	}
	a := alertsByRule(t, f.store)["probe"]
	if a.Status != "open" || a.Severity != 3 || a.Generation != 0 || a.Origin != "ot-status" || a.PublishedAt == nil {
		t.Fatalf("raised alert: %+v", a)
	}
	if a.Title != "The game server is not answering status requests" {
		t.Fatalf("title %q", a.Title)
	}
	if queued() != 1 {
		t.Fatalf("queued %d", queued())
	}

	if err := w.ClearProbe(ctx, "ot-status"); err != nil {
		t.Fatal(err)
	}
	a = alertsByRule(t, f.store)["probe"]
	if a.Status != "resolved" || a.ResolvedBy != "probe" {
		t.Fatalf("cleared alert: %+v", a)
	}

	if err := w.RaiseProbe(ctx, inc); err != nil {
		t.Fatal(err)
	}
	a = alertsByRule(t, f.store)["probe"]
	if a.Status != "open" || a.Generation != 1 {
		t.Fatalf("reopened alert: %+v", a)
	}
	if queued() != 2 {
		t.Fatalf("a reopen is announced again, queued %d", queued())
	}

	// A check that belongs to a different incident has its own row.
	other := probe.Incident{Check: "db-write", Since: time.Now().UTC(), Error: "read only"}
	if err := w.RaiseProbe(ctx, other); err != nil {
		t.Fatal(err)
	}
	list, err := f.store.ListAlerts(ctx, store.Filter{Rule: "probe", Status: "open"})
	if err != nil || len(list) != 2 {
		t.Fatalf("open probe alerts: %d, %v", len(list), err)
	}
}

// An alert already announced outside the queue is stored without a second
// announcement, on the first write and on a reopen.
func TestQuietProbeAlertIsNotPublished(t *testing.T) { eachState(t, testQuietProbeAlertIsNotPublished) }

func testQuietProbeAlertIsNotPublished(t *testing.T, sb stateBackend) {
	ctx := context.Background()
	f := setup(t, sb)
	w := f.newWatcher(t)
	queued := func() int64 { return rdb.XLen(ctx, "itemwatch:alerts").Val() }
	inc := probe.Incident{Check: "db-write", Since: time.Now().UTC(), Error: "read only", Quiet: true}

	for generation := range 2 {
		if err := w.RaiseProbe(ctx, inc); err != nil {
			t.Fatal(err)
		}
		w.PublishPending(ctx)
		a := alertsByRule(t, f.store)["probe"]
		if a.Generation != generation || a.PublishedAt == nil {
			t.Fatalf("generation %d: %+v", generation, a)
		}
		if queued() != 0 {
			t.Fatalf("generation %d: queued %d", generation, queued())
		}
		if err := w.ClearProbe(ctx, inc.Check); err != nil {
			t.Fatal(err)
		}
	}
}

func TestQueueDepth(t *testing.T) {
	ctx := context.Background()
	reset(t, nil)
	if pending, dead := queue.Depth(ctx, rdb, "itemwatch:alerts", "notifiers", "itemwatch:dead"); pending != 0 || dead != 0 {
		t.Fatalf("empty: pending %d, dead %d", pending, dead)
	}
	publisher := queue.NewPublisher(rdb, "itemwatch:alerts", 1000)
	for range 3 {
		if _, err := publisher.Publish(ctx, queue.Notification{AlertID: 1}); err != nil {
			t.Fatal(err)
		}
	}
	if err := rdb.XGroupCreate(ctx, "itemwatch:alerts", "notifiers", "0").Err(); err != nil {
		t.Fatal(err)
	}
	if err := rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group: "notifiers", Consumer: "c", Streams: []string{"itemwatch:alerts", ">"}, Count: 1,
	}).Err(); err != nil {
		t.Fatal(err)
	}
	if err := rdb.XAdd(ctx, &redis.XAddArgs{Stream: "itemwatch:dead", Values: map[string]any{"a": 1}}).Err(); err != nil {
		t.Fatal(err)
	}
	if pending, dead := queue.Depth(ctx, rdb, "itemwatch:alerts", "notifiers", "itemwatch:dead"); pending != 3 || dead != 1 {
		t.Fatalf("pending %d, dead %d", pending, dead)
	}
}

func TestHeartbeat(t *testing.T) { eachState(t, testHeartbeat) }

func testHeartbeat(t *testing.T, sb stateBackend) {
	ctx := context.Background()
	f := setup(t, sb)
	for range 2 {
		if err := f.store.Heartbeat(ctx, "db-write"); err != nil {
			t.Fatal(err)
		}
	}
	var beats int
	if err := sb.db.QueryRow("SELECT beats FROM probe_heartbeat WHERE name = 'db-write'").Scan(&beats); err != nil {
		t.Fatal(err)
	}
	if beats < 2 {
		t.Fatalf("beats %d", beats)
	}
}

func waitFor(t *testing.T, ctx context.Context, what string, cond func() bool) {
	t.Helper()
	for !cond() {
		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s", what)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func readAll(r *http.Request) string {
	b, _ := io.ReadAll(r.Body)
	return string(b)
}

func keys(m map[string]store.Alert) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	return out
}

// A ledger rebuilt with lower ids leaves every new row below the cursor. The
// watcher must notice, resume from the last row before its checkpoint and say so.
func TestLedgerResetResumesBelowTheCursor(t *testing.T) {
	eachState(t, testLedgerResetResumesBelowTheCursor)
}

func testLedgerResetResumesBelowTheCursor(t *testing.T, sb stateBackend) {
	ctx := context.Background()
	f := setup(t, sb)
	old := time.Now().UTC().Add(-time.Hour)

	exec(t, gameDB, "INSERT INTO players (id, name) VALUES (1, 'Knight')")
	exec(t, gameDB, "ALTER TABLE item_hash_log AUTO_INCREMENT = 1000")
	logRow(t, "0000000000000001", "birth", "loot:Rat", 1, old)
	w := f.newWatcher(t)
	cursor, n, err := w.Step(ctx, 0)
	if err != nil || n != 1 || cursor < 1000 {
		t.Fatalf("step: cursor=%d n=%d err=%v", cursor, n, err)
	}

	// The table is rebuilt: the old row stays, its ids start over low.
	exec(t, gameDB, "DELETE FROM item_hash_log")
	exec(t, gameDB, "ALTER TABLE item_hash_log AUTO_INCREMENT = 1")
	logRow(t, "0000000000000002", "birth", "loot:Rat", 1, old)
	time.Sleep(10 * time.Millisecond)
	logRow(t, "0000000000000003", "birth", "loot:Rat", 1, time.Now().UTC().Add(time.Minute))

	next, err := w.FollowReset(ctx, cursor)
	if err != nil {
		t.Fatal(err)
	}
	if next >= cursor {
		t.Fatalf("cursor not moved back: %d", next)
	}
	events, err := f.reader.After(ctx, next, 10)
	if err != nil || len(events) != 1 || events[0].Hash != "0000000000000003" {
		t.Fatalf("resume reads %+v (err %v), want only the new row", events, err)
	}
	if _, ok := alertsByRule(t, f.store)[detect.LedgerResetRule]; !ok {
		t.Fatal("no ledger reset alert")
	}
	// A healthy ledger is left alone.
	if again, err := w.FollowReset(ctx, next); err != nil || again != next {
		t.Fatalf("second call moved the cursor: %d err=%v", again, err)
	}
}

// Replicas that boot together on an empty PostgreSQL schema queue on an
// advisory lock and apply each migration once, all or nothing.
func TestPostgresMigrationsRunOnce(t *testing.T) {
	if pgDSN == "" {
		t.Skip("postgres state backend not selected")
	}
	ctx := context.Background()
	admin := states[len(states)-1].db // postgres is always the last backend
	exec(t, admin, "DROP DATABASE IF EXISTS migrate_race")
	exec(t, admin, "CREATE DATABASE migrate_race")
	db := mustOpen("pgx", strings.Replace(pgDSN, "/itemwatch?", "/migrate_race?", 1))
	defer db.Close()

	errs := make(chan error, 4)
	for range cap(errs) {
		go func() { errs <- store.New(db, store.Postgres).Migrate(ctx) }()
	}
	for range cap(errs) {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	var versions int
	if err := db.QueryRow("SELECT COUNT(*) FROM schema_migrations").Scan(&versions); err != nil {
		t.Fatal(err)
	}
	entries, _ := os.ReadDir("../store/migrations/postgres")
	if versions != len(entries) {
		t.Fatalf("%d versions recorded, %d migrations", versions, len(entries))
	}
}
