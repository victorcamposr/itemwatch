// Command itemwatch watches a game server's item ledger for duplicated items
// and abnormal item creation, and announces what it finds.
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"golang.org/x/sync/errgroup"

	"github.com/victorcamposr/itemwatch/internal/api"
	"github.com/victorcamposr/itemwatch/internal/config"
	"github.com/victorcamposr/itemwatch/internal/detect"
	"github.com/victorcamposr/itemwatch/internal/dispatch"
	"github.com/victorcamposr/itemwatch/internal/ledger"
	"github.com/victorcamposr/itemwatch/internal/metrics"
	"github.com/victorcamposr/itemwatch/internal/probe"
	"github.com/victorcamposr/itemwatch/internal/queue"
	"github.com/victorcamposr/itemwatch/internal/store"
	"github.com/victorcamposr/itemwatch/internal/watcher"
)

var version = "dev"

func main() {
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		os.Exit(healthcheck())
	}
	if len(os.Args) > 1 && os.Args[1] == "version" {
		fmt.Println(version)
		return
	}

	cfg, err := config.Load()
	log := newLogger(cfg.LogLevel)
	if err != nil {
		log.Error("invalid configuration", "err", err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg, log); err != nil && !errors.Is(err, context.Canceled) {
		log.Error("itemwatch stopped", "err", err)
		os.Exit(1)
	}
	log.Info("itemwatch stopped")
}

func run(ctx context.Context, cfg config.Config, log *slog.Logger) error {
	started := time.Now().UTC()
	gameDB, err := openDB(ctx, "mysql", cfg.GameDSN, 4)
	if err != nil {
		return fmt.Errorf("game database: %w", err)
	}
	defer gameDB.Close()
	dialect := store.DialectOf(cfg.StateDSN)
	stateDB, err := openDB(ctx, dialect.Driver(), cfg.StateDSN, 8)
	if err != nil {
		return fmt.Errorf("state database: %w", err)
	}
	defer stateDB.Close()

	redisOpts, err := redis.ParseURL(cfg.RedisURL)
	if err != nil {
		return fmt.Errorf("redis url: %w", err)
	}
	rdb := redis.NewClient(redisOpts)
	defer rdb.Close()

	nq, err := openQueue(ctx, cfg, rdb, log)
	if err != nil {
		return err
	}
	defer nq.close()

	st := store.New(stateDB, dialect)
	if err := st.Migrate(ctx); err != nil {
		return err
	}
	reader, err := ledger.NewReader(gameDB, cfg.LedgerTable, nil)
	if err != nil {
		return err
	}
	m := metrics.New()

	rules := []detect.Rule{
		detect.Unhashed{},
		detect.NewBurst(cfg.BurstLimits, append(detect.Patterns{"gm:"}, cfg.Ignore...)),
		detect.NewSpike(cfg.Spike),
	}
	if cfg.StaffRule {
		rules = append(rules, detect.StaffCreation{})
	}
	if len(cfg.Once) > 0 {
		rules = append(rules, detect.NewOnce(cfg.Once, cfg.OnceWindow))
	}
	var notifiers []dispatch.Notifier
	if cfg.DiscordWebhook != "" {
		notifiers = append(notifiers, &dispatch.Discord{URL: cfg.DiscordWebhook, Min: cfg.DiscordMin, Lang: cfg.Lang})
	} else {
		log.Warn("no notification channel configured; alerts are only available through the API")
	}

	w := &watcher.Watcher{
		Ledger:       reader,
		Store:        st,
		Publisher:    nq.publisher,
		Rules:        rules,
		Lang:         cfg.Lang,
		BatchSize:    cfg.BatchSize,
		PollInterval: cfg.PollInterval,
		DupeInterval: cfg.DupeInterval,
		StartLatest:  cfg.StartLatest,
		Log:          log,
		Metrics:      m,
		Direct:       notifiers,
	}
	if cfg.DupeScan {
		w.Dupes = detect.NewDupeTracker(cfg.DupeConfirm)
	}

	m.QueueDepth(nq.depth)

	var leader atomic.Bool
	probes := probe.New(probe.Config{
		Checks: probeChecks(cfg, st), Alerts: w, Interval: cfg.ProbeInterval, FailAfter: cfg.ProbeFailAfter, Log: log,
		Active: func(ctx context.Context) bool { return leader.Load() || st.Ping(ctx) != nil },
	})

	srv := &http.Server{
		Addr: cfg.HTTPAddr,
		Handler: (&api.Server{
			Store: st, Token: cfg.APIToken, Checkpoint: watcher.CheckpointName, Gatherer: m.Registry, Log: log,
			Ready: func(ctx context.Context) error {
				if err := st.Ping(ctx); err != nil {
					return fmt.Errorf("state database: %w", err)
				}
				if err := reader.Ping(ctx); err != nil {
					return fmt.Errorf("game database: %w", err)
				}
				if err := rdb.Ping(ctx).Err(); err != nil {
					return err
				}
				return nq.ping(ctx)
			},
			Runtime: &api.Runtime{
				Version: version, StartedAt: started,
				Leader:  leader.Load,
				Watcher: w.State,
				Cursor:  func(ctx context.Context) (uint64, error) { return st.Cursor(ctx, watcher.CheckpointName) },
				Head:    reader.MaxID,
				Queue:   nq.depth,
				Probes:  probes.Snapshot,
			},
		}).Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		log.Info("http listening", "addr", cfg.HTTPAddr, "version", version, "state_db", dialect.String(), "queue", nq.name)
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	})
	g.Go(func() error {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return srv.Shutdown(shutdown)
	})
	if len(notifiers) > 0 {
		g.Go(func() error {
			return nq.dispatcher(notifiers, log, m).Run(ctx)
		})
	}
	g.Go(func() error { return probes.Run(ctx) })
	g.Go(func() error {
		return st.RunAsLeader(ctx, "itemwatch:ledger", 10*time.Second, func(isLeader bool) {
			leader.Store(isLeader)
			if isLeader {
				m.Leader.Set(1)
				log.Info("leader lock acquired")
				probes.Wake()
			} else {
				m.Leader.Set(0)
			}
		}, w.Run)
	})
	return g.Wait()
}

type runner interface{ Run(context.Context) error }

// notificationQueue is the queue between the watcher and the dispatchers: a
// Redis Stream by default, a Kafka topic when ITEMWATCH_KAFKA_BROKERS is set.
type notificationQueue struct {
	name       string
	publisher  watcher.Publisher
	depth      func(ctx context.Context) (pending, dead int64)
	ping       func(ctx context.Context) error // Redis is pinged in any case
	dispatcher func(notifiers []dispatch.Notifier, log *slog.Logger, rec dispatch.Recorder) runner
	close      func()
}

func openQueue(ctx context.Context, cfg config.Config, rdb *redis.Client, log *slog.Logger) (notificationQueue, error) {
	dcfg := dispatch.Config{Stream: cfg.Stream, DeadLetter: cfg.DeadLetter, Group: cfg.Group, Consumer: cfg.Consumer}
	if len(cfg.KafkaBrokers) == 0 {
		return notificationQueue{
			name:      "redis",
			publisher: queue.NewPublisher(rdb, cfg.Stream, 10000),
			depth: func(ctx context.Context) (int64, int64) {
				return queue.Depth(ctx, rdb, cfg.Stream, cfg.Group, cfg.DeadLetter)
			},
			ping: func(context.Context) error { return nil },
			dispatcher: func(notifiers []dispatch.Notifier, log *slog.Logger, rec dispatch.Recorder) runner {
				return dispatch.New(rdb, dcfg, notifiers, log, rec)
			},
			close: func() {},
		}, nil
	}

	cl, err := kgo.NewClient(kgo.SeedBrokers(cfg.KafkaBrokers...))
	if err != nil {
		return notificationQueue{}, fmt.Errorf("kafka: %w", err)
	}
	adm := kadm.NewClient(cl)
	dcfg.Stream, dcfg.DeadLetter = cfg.KafkaTopic, queue.DeadLetterTopic(cfg.KafkaTopic)
	create, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := queue.EnsureTopics(create, adm, dcfg.Stream, dcfg.DeadLetter); err != nil {
		// Topics may be managed outside, with no right to create them here.
		log.Warn("kafka topics", "err", err)
	}
	return notificationQueue{
		name:      "kafka",
		publisher: queue.NewKafkaPublisher(cl, dcfg.Stream),
		depth: func(ctx context.Context) (int64, int64) {
			return queue.KafkaDepth(ctx, adm, dcfg.Stream, dcfg.Group, dcfg.DeadLetter)
		},
		ping: cl.Ping,
		dispatcher: func(notifiers []dispatch.Notifier, log *slog.Logger, rec dispatch.Recorder) runner {
			return dispatch.NewKafka(cfg.KafkaBrokers, rdb, dcfg, notifiers, log, rec)
		},
		close: cl.Close,
	}, nil
}

// probeChecks builds the checks that are configured.
func probeChecks(cfg config.Config, st *store.Store) []probe.Check {
	var checks []probe.Check
	if cfg.ProbeStatusAddr != "" {
		checks = append(checks, probe.OTStatus{Addr: cfg.ProbeStatusAddr})
	}
	if cfg.ProbeLoginURL != "" {
		checks = append(checks, probe.HTTPLogin{
			URL: cfg.ProbeLoginURL, Email: cfg.ProbeLoginEmail, Password: cfg.ProbeLoginPassword,
			PackageFile: cfg.ProbeLoginPackage,
			Client:      probe.NewLoginClient(),
		})
	}
	if cfg.ProbeDBWrite {
		checks = append(checks, probe.DBWrite{DB: st})
	}
	return checks
}

func openDB(ctx context.Context, driver, dsn string, maxOpen int) (*sql.DB, error) {
	db, err := sql.Open(driver, dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(maxOpen)
	db.SetMaxIdleConns(maxOpen)
	db.SetConnMaxLifetime(30 * time.Minute)
	pingCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func newLogger(level string) *slog.Logger {
	var l slog.Level
	if err := l.UnmarshalText([]byte(level)); err != nil {
		l = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: l}))
}

// healthcheck lets a distroless image check itself without curl.
func healthcheck() int {
	addr := os.Getenv("ITEMWATCH_HTTP_ADDR")
	if addr == "" {
		addr = ":8080"
	}
	if addr[0] == ':' {
		addr = "127.0.0.1" + addr
	}
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Get("http://" + addr + "/healthz")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 1
	}
	return 0
}
