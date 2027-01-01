// Package store is the queue and the journal. Both live in Postgres, so a job's
// state and its journal always change together.
//
// Every write by a worker is fenced: it carries the epoch the worker got when it
// claimed the job, and is refused with ErrLost once somebody else owns the job.
package store

import (
	"context"
	"crypto/rand"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var schema string

// Kind says what a tool can touch, and so what is safe after a crash.
type Kind string

const (
	Read      Kind = "read"      // changes nothing: run it again
	Workspace Kind = "workspace" // changes the job's files: restore the checkpoint, run it again
	Keyed     Kind = "keyed"     // outside service that accepts an idempotency key: resend with the same key
	Lookup    Kind = "lookup"    // outside service that can be searched: look first, then act
	Blind     Kind = "blind"     // neither: stop and ask a person
)

// Outside reports whether the tool acts on something we can't roll back.
func (k Kind) Outside() bool { return k == Keyed || k == Lookup || k == Blind }

const (
	Queued  = "queued"
	Running = "running"
	Done    = "done"
	Failed  = "failed"
	Unknown = "unknown" // an outside action may or may not have happened; a person must say
)

var (
	// ErrLost means another worker owns the job now (or it has ended). Stop at once.
	ErrLost     = errors.New("lease lost: another worker owns this job")
	ErrNotFound = errors.New("no such job")
	ErrConflict = errors.New("job is not in a state that allows this")
)

type Call struct {
	Tool string            `json:"tool"`
	Args map[string]string `json:"args"`
}

// Spec is everything needed to run a job. Script drives the fake model.
type Spec struct {
	Files  map[string]string `json:"files,omitempty"`
	Script []Call            `json:"script,omitempty"`
	Vary   bool              `json:"vary,omitempty"` // the fake model words its requests differently each time
}

type Job struct {
	ID         int64      `json:"id"`
	Queue      string     `json:"queue"`
	Task       string     `json:"task"`
	Spec       Spec       `json:"-"`
	State      string     `json:"state"`
	Reason     string     `json:"reason,omitempty"`
	Result     string     `json:"result,omitempty"`
	Epoch      int        `json:"epoch"`
	Lives      int        `json:"lives"`
	Worker     string     `json:"worker,omitempty"`
	CreatedAt  time.Time  `json:"created_at"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
}

type Step struct {
	Seq         int        `json:"seq"`
	Epoch       int        `json:"epoch"`
	Tool        string     `json:"tool"`
	Kind        Kind       `json:"kind"`
	Args        Args       `json:"args"`
	Key         string     `json:"key"`
	State       string     `json:"state"`
	Sends       int        `json:"sends"`
	FirstSentAt *time.Time `json:"first_sent_at,omitempty"`
	SentAt      *time.Time `json:"sent_at,omitempty"`
	Result      string     `json:"result"`
	IsError     bool       `json:"is_error"`
}

type Args = map[string]string

type Store struct{ pool *pgxpool.Pool }

// Open connects and creates the tables if they are missing.
func Open(ctx context.Context, url string) (*Store, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, err
	}
	err = func() error {
		ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			// Two programs starting together must not both create the tables.
			if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(905161)`); err != nil {
				return err
			}
			// Repeating the schema would wait for everybody who is writing.
			var ready bool
			if err := tx.QueryRow(ctx, `SELECT to_regclass('attempts') IS NOT NULL`).Scan(&ready); err != nil || ready {
				return err
			}
			_, err := tx.Exec(ctx, schema)
			return err
		})
	}()
	if err != nil {
		pool.Close()
		return nil, fmt.Errorf("prepare database: %w", err)
	}
	return &Store{pool: pool}, nil
}

func (s *Store) Close() { s.pool.Close() }

// Submit adds a job. The same non-empty submitKey always gives back the same job.
func (s *Store) Submit(ctx context.Context, queue, task string, spec Spec, lives int, submitKey string) (int64, error) {
	if queue == "" {
		queue = "default"
	}
	if lives <= 0 {
		lives = 9
	}
	raw, err := json.Marshal(spec)
	if err != nil {
		return 0, err
	}
	var key *string
	if submitKey != "" {
		key = &submitKey
	}
	var id int64
	err = s.pool.QueryRow(ctx, `
		INSERT INTO jobs (queue, task, spec, lives, submit_key) VALUES ($1,$2,$3,$4,$5)
		ON CONFLICT (submit_key) DO UPDATE SET submit_key = EXCLUDED.submit_key
		RETURNING id`, queue, task, raw, lives, key).Scan(&id)
	return id, err
}

// Claim takes the oldest job that is waiting, or whose owner stopped renewing its
// lease. It returns nil when there is nothing to do.
func (s *Store) Claim(ctx context.Context, queue, worker string, lease time.Duration) (*Job, error) {
	for {
		var job *Job
		again := false
		err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
			var id int64
			var epoch, lives int
			err := tx.QueryRow(ctx, `
				SELECT id, epoch, lives FROM jobs
				WHERE queue = $1 AND (state = 'queued' OR (state = 'running' AND lease_until < clock_timestamp()))
				ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED`, queue).Scan(&id, &epoch, &lives)
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			if err != nil {
				return err
			}
			if epoch >= lives {
				again = true
				return outOfLives(ctx, tx, id, lives)
			}
			if _, err := tx.Exec(ctx, `
				UPDATE jobs SET state = 'running', epoch = epoch + 1, worker = $2,
				       lease_until = clock_timestamp() + $3::interval WHERE id = $1`, id, worker, lease); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO attempts (job_id, epoch, worker) VALUES ($1,$2,$3)`, id, epoch+1, worker); err != nil {
				return err
			}
			job, err = getJob(ctx, tx, id)
			return err
		})
		if err != nil || !again {
			return job, err
		}
	}
}

// outOfLives ends a job that keeps killing its workers. If an outside action is
// still open, "failed" would hide that it may have happened.
func outOfLives(ctx context.Context, tx pgx.Tx, id int64, lives int) error {
	var open bool
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM steps WHERE job_id = $1 AND state = 'intent' AND sends > 0)`, id).Scan(&open); err != nil {
		return err
	}
	state, reason := Failed, fmt.Sprintf("used all %d lives", lives)
	if open {
		state, reason = Unknown, reason+", with an outside action that may have happened"
	}
	_, err := tx.Exec(ctx, `UPDATE jobs SET state = $2, reason = $3, finished_at = now() WHERE id = $1`, id, state, reason)
	return err
}

// Renew extends the lease.
func (s *Store) Renew(ctx context.Context, job *Job, lease time.Duration) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE jobs SET lease_until = clock_timestamp() + $3::interval
		WHERE id = $1 AND epoch = $2 AND state = 'running'`, job.ID, job.Epoch, lease)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrLost
	}
	return err
}

// Release gives the job back at once, for a worker that is told to stop.
// It doesn't use up a life.
func (s *Store) Release(ctx context.Context, job *Job) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE jobs SET state = 'queued', lease_until = NULL, worker = '', lives = lives + 1
		WHERE id = $1 AND epoch = $2 AND state = 'running'`, job.ID, job.Epoch)
	return err
}

// Resume reads what earlier owners wrote down.
func (s *Store) Resume(ctx context.Context, job *Job) (steps []Step, tree []byte, err error) {
	err = s.fenced(ctx, job, func(tx pgx.Tx) error {
		if steps, err = listSteps(ctx, tx, job.ID); err != nil {
			return err
		}
		err := tx.QueryRow(ctx, `SELECT tree FROM checkpoints WHERE job_id = $1`, job.ID).Scan(&tree)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		return err
	})
	return steps, tree, err
}

// Intent writes down the exact request before anything is done.
func (s *Store) Intent(ctx context.Context, job *Job, seq int, call Call, kind Kind, key string) (Step, error) {
	var step Step
	raw, err := json.Marshal(call.Args)
	if err != nil {
		return step, err
	}
	err = s.fenced(ctx, job, func(tx pgx.Tx) error {
		// The key is random, so a row with our key is our own write from a try
		// whose reply got lost. A row with another key is somebody else's.
		if _, err := tx.Exec(ctx, `
			INSERT INTO steps (job_id, seq, epoch, tool, kind, request, key) VALUES ($1,$2,$3,$4,$5,$6,$7)
			ON CONFLICT (job_id, seq) DO NOTHING`, job.ID, seq, job.Epoch, call.Tool, string(kind), raw, key); err != nil {
			return err
		}
		if step, err = getStep(ctx, tx, job.ID, seq); err != nil {
			return err
		}
		if step.Key != key {
			return fmt.Errorf("step %d already has another intent", seq)
		}
		return nil
	})
	return step, err
}

// MarkSend records that a request is about to leave. Until this is stored, we know
// for certain that nothing was sent.
func (s *Store) MarkSend(ctx context.Context, job *Job, seq, send int) (Step, error) {
	var step Step
	err := s.fenced(ctx, job, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `
			UPDATE steps SET sends = $3, sent_at = clock_timestamp(), first_sent_at = COALESCE(first_sent_at, clock_timestamp())
			WHERE job_id = $1 AND seq = $2 AND state = 'intent'`, job.ID, seq, send); err != nil {
			return err
		}
		var err error
		step, err = getStep(ctx, tx, job.ID, seq)
		return err
	})
	return step, err
}

// MarkUnsent takes back a first MarkSend when the connection was refused, so the
// request certainly never arrived.
func (s *Store) MarkUnsent(ctx context.Context, job *Job, seq int) error {
	return s.fenced(ctx, job, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			UPDATE steps SET sends = 0, sent_at = NULL, first_sent_at = NULL
			WHERE job_id = $1 AND seq = $2 AND state = 'intent' AND sends <= 1`, job.ID, seq)
		return err
	})
}

// SinceSend gives the age of the first and the last send by the database's clock,
// so workers with different clocks agree.
func (s *Store) SinceSend(ctx context.Context, job *Job, seq int) (first, last time.Duration, err error) {
	var f, l float64
	err = retry(ctx, func(ctx context.Context) error {
		return s.pool.QueryRow(ctx, `
			SELECT COALESCE(extract(epoch FROM clock_timestamp() - first_sent_at),0)::float8,
			       COALESCE(extract(epoch FROM clock_timestamp() - sent_at),0)::float8
			FROM steps WHERE job_id = $1 AND seq = $2`, job.ID, seq).Scan(&f, &l)
	})
	return time.Duration(f * float64(time.Second)), time.Duration(l * float64(time.Second)), err
}

// Result closes a step. For a step that changed files, tree holds the new copy, and
// both are stored together or not at all.
func (s *Store) Result(ctx context.Context, job *Job, seq int, result string, isError bool, tree []byte) error {
	return s.fenced(ctx, job, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `
			UPDATE steps SET state = 'done', result = $3, is_error = $4, finished_at = now()
			WHERE job_id = $1 AND seq = $2 AND state = 'intent'`, job.ID, seq, clean(result), isError); err != nil {
			return err
		}
		if tree == nil {
			return nil
		}
		_, err := tx.Exec(ctx, `
			INSERT INTO checkpoints (job_id, seq, tree) VALUES ($1,$2,$3)
			ON CONFLICT (job_id) DO UPDATE SET seq = EXCLUDED.seq, tree = EXCLUDED.tree`, job.ID, seq, tree)
		return err
	})
}

// Finish ends the job.
func (s *Store) Finish(ctx context.Context, job *Job, state, result, reason string) error {
	return retry(ctx, func(ctx context.Context) error {
		tag, err := s.pool.Exec(ctx, `
			UPDATE jobs SET state = $3, result = $4, reason = $5, finished_at = now(), lease_until = NULL
			WHERE id = $1 AND epoch = $2 AND state IN ('running', $3)`, job.ID, job.Epoch, state, clean(result), clean(reason))
		if err == nil && tag.RowsAffected() == 0 {
			return ErrLost
		}
		return err
	})
}

// Settle is a person's answer about a job in state unknown: did the action happen?
func (s *Store) Settle(ctx context.Context, id int64, happened bool, note string) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			UPDATE jobs SET state = 'queued', reason = '', finished_at = NULL, lives = GREATEST(lives, epoch + 9)
			WHERE id = $1 AND state = 'unknown'`, id)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return ErrConflict
		}
		if happened {
			_, err = tx.Exec(ctx, `
				UPDATE steps SET state = 'done', finished_at = now(), result = $2
				WHERE job_id = $1 AND state = 'intent'`, id, clean("a person confirmed that this happened. "+note))
		} else {
			_, err = tx.Exec(ctx, `
				UPDATE steps SET sends = 0, sent_at = NULL, first_sent_at = NULL
				WHERE job_id = $1 AND state = 'intent'`, id)
		}
		return err
	})
}

// Forget drops journal entries. Only the two simple runners in the kill test use it.
func (s *Store) Forget(ctx context.Context, job *Job, everything bool) error {
	return s.fenced(ctx, job, func(tx pgx.Tx) error {
		if everything {
			if _, err := tx.Exec(ctx, `DELETE FROM checkpoints WHERE job_id = $1`, job.ID); err != nil {
				return err
			}
		}
		_, err := tx.Exec(ctx, `DELETE FROM steps WHERE job_id = $1 AND ($2 OR state = 'intent')`, job.ID, everything)
		return err
	})
}

func (s *Store) Get(ctx context.Context, id int64) (*Job, error) { return getJob(ctx, s.pool, id) }

func (s *Store) Steps(ctx context.Context, id int64) ([]Step, error) {
	return listSteps(ctx, s.pool, id)
}

func (s *Store) Checkpoint(ctx context.Context, id int64) ([]byte, error) {
	var tree []byte
	err := s.pool.QueryRow(ctx, `SELECT tree FROM checkpoints WHERE job_id = $1`, id).Scan(&tree)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return tree, err
}

// NewKey makes an idempotency key. Random, because a key built from the job number
// would repeat after the database is recreated, and the service would then silently
// ignore a new request.
func NewKey() string { return "nl_" + strings.ToLower(rand.Text()) }

// fenced runs fn in a transaction that holds the job's row, and only if we still
// own it. fn can run twice: a commit whose reply was lost is tried again.
func (s *Store) fenced(ctx context.Context, job *Job, fn func(pgx.Tx) error) error {
	return retry(ctx, func(ctx context.Context) error {
		return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
			var one int
			err := tx.QueryRow(ctx, `
				SELECT 1 FROM jobs WHERE id = $1 AND epoch = $2 AND state = 'running' FOR UPDATE`, job.ID, job.Epoch).Scan(&one)
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrLost
			}
			if err != nil {
				return err
			}
			return fn(tx)
		})
	})
}

// retry repeats fn while the database can't be reached. The caller's context ends
// it: a worker's context is cancelled when its lease runs out.
func retry(ctx context.Context, fn func(context.Context) error) error {
	wait := 50 * time.Millisecond
	for {
		try, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := fn(try)
		cancel()
		if err == nil || !transient(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(wait):
		}
		wait = min(wait*2, time.Second)
	}
}

func transient(err error) bool {
	if errors.Is(err, ErrLost) || errors.Is(err, pgx.ErrNoRows) {
		return false
	}
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		switch pg.Code[:2] {
		case "08", "53", "57", "40": // connection, resources, shutdown, rollback
			return true
		}
		return false
	}
	var conn *pgconn.ConnectError
	return errors.As(err, &conn) || pgconn.SafeToRetry(err) || pgconn.Timeout(err) ||
		errors.Is(err, context.DeadlineExceeded) || isNet(err)
}

func isNet(err error) bool {
	text := err.Error()
	for _, s := range []string{"unexpected EOF", "connection reset", "broken pipe", "conn closed", "connection refused", "EOF"} {
		if strings.Contains(text, s) {
			return true
		}
	}
	return false
}

// clean drops the one character Postgres text can't hold, and broken UTF-8.
func clean(s string) string { return strings.ToValidUTF8(strings.ReplaceAll(s, "\x00", ""), "?") }

type querier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

func getJob(ctx context.Context, q querier, id int64) (*Job, error) {
	var j Job
	var raw []byte
	err := q.QueryRow(ctx, `
		SELECT id, queue, task, spec, state, reason, result, epoch, lives, worker, created_at, finished_at
		FROM jobs WHERE id = $1`, id).Scan(&j.ID, &j.Queue, &j.Task, &raw, &j.State, &j.Reason, &j.Result,
		&j.Epoch, &j.Lives, &j.Worker, &j.CreatedAt, &j.FinishedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &j, json.Unmarshal(raw, &j.Spec)
}

const stepColumns = `seq, epoch, tool, kind, request, key, state, sends, first_sent_at, sent_at, result, is_error`

func scanStep(row pgx.Row) (Step, error) {
	var st Step
	var raw []byte
	err := row.Scan(&st.Seq, &st.Epoch, &st.Tool, &st.Kind, &raw, &st.Key, &st.State, &st.Sends,
		&st.FirstSentAt, &st.SentAt, &st.Result, &st.IsError)
	if err != nil {
		return st, err
	}
	return st, json.Unmarshal(raw, &st.Args)
}

func getStep(ctx context.Context, q querier, id int64, seq int) (Step, error) {
	return scanStep(q.QueryRow(ctx, `SELECT `+stepColumns+` FROM steps WHERE job_id = $1 AND seq = $2`, id, seq))
}

func listSteps(ctx context.Context, q querier, id int64) ([]Step, error) {
	rows, err := q.Query(ctx, `SELECT `+stepColumns+` FROM steps WHERE job_id = $1 ORDER BY seq`, id)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Step, error) { return scanStep(r) })
}
