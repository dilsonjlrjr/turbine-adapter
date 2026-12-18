package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/YakirOren/turbine"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// notifyBatch runs stmt and one pg_notify per key in a single round trip and
// implicit transaction, so the notifications are delivered on commit. The
// local waiters are woken after the batch succeeded.
func (d *DB) notifyBatch(ctx context.Context, stmt string, args []any, keys ...string) error {
	batch := &pgx.Batch{}
	batch.Queue(d.q(stmt), args...)
	for _, k := range keys {
		if len(k) <= maxNotifyPayload {
			batch.Queue("SELECT pg_notify($1, $2)", d.channel, k)
		}
	}
	br := d.pool.SendBatch(ctx, batch)
	var firstErr error
	for range batch.Len() {
		if _, err := br.Exec(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if err := br.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	if firstErr != nil {
		return firstErr
	}
	for _, k := range keys {
		d.bus.notify(k)
	}
	return nil
}

// Send implements turbine.SystemDatabase.
func (d *DB) Send(ctx context.Context, input turbine.SendInput) error {
	id := randomID()
	if input.ProducerWorkflow != "" {
		id = fmt.Sprintf("snd_%s_%d", input.ProducerWorkflow, input.ProducerStepID)
	}
	err := d.notifyBatch(ctx, `INSERT INTO {nt} (id, destination_id, topic, message, created_at_epoch_ms, consumed)
		VALUES ($1, $2, $3, $4, $5, FALSE) ON CONFLICT (id) DO NOTHING`,
		[]any{id, input.DestinationUUID, input.Topic, messageOrNull(input.Message), time.Now().UnixMilli()},
		input.DestinationUUID+"::"+input.Topic)
	if err != nil {
		return fmt.Errorf("failed to send notification: %w", err)
	}
	return nil
}

// recvStart upserts the recv step row and returns its deadline. The start of
// an interrupted recv is kept, but not that of an unfinished row another step
// left at this ID, so a recovered wait only waits the time left.
func (d *DB) recvStart(ctx context.Context, input turbine.RecvInput) (time.Time, error) {
	var startedAt int64
	err := d.pool.QueryRow(ctx, d.q(`INSERT INTO {oo}
			(id, workflow_id, function_id, function_name, output, error, started_at_epoch_ms, ended_at_epoch_ms)
		VALUES ($1, $2, $3, 'pt.recv', '', '', $4, 0)
		ON CONFLICT (workflow_id, function_id) DO UPDATE SET
			started_at_epoch_ms = CASE WHEN {oo}.function_name = 'pt.recv'
				THEN {oo}.started_at_epoch_ms ELSE EXCLUDED.started_at_epoch_ms END,
			function_name = 'pt.recv'
		RETURNING started_at_epoch_ms`),
		stepID(input.WorkflowUUID, input.FunctionID), input.WorkflowUUID, input.FunctionID, time.Now().UnixMilli()).Scan(&startedAt)
	if err != nil {
		return time.Time{}, d.waitErr(ctx, "failed to record recv start", err)
	}
	return time.UnixMilli(startedAt).Add(input.Timeout), nil
}

// completeRecv sets the output and end time of the recv step row.
func completeRecv(ctx context.Context, q interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}, stmt string, input turbine.RecvInput, output string,
) error {
	_, err := q.Exec(ctx, stmt, input.WorkflowUUID, input.FunctionID, output, time.Now().UnixMilli())
	return err
}

// consume atomically takes the oldest unconsumed message and completes the
// recv step with it in one transaction; SKIP LOCKED makes concurrent receivers
// (in any process) pick different rows. Returns nil when there is no message.
func (d *DB) consume(ctx context.Context, input turbine.RecvInput) (*string, error) {
	tx, err := d.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var msg string
	err = tx.QueryRow(ctx, d.q(`UPDATE {nt} SET consumed = TRUE
		WHERE id = (
			SELECT id FROM {nt}
			WHERE destination_id = $1 AND topic = $2 AND consumed = FALSE
			ORDER BY created_at_epoch_ms ASC, seq ASC
			LIMIT 1
			FOR UPDATE SKIP LOCKED)
		RETURNING message`), input.WorkflowUUID, input.Topic).Scan(&msg)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil //nolint:nilnil // no message available.
	}
	if err != nil {
		return nil, err
	}
	if err := completeRecv(ctx, tx, d.q(recvCompleteSQL), input, msg); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return &msg, nil
}

const recvCompleteSQL = `UPDATE {oo} SET output = $3, ended_at_epoch_ms = $4
	WHERE workflow_id = $1 AND function_id = $2`

// recordRecvTimeout checkpoints a timeout as an empty output.
func (d *DB) recordRecvTimeout(ctx context.Context, input turbine.RecvInput) error {
	if err := completeRecv(ctx, d.pool, d.q(recvCompleteSQL), input, ""); err != nil {
		return d.waitErr(ctx, "failed to record recv timeout", err)
	}
	return nil
}

// Recv implements turbine.SystemDatabase.
func (d *DB) Recv(ctx context.Context, input turbine.RecvInput) (*string, error) {
	deadlineAt, err := d.recvStart(ctx, input)
	if err != nil {
		return nil, err
	}

	key := input.WorkflowUUID + "::" + input.Topic
	ch := d.bus.wait(key) // register before the first query
	defer func() { d.bus.remove(key, ch) }()

	msg, err := d.consume(ctx, input)
	if err != nil {
		return nil, d.waitErr(ctx, "failed to consume notification", err)
	}
	if msg != nil {
		return msg, nil
	}
	remaining := time.Until(deadlineAt)
	if input.Timeout <= 0 || remaining <= 0 {
		return nil, d.recordRecvTimeout(ctx, input)
	}

	deadline := time.NewTimer(remaining)
	defer deadline.Stop()
	ticker := time.NewTicker(d.cfg.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ch:
			ch = d.bus.swap(key, ch)
		case <-ticker.C:
		case <-deadline.C:
			// A message can land right at the deadline with its notification
			// still pending: check once more before recording the timeout.
			msg, err := d.consume(ctx, input)
			if err != nil {
				return nil, d.waitErr(ctx, "failed to consume notification", err)
			}
			if msg != nil {
				return msg, nil
			}
			return nil, d.recordRecvTimeout(ctx, input)
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		msg, err := d.consume(ctx, input)
		if err != nil {
			return nil, d.waitErr(ctx, "failed to consume notification", err)
		}
		if msg != nil {
			return msg, nil
		}
	}
}

// waitErr returns ctx.Err() when the context ended, otherwise a wrapped error.
func (d *DB) waitErr(ctx context.Context, what string, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	return fmt.Errorf("%s: %w", what, err)
}

// SetEvent implements turbine.SystemDatabase.
func (d *DB) SetEvent(ctx context.Context, input turbine.SetEventInput) error {
	err := d.notifyBatch(ctx, `INSERT INTO {ev} (id, workflow_id, key, value) VALUES ($1, $2, $3, $4)
		ON CONFLICT (workflow_id, key) DO UPDATE SET value = EXCLUDED.value`,
		[]any{input.WorkflowUUID + "_" + input.Key, input.WorkflowUUID, input.Key, deref(input.Value)},
		input.WorkflowUUID+"::"+input.Key)
	if err != nil {
		return fmt.Errorf("failed to set event: %w", err)
	}
	return nil
}

func (d *DB) readEvent(ctx context.Context, workflowID, key string) (*string, error) {
	var value string
	err := d.pool.QueryRow(ctx, d.q(`SELECT value FROM {ev} WHERE workflow_id = $1 AND key = $2`), workflowID, key).Scan(&value)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil //nolint:nilnil // the event does not exist.
	}
	if err != nil {
		return nil, err
	}
	return &value, nil
}

// GetEvent implements turbine.SystemDatabase.
func (d *DB) GetEvent(ctx context.Context, input turbine.GetEventInput) (*string, error) {
	if input.Timeout <= 0 {
		v, err := d.readEvent(ctx, input.TargetWorkflowUUID, input.Key)
		if err != nil {
			return nil, d.waitErr(ctx, "failed to get event", err)
		}
		return v, nil
	}

	key := input.TargetWorkflowUUID + "::" + input.Key
	ch := d.bus.wait(key)
	defer func() { d.bus.remove(key, ch) }()
	deadline := time.NewTimer(input.Timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(d.cfg.PollInterval)
	defer ticker.Stop()

	for {
		v, err := d.readEvent(ctx, input.TargetWorkflowUUID, input.Key)
		if err != nil {
			return nil, d.waitErr(ctx, "failed to get event", err)
		}
		if v != nil {
			return v, nil
		}
		select {
		case <-ch:
			ch = d.bus.swap(key, ch)
		case <-ticker.C:
		case <-deadline.C:
			return nil, nil //nolint:nilnil // timeout without the event is (nil, nil).
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// messageOrNull stores a nil message as the JSON literal "null": an empty
// recv output means a timeout, so a message is never stored empty.
func messageOrNull(m *string) string {
	if m == nil {
		return "null"
	}
	return *m
}
