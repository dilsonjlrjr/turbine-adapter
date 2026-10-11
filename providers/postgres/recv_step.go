package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/YakirOren/turbine"
	"github.com/jackc/pgx/v5"
)

// recvCheckpoint returns the completed Recv checkpoint of a step. found is
// false when the step still has to be executed.
func (d *DB) recvCheckpoint(ctx context.Context, input turbine.RecvStepInput) (msg *string, found bool, err error) {
	var output, fn string
	var endedAt int64
	err = d.pool.QueryRow(ctx, d.q(`SELECT output, function_name, ended_at_epoch_ms FROM {oo}
		WHERE workflow_id = $1 AND function_id = $2`), input.WorkflowUUID, input.FunctionID).Scan(&output, &fn, &endedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("failed to get recv checkpoint: %w", err)
	}
	if endedAt == 0 {
		return nil, false, nil
	}
	if fn == turbine.RecvTimeoutStepName {
		return nil, true, nil
	}
	return &output, true, nil
}

const upsertRecvCheckpoint = `INSERT INTO {oo}
		(id, workflow_id, function_id, function_name, output, error, started_at_epoch_ms, ended_at_epoch_ms)
	VALUES ($1, $2, $3, $4, $5, '', $6, $6)
	ON CONFLICT (workflow_id, function_id) DO UPDATE SET
		function_name = EXCLUDED.function_name, output = EXCLUDED.output, error = '',
		started_at_epoch_ms = EXCLUDED.started_at_epoch_ms, ended_at_epoch_ms = EXCLUDED.ended_at_epoch_ms`

func (d *DB) checkpointArgs(input turbine.RecvStepInput, fnName, output string) []any {
	return []any{stepID(input.WorkflowUUID, input.FunctionID), input.WorkflowUUID, input.FunctionID, fnName, output, time.Now().UnixMilli()}
}

// consumeAndCheckpoint takes the oldest unconsumed message and records the
// step checkpoint in one transaction. msg is nil when the mailbox is empty.
func (d *DB) consumeAndCheckpoint(ctx context.Context, input turbine.RecvStepInput) (*string, error) {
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
	if _, err := tx.Exec(ctx, d.q(upsertRecvCheckpoint), d.checkpointArgs(input, turbine.RecvStepName, msg)...); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return &msg, nil
}

// RecvStep implements turbine.SystemDatabase: a durable Recv whose outcome
// (message or timeout) is checkpointed under the step id, with the message
// consumption and the checkpoint in the same transaction.
func (d *DB) RecvStep(ctx context.Context, input turbine.RecvStepInput) (*string, error) {
	if msg, found, err := d.recvCheckpoint(ctx, input); err != nil || found {
		return msg, err
	}
	msg, err := d.awaitMessage(ctx, input.WorkflowUUID, input.Topic, input.Timeout, func(ctx context.Context) (*string, error) {
		return d.consumeAndCheckpoint(ctx, input)
	})
	if err != nil || msg != nil {
		return msg, err
	}
	if _, err := d.pool.Exec(ctx, d.q(upsertRecvCheckpoint), d.checkpointArgs(input, turbine.RecvTimeoutStepName, "")...); err != nil {
		return nil, d.waitErr(ctx, "failed to record recv timeout", err)
	}
	return nil, nil //nolint:nilnil // a recorded timeout is (nil, nil).
}
