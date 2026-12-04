package trip

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/whxtelyy/template/internal/infra/postgres/transaction"
)

// CommandProcessed serializes a command before checking the inbox. The lock is
// transaction scoped: concurrent deliveries wait for COMMIT/rollback, including
// when they arrive on different partitions. Hash collisions only serialize work.
func (r *TripRepository) CommandProcessed(ctx context.Context, id uuid.UUID) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	executor := transaction.ExecutorFromContext(ctx, r.pool)
	if _, err := executor.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", id.String()); err != nil {
		return false, fmt.Errorf("lock command: %w", err)
	}
	var exists bool
	if err := executor.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM processed_commands WHERE command_id = $1)", id).Scan(&exists); err != nil {
		return false, fmt.Errorf("check command: %w", err)
	}
	return exists, nil
}

func (r *TripRepository) RecordCommand(ctx context.Context, commandID, tripID uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, r.queryTimeout)
	defer cancel()
	_, err := transaction.ExecutorFromContext(ctx, r.pool).Exec(ctx,
		"INSERT INTO processed_commands (command_id, trip_id) VALUES ($1, $2)", commandID, tripID)
	if err != nil {
		return fmt.Errorf("record command: %w", err)
	}
	return nil
}
