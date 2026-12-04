// Package aftercommit defers application effects until the outer transaction commits.
// It contains no database or transport dependencies.
package aftercommit

import "context"

type (
	key   struct{}
	queue struct {
		effects, rollback []func()
		committed         bool
	}
)

// Scope is installed only by the transaction manager. Its runner must be called
// exactly once, after a successful COMMIT. Transactions are used sequentially.
func Scope(ctx context.Context) (context.Context, func()) {
	q := &queue{}
	return context.WithValue(ctx, key{}, q), func() {
		q.committed = true
		for _, effect := range q.effects {
			effect()
		}
	}
}

// OnRollback releases resources held by an operation in an outer transaction.
// The operation itself handles failure when no outer transaction is present.
func OnRollback(ctx context.Context, effect func()) {
	if q, ok := ctx.Value(key{}).(*queue); ok {
		q.rollback = append(q.rollback, effect)
	}
}

// Abort is deferred by the transaction manager, including on panic/COMMIT error.
func Abort(ctx context.Context) {
	if q, ok := ctx.Value(key{}).(*queue); ok && !q.committed {
		for _, effect := range q.rollback {
			effect()
		}
	}
}

// Do queues an effect in an outer transaction, or executes it immediately when
// the caller has already completed its own transaction.
func Do(ctx context.Context, effect func()) {
	if q, ok := ctx.Value(key{}).(*queue); ok {
		q.effects = append(q.effects, effect)
		return
	}
	effect()
}
