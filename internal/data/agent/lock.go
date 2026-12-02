package agentdata

import (
	"context"
	"time"
)

// TryAdvisoryLock acquires a session-scoped PostgreSQL advisory lock on a
// dedicated connection. The returned release function unlocks and closes the
// connection. A process crash releases the lock as soon as PostgreSQL notices
// the connection is gone.
func (s *Store) TryAdvisoryLock(ctx context.Context, name string) (func(), bool, error) {
	if name == "" {
		name = "nonoka:agent:maintenance"
	}
	sqlDB, err := s.db.DB()
	if err != nil {
		return nil, false, err
	}
	conn, err := sqlDB.Conn(ctx)
	if err != nil {
		return nil, false, err
	}
	var locked bool
	if err := conn.QueryRowContext(ctx, "SELECT pg_try_advisory_lock(hashtextextended($1, 0))", name).Scan(&locked); err != nil {
		_ = conn.Close()
		return nil, false, err
	}
	if !locked {
		_ = conn.Close()
		return nil, false, nil
	}
	released := false
	release := func() {
		if released {
			return
		}
		released = true
		unlockCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, _ = conn.ExecContext(unlockCtx, "SELECT pg_advisory_unlock(hashtextextended($1, 0))", name)
		_ = conn.Close()
	}
	return release, true, nil
}
