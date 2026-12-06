package imdata

import (
	"database/sql/driver"
	"errors"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/fyerfyer/nonoka-im/internal/transient"
)

// markTransient tags PostgreSQL availability/failover errors with the shared
// sentinel at the repository boundary so consumers can retry them without
// importing a database driver. Constraint and data errors stay untagged.
func markTransient(err error) error {
	if err == nil || transient.Is(err) {
		return err
	}
	if errors.Is(err, driver.ErrBadConn) || pgconn.SafeToRetry(err) || pgconn.Timeout(err) {
		return transient.Mark(err)
	}
	var connectErr *pgconn.ConnectError
	if errors.As(err, &connectErr) {
		return transient.Mark(err)
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || len(pgErr.Code) < 2 {
		return err
	}
	// Class 08 is "connection exception"; every member is an infrastructure
	// failure rather than a problem with the statement itself.
	if pgErr.Code[:2] == "08" {
		return transient.Mark(err)
	}
	switch pgErr.Code {
	case "40001", // serialization_failure
		"40003", // statement_completion_unknown
		"40P01", // deadlock_detected
		"55P03", // lock_not_available
		"53300", // too_many_connections
		"57P01", // admin_shutdown
		"57P02", // crash_shutdown
		"57P03": // cannot_connect_now
		return transient.Mark(err)
	default:
		return err
	}
}
