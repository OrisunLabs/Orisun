package sqlite

import (
	"fmt"
	"path/filepath"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"zombiezen.com/go/sqlite"
	"zombiezen.com/go/sqlite/sqlitex"
)

// The name cannot collide with a boundary, whose files end in .db.
const directoryLockFile = "orisun.lock"

// lockDirectory makes this store the only one that uses dir until release is
// called. SQLite would let a second store write safely, but subscriber names,
// commit hints, and the boundary catalog belong to one store. The operating system
// drops the lock if the process dies.
func lockDirectory(dir string) (release func() error, err error) {
	conn, err := sqlite.OpenConn(filepath.Join(dir, directoryLockFile), sqlite.OpenReadWrite, sqlite.OpenCreate)
	if err != nil {
		return nil, fmt.Errorf("open sqlite directory lock: %w", err)
	}
	conn.SetBusyTimeout(0)
	if err := sqlitex.ExecuteTransient(conn, "BEGIN EXCLUSIVE", nil); err != nil {
		_ = conn.Close()
		if sqlite.ErrCode(err).ToPrimary() == sqlite.ResultBusy {
			return nil, statuscode.Errorf(statuscode.FailedPrecondition,
				"sqlite directory %s is already in use by another Orisun store", dir)
		}
		return nil, fmt.Errorf("lock sqlite directory: %w", err)
	}
	return conn.Close, nil
}
