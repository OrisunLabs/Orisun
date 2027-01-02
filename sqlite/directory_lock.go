package sqlite

import (
	"errors"
	"fmt"
	"path/filepath"

	"zombiezen.com/go/sqlite"
	"zombiezen.com/go/sqlite/sqlitex"
)

// ErrDirectoryInUse means another running store owns the SQLite directory.
var ErrDirectoryInUse = errors.New("SQLite directory is in use by another Orisun store")

// directoryLockFile cannot collide with a boundary, whose files end in .db.
const directoryLockFile = "orisun.lock"

// lockDirectory gives one store sole ownership of a directory until the
// returned connection closes. A store caches the active rules of its
// boundaries and wakes its own subscribers, so a second store writing to the
// same files would bypass rules and leave subscribers waiting.
//
// The lock is an exclusive transaction on an otherwise unused SQLite file. It
// works wherever SQLite does, ends with its process, and leaves the boundary
// files readable by backup tools.
func lockDirectory(dir string) (*sqlite.Conn, error) {
	path := filepath.Join(dir, directoryLockFile)
	conn, err := sqlite.OpenConn(path, sqlite.OpenReadWrite|sqlite.OpenCreate)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	conn.SetBusyTimeout(0)
	if err := sqlitex.ExecuteTransient(conn, "BEGIN EXCLUSIVE", nil); err != nil {
		_ = conn.Close()
		if sqlite.ErrCode(err).ToPrimary() == sqlite.ResultBusy {
			return nil, fmt.Errorf("%w: %s", ErrDirectoryInUse, dir)
		}
		return nil, fmt.Errorf("lock %s: %w", path, err)
	}
	return conn, nil
}
