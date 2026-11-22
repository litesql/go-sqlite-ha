package sqliteha

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/url"
	"time"

	"github.com/litesql/go-ha"
	sqlite3 "modernc.org/sqlite/lib"
)

const defaultBackupPagesPerStep int32 = 128 // ~512 KiB batch (page_size=4096)

type BackupOption func(*backupConfig)

type backupConfig struct {
	pagesPerStep int32
	stepPause    time.Duration
	retryDelay   time.Duration
	destVFS      string
	copyOut      func(dst io.Writer, src io.Reader) (int64, error)
}

func WithBackupPagesPerStep(pages int32) BackupOption {
	return func(c *backupConfig) {
		if pages != 0 {
			c.pagesPerStep = pages
		}
	}
}

func WithBackupStepPause(d time.Duration) BackupOption {
	return func(c *backupConfig) { c.stepPause = d }
}

func WithBackupDestVFS(vfsName string) BackupOption {
	return func(c *backupConfig) { c.destVFS = vfsName }
}

func WithBackupOutputCopy(fn func(dst io.Writer, src io.Reader) (int64, error)) BackupOption {
	return func(c *backupConfig) { c.copyOut = fn }
}

func Backup(ctx context.Context, db *sql.DB, w io.Writer) error {
	return NewBackupFn()(ctx, db, w)
}

func NewBackupFn(opts ...BackupOption) ha.BackupFn {
	cfg := backupConfig{
		pagesPerStep: defaultBackupPagesPerStep,
		retryDelay:   10 * time.Millisecond,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	return func(ctx context.Context, db *sql.DB, w io.Writer) error {
		return ha.BackupWithAdapterCopy(
			ctx,
			db,
			w,
			func(sqliteSrcConn SQLiteConn) ([]byte, error) {
				return sqliteSrcConn.Serialize()
			},
			func(ctx context.Context, sqliteSrcConn SQLiteConn, destName string) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				destURI := buildBackupDestURI(destName, cfg.destVFS)
				bkp, err := sqliteSrcConn.NewBackup(destURI)
				if err != nil {
					return err
				}
				finished := false
				defer func() {
					if !finished {
						_ = bkp.Finish()
					}
				}()

				for {
					if err := ctx.Err(); err != nil {
						return err
					}
					more, stepErr := bkp.Step(cfg.pagesPerStep)
					if stepErr != nil {
						if isTransientBackupErr(stepErr) {
							if err := sleepContext(ctx, cfg.retryDelay); err != nil {
								return err
							}
							continue
						}
						return fmt.Errorf("backup step error: %w", stepErr)
					}
					if !more {
						break
					}
					if cfg.stepPause > 0 {
						if err := sleepContext(ctx, cfg.stepPause); err != nil {
							return err
						}
					}
				}

				finished = true
				if err := bkp.Finish(); err != nil {
					return fmt.Errorf("backup finish error: %w", err)
				}
				return nil
			},
			cfg.copyOut,
		)
	}
}

func buildBackupDestURI(destPath, vfsName string) string {
	if vfsName == "" {
		return destPath
	}
	u := url.URL{Scheme: "file", Path: destPath}
	q := u.Query()
	q.Set("vfs", vfsName)
	u.RawQuery = q.Encode()
	return u.String()
}

func isTransientBackupErr(err error) bool {
	var coder interface{ Code() int }
	if errors.As(err, &coder) {
		base := coder.Code() & 0xff
		return base == sqlite3.SQLITE_BUSY || base == sqlite3.SQLITE_LOCKED
	}
	return false
}

func sleepContext(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
