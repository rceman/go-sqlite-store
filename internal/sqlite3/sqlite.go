// Package sqlite3 is a thin, pure-Go wrapper around the SQLite engine embedded
// by modernc.org/sqlite. It preserves the managed SQL boundary used by the
// store: one statement per request, an authorizer that rejects transaction
// control/ATTACH/DETACH/PRAGMA for caller SQL, and a read-only check for
// QueryReadOnly.
package sqlite3

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
	"unsafe"

	"modernc.org/libc"
	"modernc.org/libc/sys/types"
	sqlite3 "modernc.org/sqlite/lib"
)

var (
	ErrBusy                = errors.New("sqlite busy")
	ErrLocked              = errors.New("sqlite locked")
	ErrReadOnlyRequired    = errors.New("sqlite statement must be read-only")
	ErrStatementNotAllowed = errors.New("sqlite statement is not allowed through the managed store API")
	ErrMultipleStatements  = errors.New("sqlite request must contain exactly one statement")
)

const ptrSize = int(unsafe.Sizeof(uintptr(0)))

func allocOut(tls *libc.TLS) (uintptr, error) {
	p := libc.Xcalloc(tls, 1, types.Size_t(ptrSize))
	if p == 0 {
		return 0, errors.New("sqlite out of memory")
	}
	return p, nil
}

func outUintptr(p uintptr) uintptr {
	b := libc.GoBytes(p, ptrSize)
	return *(*uintptr)(unsafe.Pointer(&b[0]))
}

type Config struct {
	Path              string
	Synchronous       string
	BusyTimeout       time.Duration
	CacheKiB          int
	MmapBytes         int64
	WALAutoCheckpoint int
	JournalSizeLimit  int64
	ForeignKeys       bool
}

type Conn struct {
	tls *libc.TLS
	db  uintptr
}

type ExecResult struct {
	RowsAffected int64 `json:"rows_affected"`
	LastInsertID int64 `json:"last_insert_id"`
}

type QueryResult struct {
	Columns []string `json:"columns"`
	Rows    [][]any  `json:"rows"`
}

func Open(cfg Config) (*Conn, error) {
	if cfg.Path == "" {
		return nil, errors.New("sqlite path is required")
	}
	conn := &Conn{tls: libc.NewTLS()}

	ppDb, err := allocOut(conn.tls)
	if err != nil {
		conn.tls.Close()
		return nil, err
	}
	cpath, err := libc.CString(cfg.Path)
	if err != nil {
		libc.Xfree(conn.tls, ppDb)
		conn.tls.Close()
		return nil, err
	}
	flags := int32(sqlite3.SQLITE_OPEN_READWRITE | sqlite3.SQLITE_OPEN_CREATE | sqlite3.SQLITE_OPEN_NOMUTEX)
	rc := sqlite3.Xsqlite3_open_v2(conn.tls, cpath, ppDb, flags, 0)
	libc.Xfree(conn.tls, cpath)
	db := outUintptr(ppDb)
	libc.Xfree(conn.tls, ppDb)
	if rc != sqlite3.SQLITE_OK {
		if db != 0 {
			msg := libc.GoString(sqlite3.Xsqlite3_errmsg(conn.tls, db))
			sqlite3.Xsqlite3_close(conn.tls, db)
			conn.tls.Close()
			return nil, fmt.Errorf("sqlite open: %s", msg)
		}
		conn.tls.Close()
		return nil, fmt.Errorf("sqlite open rc=%d", int(rc))
	}
	conn.db = db

	timeoutMS := int(cfg.BusyTimeout / time.Millisecond)
	if timeoutMS <= 0 {
		timeoutMS = 5000
	}
	sqlite3.Xsqlite3_busy_timeout(conn.tls, conn.db, int32(timeoutMS))

	syncMode := strings.ToUpper(strings.TrimSpace(cfg.Synchronous))
	if syncMode == "" {
		syncMode = "FULL"
	}
	switch syncMode {
	case "FULL", "NORMAL", "EXTRA", "OFF":
	default:
		conn.Close()
		return nil, fmt.Errorf("unsupported synchronous mode %q", cfg.Synchronous)
	}
	if cfg.CacheKiB <= 0 {
		cfg.CacheKiB = 8192
	}
	if cfg.MmapBytes <= 0 {
		cfg.MmapBytes = 256 << 20
	}
	if cfg.WALAutoCheckpoint <= 0 {
		cfg.WALAutoCheckpoint = 2000
	}
	if cfg.JournalSizeLimit <= 0 {
		cfg.JournalSizeLimit = 64 << 20
	}

	pragmas := []string{
		"PRAGMA journal_mode=WAL",
		"PRAGMA synchronous=" + syncMode,
		"PRAGMA temp_store=MEMORY",
		fmt.Sprintf("PRAGMA cache_size=-%d", cfg.CacheKiB),
		fmt.Sprintf("PRAGMA mmap_size=%d", cfg.MmapBytes),
		fmt.Sprintf("PRAGMA wal_autocheckpoint=%d", cfg.WALAutoCheckpoint),
		fmt.Sprintf("PRAGMA journal_size_limit=%d", cfg.JournalSizeLimit),
	}
	if cfg.ForeignKeys {
		pragmas = append(pragmas, "PRAGMA foreign_keys=ON")
	}
	for _, pragma := range pragmas {
		if _, err := conn.Exec(pragma); err != nil {
			conn.Close()
			return nil, fmt.Errorf("%s: %w", pragma, err)
		}
	}
	return conn, nil
}

func (c *Conn) Close() error {
	if c == nil || c.db == 0 {
		return nil
	}
	rc := sqlite3.Xsqlite3_close(c.tls, c.db)
	c.db = 0
	if c.tls != nil {
		c.tls.Close()
		c.tls = nil
	}
	if rc != sqlite3.SQLITE_OK {
		return fmt.Errorf("sqlite close rc=%d", int(rc))
	}
	return nil
}

func (c *Conn) Exec(sql string, args ...any) (ExecResult, error) {
	stmt, err := c.prepare(sql)
	if err != nil {
		return ExecResult{}, err
	}
	return c.execPrepared(stmt, args)
}

// ExecUser executes one caller-supplied write statement while preserving store-owned
// transaction and connection semantics. Transaction control, ATTACH/DETACH and PRAGMA
// statements are rejected.
func (c *Conn) ExecUser(sql string, args ...any) (ExecResult, error) {
	stmt, err := c.prepareUser(sql, false)
	if err != nil {
		return ExecResult{}, err
	}
	return c.execPrepared(stmt, args)
}

func (c *Conn) execPrepared(stmt uintptr, args []any) (ExecResult, error) {
	defer sqlite3.Xsqlite3_finalize(c.tls, stmt)
	if err := c.bindAll(stmt, args); err != nil {
		return ExecResult{}, err
	}
	for {
		rc := sqlite3.Xsqlite3_step(c.tls, stmt)
		if rc == sqlite3.SQLITE_ROW {
			continue
		}
		if rc != sqlite3.SQLITE_DONE {
			return ExecResult{}, c.errForRC(rc)
		}
		break
	}
	return ExecResult{
		RowsAffected: int64(sqlite3.Xsqlite3_changes(c.tls, c.db)),
		LastInsertID: int64(sqlite3.Xsqlite3_last_insert_rowid(c.tls, c.db)),
	}, nil
}

// QueryReadOnly executes exactly one caller-supplied statement and rejects anything
// SQLite does not classify as read-only. This prevents reader connections from
// bypassing the single-writer invariant (for example with INSERT ... RETURNING).
func (c *Conn) QueryReadOnly(sql string, args ...any) (QueryResult, error) {
	stmt, err := c.prepareUser(sql, true)
	if err != nil {
		return QueryResult{}, err
	}
	defer sqlite3.Xsqlite3_finalize(c.tls, stmt)
	if sqlite3.Xsqlite3_stmt_readonly(c.tls, stmt) == 0 {
		return QueryResult{}, ErrReadOnlyRequired
	}
	return c.queryPrepared(stmt, args)
}

func (c *Conn) Query(sql string, args ...any) (QueryResult, error) {
	stmt, err := c.prepare(sql)
	if err != nil {
		return QueryResult{}, err
	}
	defer sqlite3.Xsqlite3_finalize(c.tls, stmt)
	return c.queryPrepared(stmt, args)
}

func (c *Conn) queryPrepared(stmt uintptr, args []any) (QueryResult, error) {
	if err := c.bindAll(stmt, args); err != nil {
		return QueryResult{}, err
	}

	ncol := int(sqlite3.Xsqlite3_column_count(c.tls, stmt))
	out := QueryResult{Columns: make([]string, ncol)}
	for i := 0; i < ncol; i++ {
		out.Columns[i] = libc.GoString(sqlite3.Xsqlite3_column_name(c.tls, stmt, int32(i)))
	}
	for {
		rc := sqlite3.Xsqlite3_step(c.tls, stmt)
		switch rc {
		case sqlite3.SQLITE_DONE:
			return out, nil
		case sqlite3.SQLITE_ROW:
			row := make([]any, ncol)
			for i := 0; i < ncol; i++ {
				row[i] = c.columnValue(stmt, i)
			}
			out.Rows = append(out.Rows, row)
		default:
			return QueryResult{}, c.errForRC(rc)
		}
	}
}

func (c *Conn) BeginImmediate() error { _, err := c.Exec("BEGIN IMMEDIATE"); return err }
func (c *Conn) Commit() error         { _, err := c.Exec("COMMIT"); return err }
func (c *Conn) Rollback() error       { _, err := c.Exec("ROLLBACK"); return err }

func (c *Conn) prepare(sql string) (uintptr, error) {
	csql, err := libc.CString(sql)
	if err != nil {
		return 0, err
	}
	defer libc.Xfree(c.tls, csql)
	ppStmt, err := allocOut(c.tls)
	if err != nil {
		return 0, err
	}
	pTail, err := allocOut(c.tls)
	if err != nil {
		libc.Xfree(c.tls, ppStmt)
		return 0, err
	}
	rc := sqlite3.Xsqlite3_prepare_v2(c.tls, c.db, csql, -1, ppStmt, pTail)
	stmt := outUintptr(ppStmt)
	tail := outUintptr(pTail)
	libc.Xfree(c.tls, pTail)
	libc.Xfree(c.tls, ppStmt)
	if rc != sqlite3.SQLITE_OK {
		return 0, c.errForRC(rc)
	}
	if stmt == 0 {
		return 0, errors.New("sqlite statement is empty")
	}

	// Ask SQLite to parse the tail too. Whitespace/comments produce no statement;
	// any second real statement is rejected to keep one request = one statement.
	if tail != 0 {
		offset := tail - csql
		tailByte := byte(1)
		if offset < uintptr(len(sql)) {
			tailByte = sql[offset]
		} else if offset == uintptr(len(sql)) {
			tailByte = 0
		}
		if tailByte != 0 {
			ppExtra, err := allocOut(c.tls)
			if err != nil {
				sqlite3.Xsqlite3_finalize(c.tls, stmt)
				return 0, err
			}
			rc = sqlite3.Xsqlite3_prepare_v2(c.tls, c.db, tail, -1, ppExtra, 0)
			extra := outUintptr(ppExtra)
			libc.Xfree(c.tls, ppExtra)
			if rc != sqlite3.SQLITE_OK {
				sqlite3.Xsqlite3_finalize(c.tls, stmt)
				return 0, c.errForRC(rc)
			}
			if extra != 0 {
				sqlite3.Xsqlite3_finalize(c.tls, extra)
				sqlite3.Xsqlite3_finalize(c.tls, stmt)
				return 0, ErrMultipleStatements
			}
		}
	}
	return stmt, nil
}

type authorizerFunc = func(*libc.TLS, uintptr, int32, uintptr, uintptr, uintptr, uintptr) int32

// authorizerPointer returns the code pointer of a package-level authorizer
// function in the representation expected by the transpiled sqlite3 callback
// slots (same technique modernc.org/sqlite uses for C callbacks).
func authorizerPointer(f authorizerFunc) uintptr {
	return *(*uintptr)(unsafe.Pointer(&struct{ f authorizerFunc }{f}))
}

func userWriteAuthorizer(_ *libc.TLS, _ uintptr, action int32, _, _, _, _ uintptr) int32 {
	switch action {
	case sqlite3.SQLITE_TRANSACTION,
		sqlite3.SQLITE_SAVEPOINT,
		sqlite3.SQLITE_ATTACH,
		sqlite3.SQLITE_DETACH,
		sqlite3.SQLITE_PRAGMA:
		return sqlite3.SQLITE_DENY
	default:
		return sqlite3.SQLITE_OK
	}
}

func userReadAuthorizer(_ *libc.TLS, _ uintptr, action int32, _, _, _, _ uintptr) int32 {
	switch action {
	case sqlite3.SQLITE_TRANSACTION,
		sqlite3.SQLITE_SAVEPOINT,
		sqlite3.SQLITE_ATTACH,
		sqlite3.SQLITE_DETACH,
		sqlite3.SQLITE_PRAGMA:
		return sqlite3.SQLITE_DENY
	default:
		return sqlite3.SQLITE_OK
	}
}

func (c *Conn) prepareUser(sql string, readOnly bool) (uintptr, error) {
	auth := authorizerPointer(userWriteAuthorizer)
	if readOnly {
		auth = authorizerPointer(userReadAuthorizer)
	}
	rc := sqlite3.Xsqlite3_set_authorizer(c.tls, c.db, auth, 0)
	if rc != sqlite3.SQLITE_OK {
		return 0, c.errForRC(rc)
	}
	stmt, err := c.prepare(sql)
	clearRC := sqlite3.Xsqlite3_set_authorizer(c.tls, c.db, 0, 0)
	if err != nil {
		if strings.Contains(err.Error(), "not authorized") {
			return 0, fmt.Errorf("%w: %v", ErrStatementNotAllowed, err)
		}
		return 0, err
	}
	if clearRC != sqlite3.SQLITE_OK {
		sqlite3.Xsqlite3_finalize(c.tls, stmt)
		return 0, c.errForRC(clearRC)
	}
	return stmt, nil
}

func (c *Conn) errForRC(rc int32) error {
	msg := libc.GoString(sqlite3.Xsqlite3_errmsg(c.tls, c.db))
	switch rc {
	case sqlite3.SQLITE_BUSY:
		return fmt.Errorf("%w: %s", ErrBusy, msg)
	case sqlite3.SQLITE_LOCKED:
		return fmt.Errorf("%w: %s", ErrLocked, msg)
	default:
		return fmt.Errorf("sqlite rc=%d: %s", int(rc), msg)
	}
}

func (c *Conn) bindAll(stmt uintptr, args []any) error {
	want := int(sqlite3.Xsqlite3_bind_parameter_count(c.tls, stmt))
	if want != len(args) {
		return fmt.Errorf("sqlite bind count: query wants %d args, got %d", want, len(args))
	}
	for i, arg := range args {
		if err := c.bindOne(stmt, i+1, arg); err != nil {
			return fmt.Errorf("bind arg %d: %w", i+1, err)
		}
	}
	return nil
}

func (c *Conn) bindOne(stmt uintptr, idx int, v any) error {
	i := int32(idx)
	var rc int32
	switch x := v.(type) {
	case nil:
		rc = sqlite3.Xsqlite3_bind_null(c.tls, stmt, i)
	case bool:
		n := int64(0)
		if x {
			n = 1
		}
		rc = sqlite3.Xsqlite3_bind_int64(c.tls, stmt, i, n)
	case int:
		rc = sqlite3.Xsqlite3_bind_int64(c.tls, stmt, i, int64(x))
	case int8:
		rc = sqlite3.Xsqlite3_bind_int64(c.tls, stmt, i, int64(x))
	case int16:
		rc = sqlite3.Xsqlite3_bind_int64(c.tls, stmt, i, int64(x))
	case int32:
		rc = sqlite3.Xsqlite3_bind_int64(c.tls, stmt, i, int64(x))
	case int64:
		rc = sqlite3.Xsqlite3_bind_int64(c.tls, stmt, i, x)
	case uint:
		if uint64(x) > math.MaxInt64 {
			return errors.New("uint overflows sqlite INTEGER")
		}
		rc = sqlite3.Xsqlite3_bind_int64(c.tls, stmt, i, int64(x))
	case uint8:
		rc = sqlite3.Xsqlite3_bind_int64(c.tls, stmt, i, int64(x))
	case uint16:
		rc = sqlite3.Xsqlite3_bind_int64(c.tls, stmt, i, int64(x))
	case uint32:
		rc = sqlite3.Xsqlite3_bind_int64(c.tls, stmt, i, int64(x))
	case uint64:
		if x > math.MaxInt64 {
			return errors.New("uint64 overflows sqlite INTEGER")
		}
		rc = sqlite3.Xsqlite3_bind_int64(c.tls, stmt, i, int64(x))
	case float32:
		rc = sqlite3.Xsqlite3_bind_double(c.tls, stmt, i, float64(x))
	case float64:
		rc = sqlite3.Xsqlite3_bind_double(c.tls, stmt, i, x)
	case string:
		p, err := libc.CString(x)
		if err != nil {
			return err
		}
		rc = sqlite3.Xsqlite3_bind_text(c.tls, stmt, i, p, int32(len(x)), sqlite3.SQLITE_TRANSIENT)
		libc.Xfree(c.tls, p)
	case []byte:
		if len(x) == 0 {
			rc = sqlite3.Xsqlite3_bind_null(c.tls, stmt, i)
		} else {
			p, err := libc.CString(string(x))
			if err != nil {
				return err
			}
			rc = sqlite3.Xsqlite3_bind_blob(c.tls, stmt, i, p, int32(len(x)), sqlite3.SQLITE_TRANSIENT)
			libc.Xfree(c.tls, p)
		}
	case time.Time:
		rc = sqlite3.Xsqlite3_bind_int64(c.tls, stmt, i, x.UnixNano())
	default:
		return fmt.Errorf("unsupported sqlite bind type %T", v)
	}
	if rc != sqlite3.SQLITE_OK {
		return fmt.Errorf("sqlite bind rc=%d", int(rc))
	}
	return nil
}

func (c *Conn) columnValue(stmt uintptr, idx int) any {
	i := int32(idx)
	switch sqlite3.Xsqlite3_column_type(c.tls, stmt, i) {
	case sqlite3.SQLITE_INTEGER:
		return int64(sqlite3.Xsqlite3_column_int64(c.tls, stmt, i))
	case sqlite3.SQLITE_FLOAT:
		return float64(sqlite3.Xsqlite3_column_double(c.tls, stmt, i))
	case sqlite3.SQLITE_TEXT:
		p := sqlite3.Xsqlite3_column_text(c.tls, stmt, i)
		n := int(sqlite3.Xsqlite3_column_bytes(c.tls, stmt, i))
		if p == 0 || n == 0 {
			return ""
		}
		return string(libc.GoBytes(p, n))
	case sqlite3.SQLITE_BLOB:
		p := sqlite3.Xsqlite3_column_blob(c.tls, stmt, i)
		n := int(sqlite3.Xsqlite3_column_bytes(c.tls, stmt, i))
		if p == 0 || n == 0 {
			return []byte{}
		}
		return append([]byte(nil), libc.GoBytes(p, n)...)
	case sqlite3.SQLITE_NULL:
		return nil
	default:
		return nil
	}
}
