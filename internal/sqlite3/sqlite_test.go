package sqlite3

import (
	"errors"
	"math"
	"path/filepath"
	"testing"
	"time"
)

func openTestConn(t *testing.T) *Conn {
	t.Helper()
	c, err := Open(Config{Path: filepath.Join(t.TempDir(), "sqlite3.db")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestBindAndColumnTypes(t *testing.T) {
	c := openTestConn(t)
	if _, err := c.Exec(`CREATE TABLE values_test(i INTEGER, r REAL, t TEXT, b BLOB, n TEXT, ts INTEGER, bo INTEGER)`); err != nil {
		t.Fatal(err)
	}
	stamp := time.Unix(1_700_000_000, 123_456_789).UTC()
	res, err := c.Exec(
		`INSERT INTO values_test(i,r,t,b,n,ts,bo) VALUES(?,?,?,?,?,?,?)`,
		int64(math.MaxInt64), 1.25, "hello", []byte{0, 1, 254, 255}, nil, stamp, true,
	)
	if err != nil {
		t.Fatal(err)
	}
	if res.RowsAffected != 1 || res.LastInsertID != 1 {
		t.Fatalf("unexpected exec result: %#v", res)
	}
	out, err := c.Query(`SELECT i,r,t,b,n,ts,bo FROM values_test`)
	if err != nil {
		t.Fatal(err)
	}
	if len(out.Columns) != 7 || len(out.Rows) != 1 || len(out.Rows[0]) != 7 {
		t.Fatalf("unexpected query result: %#v", out)
	}
	row := out.Rows[0]
	if row[0] != int64(math.MaxInt64) || row[1] != 1.25 || row[2] != "hello" {
		t.Fatalf("unexpected scalar values: %#v", row)
	}
	blob, ok := row[3].([]byte)
	if !ok || len(blob) != 4 || blob[0] != 0 || blob[1] != 1 || blob[2] != 254 || blob[3] != 255 {
		t.Fatalf("unexpected blob: %#v (%T)", row[3], row[3])
	}
	if row[4] != nil || row[5] != stamp.UnixNano() || row[6] != int64(1) {
		t.Fatalf("unexpected null/time/bool values: %#v", row)
	}
}

func TestEmptyBlobBindsNullAndEmptyBlobReadsEmptyBytes(t *testing.T) {
	c := openTestConn(t)
	if _, err := c.Exec(`CREATE TABLE b(x BLOB)`); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Exec(`INSERT INTO b(x) VALUES(?)`, []byte{}); err != nil {
		t.Fatal(err)
	}
	out, err := c.Query(`SELECT typeof(x), x IS NULL FROM b`)
	if err != nil {
		t.Fatal(err)
	}
	if out.Rows[0][0] != "null" || out.Rows[0][1] != int64(1) {
		t.Fatalf("empty []byte binding changed: %#v", out.Rows)
	}
	out, err = c.Query(`SELECT zeroblob(0)`)
	if err != nil {
		t.Fatal(err)
	}
	empty, ok := out.Rows[0][0].([]byte)
	if !ok || len(empty) != 0 {
		t.Fatalf("zero-length blob read: %#v (%T)", out.Rows[0][0], out.Rows[0][0])
	}
}

func TestManagedBoundary(t *testing.T) {
	c := openTestConn(t)
	if _, err := c.Exec(`CREATE TABLE kv(k TEXT PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{`BEGIN`, `COMMIT`, `SAVEPOINT x`, `ATTACH ':memory:' AS x`, `PRAGMA synchronous=OFF`} {
		if _, err := c.ExecUser(sql); !errors.Is(err, ErrStatementNotAllowed) {
			t.Fatalf("ExecUser(%q): got %v, want ErrStatementNotAllowed", sql, err)
		}
	}
	if _, err := c.QueryReadOnly(`INSERT INTO kv(k) VALUES('x') RETURNING k`); !errors.Is(err, ErrReadOnlyRequired) {
		t.Fatalf("QueryReadOnly(INSERT): got %v, want ErrReadOnlyRequired", err)
	}
	if _, err := c.QueryReadOnly(`PRAGMA cache_size=-1`); !errors.Is(err, ErrStatementNotAllowed) {
		t.Fatalf("QueryReadOnly(PRAGMA): got %v, want ErrStatementNotAllowed", err)
	}
}

func TestStatementCountAndBindErrors(t *testing.T) {
	c := openTestConn(t)
	if _, err := c.Exec(`CREATE TABLE kv(k TEXT PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Exec(`CREATE TABLE a(id INTEGER); CREATE TABLE b(id INTEGER)`); !errors.Is(err, ErrMultipleStatements) {
		t.Fatalf("got %v, want ErrMultipleStatements", err)
	}
	if _, err := c.Exec(`SELECT 1; -- trailing comment`); err != nil {
		t.Fatalf("trailing comment should be allowed: %v", err)
	}
	if _, err := c.Exec(`   `); err == nil {
		t.Fatal("expected empty statement error")
	}
	if _, err := c.Exec(`INSERT INTO kv(k) VALUES(?)`); err == nil {
		t.Fatal("expected bind count mismatch")
	}
	if _, err := c.Exec(`SELECT ?`, uint64(math.MaxInt64)+1); err == nil {
		t.Fatal("expected uint64 overflow error")
	}
	if _, err := c.Exec(`SELECT ?`, struct{}{}); err == nil {
		t.Fatal("expected unsupported bind type error")
	}
}
