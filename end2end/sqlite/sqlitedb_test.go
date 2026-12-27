package sqlite

import (
	"database/sql"
	"errors"
	"fmt"
	"testing"
)

// helper to get table names from sqlite_master
func getTableNames(t *testing.T, db *sql.DB) map[string]struct{} {
	t.Helper()
	rows, err := db.Query("SELECT name FROM sqlite_master WHERE type='table'")
	if err != nil {
		t.Fatalf("query sqlite_master failed: %v", err)
	}
	defer func() { _ = rows.Close() }()
	names := make(map[string]struct{})
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("scan name failed: %v", err)
		}
		names[name] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows err: %v", err)
	}
	return names
}

func TestOpenTestDb_CreatesTables(t *testing.T) {
	db := OpenTestDb(t)
	t.Cleanup(func() { _ = db.Close() })

	if db == nil {
		t.Fatalf("expected non-nil *sql.DB")
	}
	if err := db.Ping(); err != nil {
		t.Fatalf("db.Ping failed: %v", err)
	}

	names := getTableNames(t, db)

	expected := []string{
		"DalgoE2E_E2ETest1",
		"DalgoE2E_E2ETest2",
		"NonExistingKind",
	}
	for _, name := range expected {
		if _, ok := names[name]; !ok {
			t.Fatalf("expected table %q to exist; got tables: %v", name, keys(names))
		}
	}
}

func keys(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func getColumns(t *testing.T, db *sql.DB, table string) map[string]string {
	t.Helper()
	// PRAGMA table_info returns: cid, name, type, notnull, dflt_value, pk
	rows, err := db.Query("PRAGMA table_info(\"" + table + "\")")
	if err != nil {
		t.Fatalf("PRAGMA table_info(%s) failed: %v", table, err)
	}
	defer func() { _ = rows.Close() }()
	cols := map[string]string{}
	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull int
		var dflt sql.NullString
		var pk int
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			t.Fatalf("scan pragma row failed: %v", err)
		}
		cols[name] = ctype
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows err: %v", err)
	}
	return cols
}

func TestOpenTestDb_TableSchemas(t *testing.T) {
	db := OpenTestDb(t)
	t.Cleanup(func() { _ = db.Close() })

	// E2ETest1 has ID1 column, others have ID
	cols1 := getColumns(t, db, "DalgoE2E_E2ETest1")
	for _, want := range []string{"ID1", "StringProp", "IntegerProp"} {
		if _, ok := cols1[want]; !ok {
			t.Fatalf("table DalgoE2E_E2ETest1 missing column %q; have %v", want, cols1)
		}
	}

	cols2 := getColumns(t, db, "DalgoE2E_E2ETest2")
	for _, want := range []string{"ID", "StringProp", "IntegerProp"} {
		if _, ok := cols2[want]; !ok {
			t.Fatalf("table DalgoE2E_E2ETest2 missing column %q; have %v", want, cols2)
		}
	}

	cols3 := getColumns(t, db, "NonExistingKind")
	for _, want := range []string{"ID", "StringProp", "IntegerProp"} {
		if _, ok := cols3[want]; !ok {
			t.Fatalf("table NonExistingKind missing column %q; have %v", want, cols3)
		}
	}
}

func TestOpenTestDbErrors(t *testing.T) {
	for _, stage := range []string{"open", "exec"} {
		t.Run(stage, func(t *testing.T) {
			failure := errors.New("forced " + stage + " error")
			open := func(driver, dsn string) (*sql.DB, error) {
				if stage == "open" {
					return nil, failure
				}
				db, err := sql.Open(driver, dsn)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = db.Close() })
				return db, nil
			}
			exec := func(*sql.DB, string, ...any) (sql.Result, error) {
				if stage == "open" {
					t.Fatal("executed SQL after open failed")
				}
				return nil, failure
			}
			var messages []string
			report := func(format string, args ...any) {
				messages = append(messages, fmt.Sprintf(format, args...))
			}
			if db := openTestDb(report, open, exec); db != nil {
				t.Fatalf("expected nil database, got %v", db)
			}
			want := "sql.Exec: Error: forced exec error\n"
			if stage == "open" {
				want = "sql.Open : Error : forced open error\n"
			}
			if len(messages) != 1 || messages[0] != want {
				t.Fatalf("reported %q, want %q", messages, want)
			}
		})
	}
}
