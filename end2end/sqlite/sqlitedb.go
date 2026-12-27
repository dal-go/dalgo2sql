package sqlite

import (
	"database/sql"
	"testing"

	_ "github.com/mattn/go-sqlite3"
)

func OpenTestDb(t *testing.T) *sql.DB {
	return openTestDb(t.Fatalf, sql.Open, (*sql.DB).Exec)
}

func openTestDb(fatalf func(string, ...any), open func(string, string) (*sql.DB, error), exec func(*sql.DB, string, ...any) (sql.Result, error)) *sql.DB {
	db, err := open("sqlite3", "file::memory:?cache=shared")
	if err != nil {
		fatalf("sql.Open : Error : %s\n", err)
		return nil
	}
	batch := []string{
		"CREATE TABLE DalgoE2E_E2ETest1 (ID1 VARCHAR(10) PRIMARY KEY, StringProp TEXT, IntegerProp INT);",
		"CREATE TABLE DalgoE2E_E2ETest2 (ID VARCHAR(10) PRIMARY KEY, StringProp TEXT, IntegerProp INT);",
		"CREATE TABLE NonExistingKind (ID VARCHAR(10) PRIMARY KEY, StringProp TEXT, IntegerProp INT);",
	}
	for _, b := range batch {
		_, err = exec(db, b)
		if err != nil {
			fatalf("sql.Exec: Error: %s\n", err)
			return nil
		}
	}
	return db
}
