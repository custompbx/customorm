package customorm

import (
	"database/sql"
	"errors"
	"os"
	"testing"

	"github.com/lib/pq"
)

type returningTestParent struct {
	Id int64 `customsql:"pkey:id"`
}

func (*returningTestParent) GetTableName() string { return "orm_returning_test_parents" }

type returningTestRow struct {
	Id       int64                `customsql:"pkey:id"`
	Parent   *returningTestParent `customsql:"fkey:parent_id"`
	Name     string               `customsql:"display_name"`
	Enabled  bool                 `customsql:"enabled"`
	Position int64                `customsql:"position;position"`
}

func (*returningTestRow) GetTableName() string { return "orm_returning_test_rows" }

func TestUpdateRowReturningPostgreSQL(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_DSN")
	if dsn == "" {
		t.Skip("TEST_DATABASE_DSN is not configured")
	}
	database, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close() })
	// Keep the temporary tables and all queries on one PostgreSQL session.
	database.SetMaxOpenConns(1)
	_, err = database.Exec(`
		CREATE TEMP TABLE orm_returning_test_parents (id bigint PRIMARY KEY);
		CREATE TEMP TABLE orm_returning_test_rows (
			id bigint PRIMARY KEY,
			parent_id bigint NOT NULL REFERENCES orm_returning_test_parents (id),
			display_name text NOT NULL UNIQUE,
			enabled boolean NOT NULL,
			position bigint NOT NULL
		);
		INSERT INTO orm_returning_test_parents VALUES (10), (20);
		INSERT INTO orm_returning_test_rows VALUES
			(1, 10, 'initial', true, 1),
			(2, 10, 'occupied', false, 2);
	`)
	if err != nil {
		t.Fatal(err)
	}

	orm := Init(database)
	t.Run("returns complete persisted row after a partial update", func(t *testing.T) {
		result, err := orm.UpdateRowReturning(
			&returningTestRow{Id: 1, Name: "updated", Parent: &returningTestParent{Id: 20}}, true, map[string]bool{"Name": true, "Parent": true})
		if err != nil {
			t.Fatal(err)
		}
		row, ok := result.(returningTestRow)
		if !ok || row.Id != 1 || row.Name != "updated" || row.Parent == nil ||
			row.Parent.Id != 20 || !row.Enabled || row.Position != 1 {
			t.Fatalf("unexpected returned row: %+v", result)
		}
	})

	t.Run("preserves PostgreSQL constraint errors", func(t *testing.T) {
		_, err := orm.UpdateRowReturning(&returningTestRow{Id: 1, Name: "occupied"}, true, map[string]bool{"Name": true})
		var pgErr *pq.Error
		if !errors.As(err, &pgErr) || pgErr.Code != "23505" {
			t.Fatalf("error = %v, want unique violation", err)
		}
		got, err := orm.GetDataById(&returningTestRow{}, 1)
		if err != nil || got.(returningTestRow).Name != "updated" {
			t.Fatalf("stored row = %+v, error = %v", got, err)
		}
	})

	t.Run("reports deleted rows", func(t *testing.T) {
		if err := orm.DeleteRowByArgId(&returningTestRow{}, 2); err != nil {
			t.Fatal(err)
		}
		got, err := orm.UpdateRowReturning(&returningTestRow{Id: 2, Name: "gone"}, true, map[string]bool{"Name": true})
		if got != nil || !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("row = %+v, error = %v, want sql.ErrNoRows", got, err)
		}
	})
}

func TestUpdateRowReturningRejectsPositionUpdatesBeforeWriting(t *testing.T) {
	orm := Init(nil)
	result, err := orm.UpdateRowReturning(
		&returningTestRow{Id: 1, Name: "ordinary", Position: 2},
		true, map[string]bool{"Name": true, "Position": true})
	if err == nil || result != nil {
		t.Fatalf("row = %+v, error = %v", result, err)
	}
}
