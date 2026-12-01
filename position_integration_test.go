package customorm

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lib/pq"
)

type orderedTestParent struct {
	Id int64 `customsql:"pkey:id"`
}

func (*orderedTestParent) GetTableName() string { return "ordered_test_parents" }

type orderedTestRow struct {
	Id       int64              `customsql:"pkey:id"`
	Position int64              `customsql:"POSition;position"`
	Parent   *orderedTestParent `customsql:"fkey:Parent_ID"`
	Owner    *orderedTestParent `customsql:"fkey:owner_id"`
}

func (*orderedTestRow) GetTableName() string { return "ordered_test_rows" }

func TestConcurrentPositionChangesPostgreSQL(t *testing.T) {
	database, applicationName := openPositionTestDatabase(t)
	orm := Init(database)
	insert := func(parentID int64) (int64, error) {
		return orm.InsertRow(&orderedTestRow{
			Parent: &orderedTestParent{Id: parentID},
			Owner:  &orderedTestParent{Id: 99},
		})
	}
	seed := func(t *testing.T, parentID int64) []int64 {
		t.Helper()
		ids := make([]int64, 3)
		for i := range ids {
			id, err := insert(parentID)
			if err != nil {
				t.Fatal(err)
			}
			ids[i] = id
		}
		assertPositionOrder(t, database, parentID, ids...)
		return ids
	}
	move := func(id, position int64) error {
		return orm.UpdateRow(&orderedTestRow{Id: id, Position: position}, true, map[string]bool{"Position": true})
	}

	t.Run("two moves serialize in one list", func(t *testing.T) {
		ids := seed(t, 1)
		gate := holdPositionList(t, database, 1)
		first := startPositionOperation(func() error { return move(ids[0], 3) })
		second := startPositionOperation(func() error { return move(ids[2], 1) })
		waitForPositionLocks(t, database, applicationName, 2)
		if err := gate.Commit(); err != nil {
			t.Fatal(err)
		}
		finishPositionOperation(t, first)
		finishPositionOperation(t, second)
		assertPositionOrder(t, database, 1, ids[2], ids[1], ids[0])
	})

	t.Run("moves in other lists can complete while one parent is locked", func(t *testing.T) {
		left, right := seed(t, 2), seed(t, 3)
		gate := holdPositionList(t, database, 2)
		first := startPositionOperation(func() error { return move(left[2], 1) })
		waitForPositionLocks(t, database, applicationName, 1)
		second := startPositionOperation(func() error { return move(right[0], 3) })
		finishPositionOperation(t, second)
		assertPositionOrder(t, database, 3, right[1], right[2], right[0])
		if err := gate.Commit(); err != nil {
			t.Fatal(err)
		}
		finishPositionOperation(t, first)
		assertPositionOrder(t, database, 2, left[2], left[0], left[1])
	})

	t.Run("append and move acquire the same list lock", func(t *testing.T) {
		ids := seed(t, 4)
		gate := holdPositionList(t, database, 4)
		moved := startPositionOperation(func() error { return move(ids[2], 1) })
		var appended int64
		added := startPositionOperation(func() error {
			var err error
			appended, err = insert(4)
			return err
		})
		waitForPositionLocks(t, database, applicationName, 2)
		if err := gate.Commit(); err != nil {
			t.Fatal(err)
		}
		finishPositionOperation(t, moved)
		finishPositionOperation(t, added)
		assertPositionOrder(t, database, 4, ids[2], ids[0], ids[1], appended)
	})
}

func TestPositionOperationsRespectContext(t *testing.T) {
	database, applicationName := openPositionTestDatabase(t)
	orm := Init(database)
	const parentID = 1
	insert := func(ctx context.Context) (int64, error) {
		return orm.InsertRowContext(ctx, &orderedTestRow{
			Parent: &orderedTestParent{Id: parentID},
			Owner:  &orderedTestParent{Id: 99},
		})
	}
	first, err := insert(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	second, err := insert(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	move := func(ctx context.Context) error {
		return orm.UpdateRowContext(ctx, &orderedTestRow{Id: second, Position: 1}, true, map[string]bool{"Position": true})
	}

	gate := holdPositionList(t, database, parentID)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	moveResult := startPositionOperation(func() error { return move(ctx) })
	insertResult := startPositionOperation(func() error {
		_, err := insert(ctx)
		return err
	})
	waitForPositionLocks(t, database, applicationName, 2)
	cancel()

	for _, result := range []<-chan error{moveResult, insertResult} {
		select {
		case err := <-result:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("blocked operation returned %v; want %v", err, context.Canceled)
			}
		case <-time.After(4 * time.Second):
			t.Fatal("canceled operation still waiting for the parent lock")
		}
	}
	assertPositionOrder(t, database, parentID, first, second)

	if err := gate.Commit(); err != nil {
		t.Fatal(err)
	}
	retryCtx, cancelRetry := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancelRetry()
	if err := move(retryCtx); err != nil {
		t.Fatal(err)
	}
	appended, err := insert(retryCtx)
	if err != nil {
		t.Fatal(err)
	}
	assertPositionOrder(t, database, parentID, second, first, appended)
}

func TestOrderedUpdateIsAtomicPostgreSQL(t *testing.T) {
	database, applicationName := openPositionTestDatabase(t)
	orm := Init(database)
	parent := &orderedTestParent{Id: 1}
	const originalOwnerID = 99
	insert := func() int64 {
		t.Helper()
		id, err := orm.InsertRow(&orderedTestRow{Parent: parent, Owner: &orderedTestParent{Id: originalOwnerID}})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	first, second := insert(), insert()
	save := func(ctx context.Context, ownerID int64) error {
		row := &orderedTestRow{Id: second, Position: 1, Owner: &orderedTestParent{Id: ownerID}}
		return orm.UpdateRowContext(ctx, row, true, map[string]bool{"Position": true, "Owner": true})
	}
	assertOwner := func(want int64) {
		t.Helper()
		var ownerID int64
		if err := database.QueryRow("SELECT owner_id FROM ordered_test_rows WHERE id = $1", second).Scan(&ownerID); err != nil {
			t.Fatal(err)
		}
		if ownerID != want {
			t.Fatalf("row %d owner = %d, want %d", second, ownerID, want)
		}
	}

	err := save(context.Background(), 1000)
	var pgErr *pq.Error
	if !errors.As(err, &pgErr) || pgErr.Code != "23503" {
		t.Fatalf("invalid owner returned %v, want a foreign key violation", err)
	}
	assertPositionOrder(t, database, parent.Id, first, second)
	assertOwner(originalOwnerID)

	const blockedOwnerID = 3
	gate, err := database.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer gate.Rollback()
	var lockedID int64
	if err := gate.QueryRow("SELECT id FROM ordered_test_parents WHERE id = $1 FOR UPDATE", blockedOwnerID).Scan(&lockedID); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	result := startPositionOperation(func() error { return save(ctx, blockedOwnerID) })
	waitForPositionLocks(t, database, applicationName, 1)
	assertPositionOrder(t, database, parent.Id, first, second)
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("blocked field update returned %v, want %v", err, context.Canceled)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("canceled field update still waiting for the foreign key row")
	}
	assertPositionOrder(t, database, parent.Id, first, second)
	assertOwner(originalOwnerID)

	if err := gate.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := save(context.Background(), blockedOwnerID); err != nil {
		t.Fatal(err)
	}
	assertPositionOrder(t, database, parent.Id, second, first)
	assertOwner(blockedOwnerID)

	if err := save(context.Background(), originalOwnerID); err != nil {
		t.Fatal(err)
	}
	assertPositionOrder(t, database, parent.Id, second, first)
	assertOwner(originalOwnerID)
}

func openPositionTestDatabase(t *testing.T) (*sql.DB, string) {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_DSN")
	if dsn == "" {
		t.Skip("TEST_DATABASE_DSN is not configured")
	}
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		var err error
		dsn, err = pq.ParseURL(dsn)
		if err != nil {
			t.Fatal(err)
		}
	}
	admin, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close() })

	schema := fmt.Sprintf("orm_position_%d", time.Now().UnixNano())
	if _, err := admin.Exec("CREATE SCHEMA " + schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec("DROP SCHEMA " + schema + " CASCADE"); err != nil {
			t.Error(err)
		}
	})

	database, err := sql.Open("postgres", dsn+" search_path="+schema+" application_name="+schema+" statement_timeout=10000")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close() })
	database.SetMaxOpenConns(8)
	_, err = database.Exec(`
		CREATE TABLE ordered_test_parents (id bigint PRIMARY KEY);
		CREATE TABLE ordered_test_rows (
			id bigserial PRIMARY KEY,
			parent_id bigint NOT NULL REFERENCES ordered_test_parents (id),
			owner_id bigint NOT NULL REFERENCES ordered_test_parents (id),
			position bigint NOT NULL,
			UNIQUE (parent_id, position)
		);
		INSERT INTO ordered_test_parents VALUES (1), (2), (3), (4), (99);
	`)
	if err != nil {
		t.Fatal(err)
	}
	return database, schema
}

func holdPositionList(t *testing.T, database *sql.DB, parentID int64) *sql.Tx {
	t.Helper()
	tx, err := database.Begin()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	var lockedID int64
	if err := tx.QueryRow("SELECT id FROM ordered_test_parents WHERE id = $1 FOR NO KEY UPDATE", parentID).Scan(&lockedID); err != nil {
		t.Fatal(err)
	}
	return tx
}

func waitForPositionLocks(t *testing.T, database *sql.DB, applicationName string, want int) {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		var blocked int
		err := database.QueryRow(`
			SELECT COUNT(*) FROM pg_stat_activity
			WHERE datname = current_database() AND application_name = $1 AND wait_event_type = 'Lock'
		`, applicationName).Scan(&blocked)
		if err != nil {
			t.Fatal(err)
		}
		if blocked >= want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("expected %d operations to wait for the parent lock", want)
}

func startPositionOperation(run func() error) <-chan error {
	result := make(chan error, 1)
	go func() { result <- run() }()
	return result
}

func finishPositionOperation(t *testing.T, result <-chan error) {
	t.Helper()
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("ordered operation did not finish")
	}
}

func assertPositionOrder(t *testing.T, database *sql.DB, parentID int64, want ...int64) {
	t.Helper()
	rows, err := database.Query("SELECT id, position FROM ordered_test_rows WHERE parent_id = $1 ORDER BY position", parentID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	i := 0
	for rows.Next() {
		var id, position int64
		if err := rows.Scan(&id, &position); err != nil {
			t.Fatal(err)
		}
		if i >= len(want) || id != want[i] || position != int64(i+1) {
			t.Fatalf("parent %d: row %d has id=%d position=%d; want ordered ids %v", parentID, i, id, position, want)
		}
		i++
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if i != len(want) {
		t.Fatalf("parent %d: got %d rows; want %d", parentID, i, len(want))
	}
}
