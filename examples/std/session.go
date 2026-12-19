package std

import (
	"fmt"

	"github.com/google/uuid"

	"github.com/ClickHouse/clickhouse-go/v2"
)

func Sessions() error {
	env, err := GetStdTestEnvironment()
	if err != nil {
		return err
	}
	conn := clickhouse.OpenDB(&clickhouse.Options{
		Addr: []string{fmt.Sprintf("%s:%d", env.Host, env.HttpPort)},
		Auth: clickhouse.Auth{
			Database: env.Database,
			Username: env.Username,
			Password: env.Password,
		},
		Protocol: clickhouse.HTTP,
		Settings: clickhouse.Settings{
			"session_id": uuid.NewString(),
		},
	})
	defer conn.Close()
	if _, err := conn.Exec(`DROP TABLE IF EXISTS example`); err != nil {
		return err
	}
	_, err = conn.Exec(`
		CREATE TEMPORARY TABLE IF NOT EXISTS example (
			  Col1 UInt8
		)
	`)
	if err != nil {
		return err
	}
	scope, err := conn.Begin()
	if err != nil {
		return err
	}
	batch, err := scope.Prepare("INSERT INTO example")
	if err != nil {
		return err
	}
	for i := 0; i < 10; i++ {
		_, err := batch.Exec(
			uint8(i),
		)
		if err != nil {
			return err
		}
	}
	// The batch is sent when the transaction commits.
	if err := scope.Commit(); err != nil {
		return err
	}
	rows, err := conn.Query("SELECT * FROM example")
	if err != nil {
		return err
	}
	defer rows.Close()

	var (
		col1  uint8
		count int
	)
	for rows.Next() {
		if err := rows.Scan(&col1); err != nil {
			return err
		}
		fmt.Printf("row: col1=%d\n", col1)
		count++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if count != 10 {
		return fmt.Errorf("expected 10 rows, got %d", count)
	}
	return nil
}
