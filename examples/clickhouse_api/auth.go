package clickhouse_api

import (
	"context"
	"fmt"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
)

func Auth() error {
	env, err := GetNativeTestEnvironment()
	if err != nil {
		return err
	}
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{fmt.Sprintf("%s:%d", env.Host, env.Port)},
		Auth: clickhouse.Auth{
			Database: env.Database,
			Username: env.Username,
			Password: env.Password,
		},
	})
	if err != nil {
		return err
	}
	v, err := conn.ServerVersion()
	fmt.Println(v)
	if err != nil {
		return err
	}
	return nil
}

// AuthGetPassword gets the password from a callback, for example from a secret manager.
func AuthGetPassword() error {
	env, err := GetNativeTestEnvironment()
	if err != nil {
		return err
	}
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{fmt.Sprintf("%s:%d", env.Host, env.Port)},
		Auth: clickhouse.Auth{
			Database: env.Database,
			Username: env.Username,
		},
		// Called for each new connection (Native) or for each request (HTTP).
		GetPassword: func(ctx context.Context) (string, error) {
			return env.Password, nil
		},
		// A pooled native connection does not authenticate again, so limit its lifetime.
		ConnMaxLifetime: 10 * time.Minute,
	})
	if err != nil {
		return err
	}
	defer conn.Close()
	return conn.Ping(context.Background())
}
