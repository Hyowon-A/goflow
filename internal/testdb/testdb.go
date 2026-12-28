// Package testdb gives each test package its own freshly migrated database, so
// packages never claim each other's rows or touch local development data.
package testdb

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"runtime"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const defaultURL = "postgres://goflow:goflow@localhost:5433/goflow?sslmode=disable"

// Open recreates goflow_test_<name> on the DATABASE_URL server and applies every
// migration. Callers skip their tests when it fails because PostgreSQL is down.
func Open(ctx context.Context, name string) (*pgxpool.Pool, error) {
	admin, err := pgx.Connect(ctx, baseURL())
	if err != nil {
		return nil, err
	}
	defer admin.Close(ctx)

	dbName := databaseName(name)
	quoted := pgx.Identifier{dbName}.Sanitize()
	for _, statement := range []string{
		"DROP DATABASE IF EXISTS " + quoted + " WITH (FORCE)",
		"CREATE DATABASE " + quoted,
	} {
		if _, err := admin.Exec(ctx, statement); err != nil {
			return nil, fmt.Errorf("recreate %s: %w", dbName, err)
		}
	}

	url, err := URL(name)
	if err != nil {
		return nil, err
	}
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, err
	}
	if err := migrate(ctx, pool); err != nil {
		pool.Close()
		return nil, err
	}
	return pool, nil
}

// URL is the connection string for the database Open creates for name.
func URL(name string) (string, error) {
	parsed, err := url.Parse(baseURL())
	if err != nil {
		return "", err
	}
	parsed.Path = "/" + databaseName(name)
	return parsed.String(), nil
}

func databaseName(name string) string { return "goflow_test_" + name }

func baseURL() string {
	if value := os.Getenv("DATABASE_URL"); value != "" {
		return value
	}
	return defaultURL
}

func migrate(ctx context.Context, pool *pgxpool.Pool) error {
	_, file, _, _ := runtime.Caller(0)
	paths, err := filepath.Glob(filepath.Join(filepath.Dir(file), "../../migrations/*.up.sql"))
	if err != nil {
		return err
	}
	if len(paths) == 0 {
		return fmt.Errorf("no migrations found")
	}
	for _, path := range paths {
		sql, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if _, err := pool.Exec(ctx, string(sql)); err != nil {
			return fmt.Errorf("apply %s: %w", filepath.Base(path), err)
		}
	}
	return nil
}
