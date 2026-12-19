package migrate

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/kumi-blocks/libs/kumi-store/go/postgres"
)

const maintenanceDatabase = "postgres"

// EnsureDatabase creates the database named in databaseURL when it is missing, connecting to the
// maintenance database with the same credentials. It backs the per-developer database of KUMI_ENV=local.
func EnsureDatabase(ctx context.Context, databaseURL string) (bool, error) {
	config, err := postgres.ParseConfig(databaseURL)
	if err != nil {
		return false, fmt.Errorf("parse database url: %w", err)
	}
	name := config.Database
	if name == "" || name == maintenanceDatabase {
		return false, errors.New("database url must name the database to create")
	}
	config.Database = maintenanceDatabase
	conn, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		return false, fmt.Errorf("connect maintenance database: %w", err)
	}
	defer func() { _ = conn.Close(ctx) }()
	var exists bool
	if err := conn.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)", name).Scan(&exists); err != nil {
		return false, fmt.Errorf("look up database %s: %w", name, err)
	}
	if exists {
		return false, nil
	}
	if _, err := conn.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
		return false, fmt.Errorf("create database %s: %w", name, err)
	}
	return true, nil
}
