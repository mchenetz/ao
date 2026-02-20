package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strconv"

	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		log.Fatal("DATABASE_URL is required")
	}
	migrationDir := os.Getenv("MIGRATIONS_DIR")
	if migrationDir == "" {
		migrationDir = "db/migrations"
	}
	dryRun := os.Getenv("MIGRATE_DRY_RUN") == "1" || os.Getenv("MIGRATE_DRY_RUN") == "true"
	lockID := int64(9274101)
	if raw := os.Getenv("MIGRATE_LOCK_ID"); raw != "" {
		if parsed, err := strconv.ParseInt(raw, 10, 64); err == nil {
			lockID = parsed
		}
	}

	pool, err := pgxpool.New(context.Background(), databaseURL)
	if err != nil {
		log.Fatalf("connect postgres: %v", err)
	}
	defer pool.Close()

	var locked bool
	if err := pool.QueryRow(context.Background(), `SELECT pg_try_advisory_lock($1)`, lockID).Scan(&locked); err != nil {
		log.Fatalf("acquire migration lock: %v", err)
	}
	if !locked {
		log.Fatal("another migration process holds the lock")
	}
	defer func() {
		_, _ = pool.Exec(context.Background(), `SELECT pg_advisory_unlock($1)`, lockID)
	}()

	if _, err := pool.Exec(context.Background(), `
CREATE TABLE IF NOT EXISTS schema_migrations (
  version TEXT PRIMARY KEY,
  checksum TEXT NOT NULL,
  applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);`); err != nil {
		log.Fatalf("ensure schema_migrations: %v", err)
	}

	entries, err := os.ReadDir(migrationDir)
	if err != nil {
		log.Fatalf("read migrations: %v", err)
	}
	files := make([]string, 0)
	for _, e := range entries {
		if e.IsDir() || filepath.Ext(e.Name()) != ".sql" {
			continue
		}
		files = append(files, filepath.Join(migrationDir, e.Name()))
	}
	sort.Strings(files)

	for _, file := range files {
		content, err := os.ReadFile(file)
		if err != nil {
			log.Fatalf("read %s: %v", file, err)
		}
		version := filepath.Base(file)
		sum := sha256.Sum256(content)
		checksum := hex.EncodeToString(sum[:])

		var existing string
		err = pool.QueryRow(context.Background(), `SELECT checksum FROM schema_migrations WHERE version=$1`, version).Scan(&existing)
		if err == nil {
			if existing != checksum {
				log.Fatalf("checksum mismatch for %s", version)
			}
			fmt.Printf("skipped %s (already applied)\n", file)
			continue
		}
		if dryRun {
			fmt.Printf("would apply %s\n", file)
			continue
		}

		tx, err := pool.Begin(context.Background())
		if err != nil {
			log.Fatalf("begin tx: %v", err)
		}
		if _, err := tx.Exec(context.Background(), string(content)); err != nil {
			tx.Rollback(context.Background())
			log.Fatalf("apply %s: %v", file, err)
		}
		if _, err := tx.Exec(context.Background(), `INSERT INTO schema_migrations (version, checksum) VALUES ($1,$2)`, version, checksum); err != nil {
			tx.Rollback(context.Background())
			log.Fatalf("record %s: %v", file, err)
		}
		if err := tx.Commit(context.Background()); err != nil {
			log.Fatalf("commit %s: %v", file, err)
		}
		fmt.Printf("applied %s\n", file)
	}
}
