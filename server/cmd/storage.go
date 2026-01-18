/*
Copyright 2024 The KCP Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package server

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/benbjohnson/litestream"
	"github.com/benbjohnson/litestream/s3"
	"github.com/k3s-io/kine/pkg/endpoint"
	_ "github.com/mattn/go-sqlite3"

	"github.com/kcp-dev/generic-controlplane/server/cmd/options"
	"k8s.io/klog/v2"
)

// Global handles for graceful shutdown
var (
	litestreamStore *litestream.Store
	kineConfig      endpoint.ETCDConfig
)

// startKineAndLitestream starts the embedded Kine + Litestream storage stack
func startKineAndLitestream(ctx context.Context, opts *options.CompletedOptions) error {
	if !opts.Kine.Enabled {
		return nil
	}

	klog.Info("Starting embedded Kine + Litestream storage backend")

	// Extract SQLite path from endpoint
	dbPath := extractSQLitePathFromEndpoint(opts.Kine.Endpoint)

	// Phase 1: Litestream restore (if S3 enabled and DB doesn't exist)
	if opts.Litestream.Enabled {
		klog.Info("Litestream enabled - checking for restore")
		if err := startLitestream(ctx, dbPath, &opts.Litestream); err != nil {
			return fmt.Errorf("failed to start Litestream: %w", err)
		}
	} else {
		// Ensure database directory exists
		if err := os.MkdirAll(filepath.Dir(dbPath), 0755); err != nil {
			return fmt.Errorf("failed to create database directory: %w", err)
		}

		// Enable WAL mode on SQLite database
		if err := enableWALMode(dbPath); err != nil {
			return fmt.Errorf("failed to enable WAL mode: %w", err)
		}
	}

	// Phase 2: Start embedded Kine server
	klog.Info("Starting embedded Kine server")
	if err := startEmbeddedKine(ctx, opts.Kine.Endpoint, opts.Kine.ListenAddress); err != nil {
		return fmt.Errorf("failed to start embedded Kine: %w", err)
	}

	klog.Info("Embedded Kine + Litestream storage backend started successfully")
	return nil
}

// startEmbeddedKine starts Kine as an embedded library
func startEmbeddedKine(ctx context.Context, sqliteEndpoint, listenAddress string) error {
	// Create endpoint configuration
	// Kine expects the full connection string
	cfg := endpoint.Config{
		Endpoint:       sqliteEndpoint,
		Listener:       listenAddress,
		NotifyInterval: 5 * time.Second, // Required to avoid panic in Watch progress reports
	}

	// Start Kine listener (starts etcd API server in background)
	klog.InfoS("Starting Kine etcd API server", "endpoint", sqliteEndpoint, "listener", listenAddress)
	etcdCfg, err := endpoint.Listen(ctx, cfg)
	if err != nil {
		return fmt.Errorf("failed to start Kine listener: %w", err)
	}

	// Store for graceful shutdown
	kineConfig = etcdCfg

	klog.InfoS("Embedded Kine server started", "endpoints", etcdCfg.Endpoints)
	return nil
}

// startLitestream starts Litestream replication using the Go library
func startLitestream(ctx context.Context, dbPath string, opts *options.LitestreamOptions) error {
	klog.InfoS("Initializing Litestream", "dbPath", dbPath, "replicaURL", opts.ReplicaURL)

	// Ensure database directory exists
	if err := os.MkdirAll(filepath.Dir(dbPath), 0755); err != nil {
		return fmt.Errorf("failed to create database directory: %w", err)
	}

	// Parse the replica URL to determine the backend type
	u, err := url.Parse(opts.ReplicaURL)
	if err != nil {
		return fmt.Errorf("invalid replica URL: %w", err)
	}

	// Only S3 is supported for now (can be extended to other backends)
	if u.Scheme != "s3" {
		return fmt.Errorf("unsupported replica scheme: %s (currently only s3:// is supported)", u.Scheme)
	}

	// Create S3 client
	s3Client := s3.NewReplicaClient()
	s3Client.Bucket = u.Host
	s3Client.Path = strings.TrimPrefix(u.Path, "/")

	// Configure credentials
	if opts.AccessKeyID != "" {
		s3Client.AccessKeyID = opts.AccessKeyID
	} else {
		s3Client.AccessKeyID = os.Getenv("AWS_ACCESS_KEY_ID")
	}

	if opts.SecretAccessKey != "" {
		s3Client.SecretAccessKey = opts.SecretAccessKey
	} else {
		s3Client.SecretAccessKey = os.Getenv("AWS_SECRET_ACCESS_KEY")
	}

	if opts.Region != "" {
		s3Client.Region = opts.Region
	} else if region := os.Getenv("AWS_REGION"); region != "" {
		s3Client.Region = region
	}

	if opts.Endpoint != "" {
		s3Client.Endpoint = opts.Endpoint
		// Use path-style URLs for custom S3 endpoints (MinIO, Versity, etc.)
		s3Client.ForcePathStyle = true
	} else if endpoint := os.Getenv("AWS_ENDPOINT_URL"); endpoint != "" {
		s3Client.Endpoint = endpoint
		// Use path-style URLs for custom S3 endpoints
		s3Client.ForcePathStyle = true
	}

	// Restore from S3 if local database doesn't exist
	if err := restoreIfNotExists(ctx, s3Client, dbPath); err != nil {
		return fmt.Errorf("failed to restore database: %w", err)
	}

	// Create Litestream DB wrapper
	db := litestream.NewDB(dbPath)

	// Create replica and attach to database
	replica := litestream.NewReplicaWithClient(db, s3Client)

	// Set the replica on the DB
	db.Replica = replica

	// Create compaction levels (required by Litestream)
	levels := litestream.CompactionLevels{
		{Level: 0},                             // No delay for level 0
		{Level: 1, Interval: 10 * time.Second}, // 10s delay for level 1
	}

	// Create store with the database
	store := litestream.NewStore([]*litestream.DB{db}, levels)

	// Open the store (starts replication)
	if err := store.Open(ctx); err != nil {
		return fmt.Errorf("failed to open Litestream store: %w", err)
	}

	// Store globally for graceful shutdown
	litestreamStore = store

	// Enable WAL mode on the actual SQLite database
	if err := enableWALMode(dbPath); err != nil {
		return fmt.Errorf("failed to enable WAL mode: %w", err)
	}

	klog.Info("Litestream replication started successfully")
	return nil
}

// restoreIfNotExists restores the database from S3 if it doesn't exist locally
func restoreIfNotExists(ctx context.Context, client *s3.ReplicaClient, dbPath string) error {
	// Check if database already exists
	if _, err := os.Stat(dbPath); err == nil {
		klog.Info("Local database found, skipping restore")
		return nil
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("failed to check database: %w", err)
	}

	klog.Info("Local database not found, attempting restore from S3...")

	// Initialize S3 client
	if err := client.Init(ctx); err != nil {
		return fmt.Errorf("failed to initialize S3 client: %w", err)
	}

	// Create replica for restore (not attached to any DB yet)
	replica := litestream.NewReplicaWithClient(nil, client)

	// Create restore options
	opt := litestream.NewRestoreOptions()
	opt.OutputPath = dbPath

	// Attempt restore
	if err := replica.Restore(ctx, opt); err != nil {
		// Check if it's just because there's no backup yet (OK for fresh deployments)
		if errors.Is(err, litestream.ErrTxNotAvailable) || errors.Is(err, litestream.ErrNoSnapshots) {
			klog.Info("No backup found in S3, will create new database (this is OK for new deployments)")
			return nil
		}
		return fmt.Errorf("restore failed: %w", err)
	}

	klog.Info("Database restored successfully from S3")
	return nil
}

// enableWALMode enables WAL mode on the SQLite database
func enableWALMode(dbPath string) error {
	// Only try to enable WAL if database already exists
	if _, err := os.Stat(dbPath); os.IsNotExist(err) {
		klog.InfoS("Database doesn't exist yet, WAL mode will be enabled on first write", "dbPath", dbPath)
		return nil
	}

	db, err := sql.Open("sqlite3", dbPath)
	if err != nil {
		return fmt.Errorf("failed to open database: %w", err)
	}
	defer db.Close()

	// Enable WAL mode (required for Litestream)
	if _, err := db.Exec("PRAGMA journal_mode = wal"); err != nil {
		return fmt.Errorf("failed to enable WAL mode: %w", err)
	}

	// Set busy timeout to avoid "database is locked" errors
	if _, err := db.Exec("PRAGMA busy_timeout = 5000"); err != nil {
		return fmt.Errorf("failed to set busy_timeout: %w", err)
	}

	klog.InfoS("WAL mode enabled on SQLite database", "dbPath", dbPath)
	return nil
}

// extractSQLitePathFromEndpoint extracts the file path from a SQLite endpoint
func extractSQLitePathFromEndpoint(endpoint string) string {
	// Parse "sqlite:///var/lib/milo/state.db" → "/var/lib/milo/state.db"
	if path, found := strings.CutPrefix(endpoint, "sqlite://"); found {
		return path
	}
	return endpoint
}

// shutdownStorage performs graceful shutdown of storage components
func shutdownStorage(ctx context.Context) error {
	klog.Info("Initiating graceful storage shutdown")

	// Shutdown Litestream first (flush to S3)
	if litestreamStore != nil {
		klog.Info("Closing Litestream store")

		// Close will:
		// 1. Stop monitoring for changes
		// 2. Checkpoint WAL
		// 3. Sync final state to replica
		// 4. Close connections
		if err := litestreamStore.Close(ctx); err != nil {
			klog.ErrorS(err, "Error during Litestream shutdown")
			// Continue to shutdown Kine even if Litestream fails
		} else {
			klog.Info("Litestream closed successfully")
		}
	}

	// Shutdown Kine
	// Note: Kine's ETCDConfig doesn't have an explicit close method
	// Context cancellation will trigger shutdown
	klog.Info("Kine backend shutdown via context cancellation")

	klog.Info("Storage shutdown completed")
	return nil
}
