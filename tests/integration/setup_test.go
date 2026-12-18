//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"testing"

	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"github.com/kumi-blocks/libs/kumi-testkit/go"
	"github.com/kumi-blocks/libs/kumi-testkit/go/kafkatest"
	"github.com/kumi-blocks/libs/kumi-testkit/go/pgtest"
	"github.com/kumi-blocks/libs/kumi-testkit/go/tenanttest"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/kumi-blocks/kiroku/internal/audit/adapters/objectstore"
	"github.com/kumi-blocks/kiroku/internal/audit/eventsapi"
	"github.com/kumi-blocks/kiroku/internal/platform/migrate"
	"github.com/kumi-blocks/kiroku/migrations"
)

const (
	// minioImage is the last MinIO server build still published without a registry login.
	minioImage      = "bitnamilegacy/minio:2025.7.23"
	minioUser       = "kiroku-test"
	minioPassword   = "kiroku-test-secret"
	archiveBucket   = "kiroku-archive"
	topicPartitions = 3
	baseSchema      = "kiroku"
	jobsUser        = "kiroku_jobs"
	jobsPassword    = "kiroku_jobs"
)

var (
	postgresServer *pgtest.Server
	broker         *kafkatest.Broker
	appURL         string
	jobsURL        string
	adminURL       string
	objectsCfg     objectstore.Config
	tenants        *tenanttest.Fixture
	factTopics     = []string{"kura.holder.v1", "kura.transaction.v1", "kagi.audit.v1", "kanri.audit.v1"}
)

func TestMain(m *testing.M) {
	os.Exit(testkit.Run(m, setUp))
}

func setUp(ctx context.Context, teardown *testkit.Teardown) error {
	brokerStarted := make(chan error, 1)
	go func() {
		var err error
		broker, err = kafkatest.Start(ctx)
		if err == nil {
			err = broker.CreateTopics(ctx, topicPartitions, append(factTopics, eventsapi.AccessTopic)...)
		}
		brokerStarted <- err
	}()
	minioStarted := make(chan error, 1)
	go func() {
		var err error
		objectsCfg, err = startMinio(ctx, teardown)
		minioStarted <- err
	}()
	var err error
	postgresServer, err = pgtest.Start(ctx)
	if postgresServer != nil {
		teardown.Add(postgresServer.Terminate)
	}
	brokerErr, minioErr := <-brokerStarted, <-minioStarted
	if broker != nil {
		teardown.Add(broker.Terminate)
	}
	if err = errors.Join(err, brokerErr, minioErr); err != nil {
		return err
	}
	if err = postgresServer.Exec(ctx, "CREATE ROLE "+jobsUser+" LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD '"+jobsPassword+"'"); err != nil {
		return err
	}
	tenants = tenanttest.NewFixture("kiroku", 0)
	db, err := postgresServer.CreateDatabase(ctx, "kiroku")
	if err != nil {
		return err
	}
	appURL, adminURL = db.AppURL, db.AdminURL
	if jobsURL, err = buildJobsURL(db.AppURL); err != nil {
		return err
	}
	return migrateBase(ctx, baseSchema)
}

// migrateBase migrates the product's schema under base, as migrate up does.
func migrateBase(ctx context.Context, base string) error {
	migrator, err := newMigrator(pgtest.AppRole, jobsUser, base)
	if err != nil {
		return err
	}
	return migrator.Up(ctx)
}

func newMigrator(appRole, jobsRole, base string) (*migrate.Migrator, error) {
	return migrate.New(slog.New(slog.DiscardHandler), migrate.Options{
		DatabaseURL: adminURL,
		AppRole:     appRole,
		JobsRole:    jobsRole,
		Source:      migrations.FS,
		BaseSchema:  base,
	})
}

func buildJobsURL(appURL string) (string, error) {
	parsed, err := url.Parse(appURL)
	if err != nil {
		return "", err
	}
	parsed.User = url.UserPassword(jobsUser, jobsPassword)
	return parsed.String(), nil
}

// newTenant registers a new active tenant with kiroku: every tenant shares the product's schema.
func newTenant() tenancy.Tenant {
	return tenants.AddTenant(tenanttest.NewTenant())
}

// startMinio runs MinIO and creates the archive bucket with object lock, which only a new bucket can get.
func startMinio(ctx context.Context, teardown *testkit.Teardown) (objectstore.Config, error) {
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        minioImage,
			ExposedPorts: []string{"9000/tcp"},
			Env:          map[string]string{"MINIO_ROOT_USER": minioUser, "MINIO_ROOT_PASSWORD": minioPassword},
			WaitingFor:   wait.ForHTTP("/minio/health/live").WithPort("9000/tcp"),
		},
		Started: true,
	})
	if container != nil {
		teardown.Add(func() { _ = testcontainers.TerminateContainer(container) })
	}
	if err != nil {
		return objectstore.Config{}, fmt.Errorf("start minio: %w", err)
	}
	endpoint, err := container.PortEndpoint(ctx, "9000/tcp", "")
	if err != nil {
		return objectstore.Config{}, err
	}
	cfg := objectstore.Config{Endpoint: endpoint, Bucket: archiveBucket, AccessKey: minioUser, SecretKey: minioPassword}
	client, err := newMinioClient(cfg)
	if err != nil {
		return objectstore.Config{}, err
	}
	if err = client.MakeBucket(ctx, archiveBucket, minio.MakeBucketOptions{ObjectLocking: true}); err != nil {
		return objectstore.Config{}, fmt.Errorf("create bucket: %w", err)
	}
	return cfg, nil
}

func newMinioClient(cfg objectstore.Config) (*minio.Client, error) {
	return minio.New(cfg.Endpoint, &minio.Options{Creds: credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""), Secure: cfg.Secure})
}
