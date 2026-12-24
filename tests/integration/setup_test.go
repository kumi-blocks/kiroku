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

	"github.com/kumi-blocks/libs/kumi-events/go/actorfact"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"github.com/kumi-blocks/libs/kumi-testkit/go"
	"github.com/kumi-blocks/libs/kumi-testkit/go/kafkatest"
	"github.com/kumi-blocks/libs/kumi-testkit/go/miniotest"
	"github.com/kumi-blocks/libs/kumi-testkit/go/pgtest"
	"github.com/kumi-blocks/libs/kumi-testkit/go/tenanttest"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/kumi-blocks/kiroku/internal/audit/eventsapi"
	"github.com/kumi-blocks/kiroku/internal/platform/migrate"
	"github.com/kumi-blocks/kiroku/migrations"
)

const (
	archiveBucket   = "kiroku-archive"
	exportsBucket   = "kiroku-exports"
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
	minioServer    *miniotest.Server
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
			err = errors.Join(broker.CreateTopics(ctx, topicPartitions, append(factTopics, eventsapi.AccessTopic)...), createDirectoryTopic(ctx))
		}
		brokerStarted <- err
	}()
	minioStarted := make(chan error, 1)
	go func() {
		var err error
		minioServer, err = startMinio(ctx, teardown)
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
	tenants = tenanttest.NewExtensionFixture("kiroku", 0)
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

// createDirectoryTopic creates kagi.actor.v1 with the settings of its contract, which the broker must accept.
func createDirectoryTopic(ctx context.Context) error {
	client, err := kgo.NewClient(kgo.SeedBrokers(broker.Seeds...))
	if err != nil {
		return err
	}
	defer client.Close()
	settings := map[string]*string{}
	for name, value := range actorfact.BuildTopicSettings() {
		settings[name] = &value
	}
	topic := actorfact.BuildTopicConfig("kagi")
	resp, err := kadm.NewClient(client).CreateTopic(ctx, int32(topic.Partitions), 1, settings, topic.Name)
	return errors.Join(err, resp.Err)
}

// migrateBase migrates Kiroku's schema under base, as migrate up does.
func migrateBase(ctx context.Context, base string) error {
	return migrateAs(ctx, adminURL, base)
}

func migrateAs(ctx context.Context, ownerURL, base string) error {
	migrator, err := newMigrator(ownerURL, pgtest.AppRole, jobsUser, base)
	if err != nil {
		return err
	}
	return migrator.Up(ctx)
}

func newMigrator(ownerURL, appRole, jobsRole, base string) (*migrate.Migrator, error) {
	return migrate.New(slog.New(slog.DiscardHandler), migrate.Options{
		DatabaseURL: ownerURL,
		AppRole:     appRole,
		JobsRole:    jobsRole,
		Source:      migrations.FS,
		BaseSchema:  base,
	})
}

func buildJobsURL(appURL string) (string, error) { return buildURLOf(appURL, jobsUser, jobsPassword) }

func buildURLOf(databaseURL, user, password string) (string, error) {
	parsed, err := url.Parse(databaseURL)
	if err != nil {
		return "", err
	}
	parsed.User = url.UserPassword(user, password)
	return parsed.String(), nil
}

// newTenant registers a new active tenant with the trail on: every tenant shares the schema.
func newTenant() tenancy.Tenant {
	return tenants.AddTenant(tenanttest.NewTenant())
}

// startMinio runs MinIO with the archive bucket under object lock, which only a new bucket can get, and the exports
// bucket without it (ADR 33 decision 2).
func startMinio(ctx context.Context, teardown *testkit.Teardown) (*miniotest.Server, error) {
	server, err := miniotest.Start(ctx)
	if server != nil {
		teardown.Add(server.Terminate)
	}
	if err != nil {
		return nil, err
	}
	if err = server.CreateBucket(ctx, archiveBucket, true); err != nil {
		return nil, err
	}
	if err = server.CreateBucket(ctx, exportsBucket, false); err != nil {
		return nil, fmt.Errorf("create bucket: %w", err)
	}
	return server, nil
}

// newMinioClient talks to MinIO without the storage port, to try what the port never offers.
func newMinioClient() (*minio.Client, error) {
	return minio.New(minioServer.Endpoint, &minio.Options{Creds: credentials.NewStaticV4(miniotest.AccessKey, miniotest.SecretKey, "")})
}
