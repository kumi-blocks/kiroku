//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-auth/go/revocation"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"github.com/kumi-blocks/libs/kumi-testkit/go"
	"github.com/kumi-blocks/libs/kumi-testkit/go/authtest"
	"github.com/kumi-blocks/libs/kumi-testkit/go/tenanttest"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/kumi-blocks/kiroku/internal/platform/bootstrap"
)

const guardCheck = "access-guard"

func reserveAddr(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	return listener.Addr().String()
}

// startReplica runs the API as the process does and answers the addresses of the API and of the probes.
func startReplica(t *testing.T, env map[string]string) (string, string) {
	t.Helper()
	httpAddr, adminAddr := reserveAddr(t), reserveAddr(t)
	t.Setenv("RUN_MODE", "api")
	t.Setenv("HTTP_ADDR", httpAddr)
	t.Setenv("ADMIN_ADDR", adminAddr)
	t.Setenv("OTEL_SDK_DISABLED", "true")
	t.Setenv("SHUTDOWN_DRAIN_DELAY", "0s")
	authtest.SetAuthEnv(t)
	for key, value := range env {
		t.Setenv(key, value)
	}
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() { stopped <- bootstrap.Run(ctx, "test") }()
	t.Cleanup(func() {
		cancel()
		if err := <-stopped; err != nil {
			t.Errorf("the replica stopped with an error: %v", err)
		}
	})
	return httpAddr, adminAddr
}

// readChecks answers what each readiness check says, nil while the probes do not answer.
func readChecks(adminAddr string) map[string]string {
	resp, err := http.Get("http://" + adminAddr + "/readyz")
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	var body struct {
		Checks map[string]string `json:"checks"`
	}
	if err = json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return nil
	}
	return body.Checks
}

func isReady(adminAddr string) bool {
	resp, err := http.Get("http://" + adminAddr + "/readyz")
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

// TestARevokedCallerIsRefusedAndAReplicaWaitsForTheRevocations: the replica takes no request before it reads the topic
// of Kagi's revocations, and then refuses the person and the app that the topic names.
func TestARevokedCallerIsRefusedAndAReplicaWaitsForTheRevocations(t *testing.T) {
	ctx := context.Background()
	topic := "kagi.access.v1." + ids.NewV7().String()
	solo := tenanttest.NewExtensionFixture("kiroku", 1)
	tenant, tenantsFile := solo.Tenants[0], filepath.Join(t.TempDir(), "tenants.json")
	if err := solo.WriteFile(tenantsFile); err != nil {
		t.Fatal(err)
	}
	httpAddr, adminAddr := startReplica(t, map[string]string{
		"DATABASE_URL": appURL, "DATABASE_SCHEMA": baseSchema, "KAFKA_BROKERS": strings.Join(broker.Seeds, ","),
		"TENANCY_FEED": "file", "TENANCY_FEED_FILE": tenantsFile, "AUTH_REVOCATION_TOPIC": topic,
	})
	testkit.WaitFor(t, "the database check to pass", func() bool { return readChecks(adminAddr)["postgres"] == "ok" })
	if isReady(adminAddr) || !strings.Contains(readChecks(adminAddr)[guardCheck], topic) {
		t.Fatalf("checks without the topic = %v, want the replica to wait for %s", readChecks(adminAddr), topic)
	}
	if err := broker.CreateTopics(ctx, topicPartitions, topic); err != nil {
		t.Fatal(err)
	}
	testkit.WaitFor(t, "the replica to read the topic", func() bool { return isReady(adminAddr) })

	person := authtest.Token{Subject: "person-revoked", ClientID: "console", AuthMethods: []string{"pwd"}}
	app := authtest.Token{Subject: "robot-revoked", ClientID: "robot-revoked"}
	other := authtest.Token{Subject: "person-other", ClientID: "console", AuthMethods: []string{"pwd"}}
	for _, token := range []authtest.Token{person, app, other} {
		if got := callReplica(t, httpAddr, tenant, token); got != http.StatusOK {
			t.Fatalf("%s before the revocation: status %d", token.Subject, got)
		}
	}
	publishRevocations(t, topic, revocation.Revocation{TenantID: tenant.ID, Subject: person.Subject, NotBefore: time.Now()},
		revocation.Revocation{TenantID: tenant.ID, ClientID: app.ClientID, NotBefore: time.Now()})
	for _, token := range []authtest.Token{person, app} {
		testkit.WaitFor(t, token.Subject+" to be refused", func() bool {
			return callReplica(t, httpAddr, tenant, token) == http.StatusUnauthorized
		})
	}
	if got := callReplica(t, httpAddr, tenant, other); got != http.StatusOK {
		t.Fatalf("another person: status %d", got)
	}
}

// callReplica reads with a token issued a minute ago and answers the status.
func callReplica(t *testing.T, httpAddr string, tenant tenancy.Tenant, token authtest.Token) int {
	t.Helper()
	token.TenantID, token.Scopes, token.IssuedAt = tenant.ID, []string{"kiroku:audit:read"}, time.Now().Add(-time.Minute)
	req, err := http.NewRequest(http.MethodGet, "http://"+httpAddr+"/kiroku/v1/entries", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+authtest.Default().SignToken(token))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	return resp.StatusCode
}

func publishRevocations(t *testing.T, topic string, revocations ...revocation.Revocation) {
	t.Helper()
	client, err := kgo.NewClient(kgo.SeedBrokers(broker.Seeds...))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	for _, revoked := range revocations {
		if err = client.ProduceSync(context.Background(), revocation.BuildRecord(topic, ids.NewV7(), revoked, revocation.EventType)).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
}
