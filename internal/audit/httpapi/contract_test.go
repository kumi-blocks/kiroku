package httpapi

import (
	"bytes"
	"flag"
	"os"
	"slices"
	"testing"

	"github.com/kumi-blocks/libs/kumi-auth/go/auth"
	"github.com/kumi-blocks/libs/kumi-openapi/go/apierr"
	"go.yaml.in/yaml/v3"

	"github.com/kumi-blocks/kiroku/internal/errcodes"
)

const committedSpec = "../../../api/openapi/kiroku.v1.yaml"

var update = flag.Bool("update", false, "rewrite the committed OpenAPI document from the code")

func exportTestSpec(t *testing.T) []byte {
	t.Helper()
	spec, err := ExportSpec()
	if err != nil {
		t.Fatal(err)
	}
	return spec
}

func TestCommittedSpecIsWhatTheCodeServes(t *testing.T) {
	spec := exportTestSpec(t)
	if *update {
		if err := os.WriteFile(committedSpec, spec, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	committed, err := os.ReadFile(committedSpec)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(spec, committed) {
		t.Fatalf("%s is out of date: run go test ./internal/audit/httpapi -run TestCommittedSpec -update and commit", committedSpec)
	}
	if again := exportTestSpec(t); !bytes.Equal(spec, again) {
		t.Fatal("the export is not deterministic")
	}
}

func TestRoutePolicyComesFromTheGeneratedSpec(t *testing.T) {
	policy, err := auth.NewRoutePolicyFromOpenAPI(exportTestSpec(t), SecurityScheme)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"GET /kiroku/v1/checkpoints",
		"GET /kiroku/v1/checkpoints/keys",
		"GET /kiroku/v1/entries",
		"GET /kiroku/v1/entries/{entry_id}",
		"GET /kiroku/v1/entries/{entry_id}/verify",
		"GET /kiroku/v1/exports/{export_id}",
		"GET /kiroku/v1/exports/{export_id}/content",
		"GET /kiroku/v1/settings",
		"POST /kiroku/v1/exports",
		"POST /kiroku/v1/verify",
		"PUT /kiroku/v1/settings",
	}
	patterns := policy.ListPatterns()
	slices.Sort(patterns)
	if !slices.Equal(patterns, want) {
		t.Errorf("patterns = %v", patterns)
	}
	permissions := policy.ListPermissions()
	slices.Sort(permissions)
	wantPermissions := []auth.Permission{"kiroku:audit:read", "kiroku:audit:verify", "kiroku:exports:write", "kiroku:settings:write"}
	if !slices.Equal(slices.Compact(permissions), wantPermissions) {
		t.Errorf("permissions = %v", permissions)
	}
}

type specOperation struct {
	Surface string   `yaml:"x-kumi-surface"`
	Audit   string   `yaml:"x-kumi-audit"`
	Codes   []string `yaml:"x-kumi-error-codes"`
}

func readOperations(t *testing.T) map[string]specOperation {
	t.Helper()
	var doc struct {
		Paths map[string]map[string]specOperation `yaml:"paths"`
	}
	if err := yaml.Unmarshal(exportTestSpec(t), &doc); err != nil {
		t.Fatal(err)
	}
	out := map[string]specOperation{}
	for path, item := range doc.Paths {
		for method, op := range item {
			out[method+" "+path] = op
		}
	}
	return out
}

func TestContractSurfacesFollowTheMethod(t *testing.T) {
	for key, op := range readOperations(t) {
		want := surfaceWrite
		if key[:4] == "get " {
			want = surfaceQuery
		}
		if op.Surface != want {
			t.Errorf("%s: x-kumi-surface %q, want %q", key, op.Surface, want)
		}
	}
}

func TestReadsOfTheTrailAreSensitive(t *testing.T) {
	sensitive := []string{
		"get /kiroku/v1/entries", "get /kiroku/v1/entries/{entry_id}", "get /kiroku/v1/entries/{entry_id}/verify",
		"get /kiroku/v1/exports/{export_id}/content",
	}
	for key, op := range readOperations(t) {
		want := ""
		if slices.Contains(sensitive, key) {
			want = auth.AuditSensitive
		}
		if op.Audit != want {
			t.Errorf("%s: x-kumi-audit %q, want %q", key, op.Audit, want)
		}
	}
}

func TestRoutePolicyKeepsTheAuditClass(t *testing.T) {
	policy, err := auth.NewRoutePolicyFromOpenAPI(exportTestSpec(t), SecurityScheme)
	if err != nil {
		t.Fatal(err)
	}
	route, ok := policy.ReadRoute("GET /kiroku/v1/entries")
	if !ok || !route.Sensitive || route.OperationID != "listEntries" {
		t.Errorf("route = %+v, %v", route, ok)
	}
}

func TestEveryCatalogCodeIsDeclaredByARoute(t *testing.T) {
	undocumented, err := apierr.FindUndocumented(exportTestSpec(t), append(errcodes.ListCatalog(), ListChain()...)...)
	if err != nil || len(undocumented) > 0 {
		t.Errorf("catalog codes no route declares: %v %v", undocumented, err)
	}
}
