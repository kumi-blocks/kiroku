package httpapi

import (
	"bytes"
	"flag"
	"os"
	"slices"
	"testing"

	"github.com/kumi-blocks/libs/kumi-auth/go/auth"
	"github.com/kumi-blocks/libs/kumi-openapi/go/apierr"
	"github.com/kumi-blocks/libs/kumi-testkit/go/authtest"
	"go.yaml.in/yaml/v3"

	"github.com/kumi-blocks/kiroku/internal/errcodes"
)

const (
	committedSpec   = "../../../api/openapi/kiroku.v1.yaml"
	committedMatrix = "../../../api/openapi/kiroku.v1.access.csv"
)

var update = flag.Bool("update", false, "rewrite the committed OpenAPI document and the access matrix from the code")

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

func TestCommittedAccessMatrixIsWhatTheContractSays(t *testing.T) {
	policy, err := auth.NewRoutePolicyFromOpenAPI(exportTestSpec(t), SecurityScheme)
	if err != nil {
		t.Fatal(err)
	}
	if err = authtest.CheckMatrixFile(committedMatrix, policy, *update); err != nil {
		t.Fatal(err)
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

func readScopeBlock(t *testing.T) scopeBlock {
	t.Helper()
	var doc struct {
		Scopes struct {
			Module string `yaml:"module"`
			Scopes []struct {
				Name        string            `yaml:"name"`
				Description string            `yaml:"description"`
				Label       map[string]string `yaml:"label"`
				Marks       []string          `yaml:"marks"`
			} `yaml:"scopes"`
		} `yaml:"x-kumi-scopes"`
	}
	if err := yaml.Unmarshal(exportTestSpec(t), &doc); err != nil {
		t.Fatal(err)
	}
	block := scopeBlock{Module: doc.Scopes.Module}
	for _, s := range doc.Scopes.Scopes {
		block.Scopes = append(block.Scopes, scopeDeclaration{Name: s.Name, Description: s.Description,
			Label: pageLabel{EN: s.Label["en"], PT: s.Label["pt"]}, Marks: s.Marks})
	}
	return block
}

// TestScopeBlockDeclaresExactlyTheScopesTheRoutesRequire keeps the x-kumi-scopes block, the source of the catalog of
// Kagi, equal to what the routes enforce (ADR 32, 2.2).
func TestScopeBlockDeclaresExactlyTheScopesTheRoutesRequire(t *testing.T) {
	policy, err := auth.NewRoutePolicyFromOpenAPI(exportTestSpec(t), SecurityScheme)
	if err != nil {
		t.Fatal(err)
	}
	permissions := policy.ListPermissions()
	required := make([]string, 0, len(permissions))
	for _, permission := range permissions {
		required = append(required, string(permission))
	}
	slices.Sort(required)
	block := readScopeBlock(t)
	declared := make([]string, 0, len(block.Scopes))
	for _, scope := range block.Scopes {
		declared = append(declared, scope.Name)
	}
	slices.Sort(declared)
	if block.Module != "kiroku" || !slices.Equal(declared, slices.Compact(required)) {
		t.Errorf("x-kumi-scopes of %q declares %v, the routes require %v", block.Module, declared, required)
	}
}

func TestOnlyExportsAndSettingsAskForStepUp(t *testing.T) {
	stepUp := []string{scopeExportsWrite, scopeSettingsWrite}
	for _, scope := range readScopeBlock(t).Scopes {
		if scope.Description == "" || scope.Label.EN == "" || scope.Label.PT == "" {
			t.Errorf("%s needs a description and the en and pt labels", scope.Name)
		}
		want := []string(nil)
		if slices.Contains(stepUp, scope.Name) {
			want = []string{markStepUp}
		}
		if !slices.Equal(scope.Marks, want) {
			t.Errorf("%s: marks %v, want %v", scope.Name, scope.Marks, want)
		}
	}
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

func TestEveryCatalogCodeIsDeclaredByARoute(t *testing.T) {
	undocumented, err := apierr.FindUndocumented(exportTestSpec(t), append(errcodes.ListCatalog(), ListChain()...)...)
	if err != nil || len(undocumented) > 0 {
		t.Errorf("catalog codes no route declares: %v %v", undocumented, err)
	}
}
