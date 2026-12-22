package httpapi

import "github.com/kumi-blocks/libs/kumi-auth/go/auth"

const (
	scopesKey  = "x-kumi-scopes"
	markStepUp = "step_up"
)

// pageLabel names the console page a scope serves, in both languages of the profile editor (ADR 32, 2.1).
type pageLabel struct {
	EN string `json:"en"`
	PT string `json:"pt"`
}

// customerCallers act on the tenant of their token only. An operator is a person there, in its own tenant (ADR 42).
var customerCallers = []auth.Caller{auth.CallerPerson, auth.CallerApp}

// scopeDeclaration is one scope of the contract. Kagi builds its catalog from it (ADR 32, 2.2) and gives the scope only to
// Callers; kumi-auth refuses everybody else on its routes (ADR 42).
type scopeDeclaration struct {
	Name        string        `json:"name"`
	Description string        `json:"description"`
	Label       pageLabel     `json:"label"`
	Callers     []auth.Caller `json:"callers"`
	Tenant      auth.Reach    `json:"tenant"`
	Marks       []string      `json:"marks,omitempty"`
}

// scopeBlock is the x-kumi-scopes extension at the root of the contract.
type scopeBlock struct {
	Module string             `json:"module"`
	Scopes []scopeDeclaration `json:"scopes"`
}

var (
	pageTrail     = pageLabel{EN: "Trail", PT: "Trilha"}
	pageIntegrity = pageLabel{EN: "Verification", PT: "Verificação"}
	pageExports   = pageLabel{EN: "Exports", PT: "Exportações"}
	pageSettings  = pageLabel{EN: "Audit settings", PT: "Configurações da trilha"}
)

// declaredScopes puts exports and settings under step-up and inside the tenant-admin: the change of settings is an
// entry of the trail and the retention has floors no scope lowers (ADR 32, 2.4).
var declaredScopes = scopeBlock{Module: "kiroku", Scopes: []scopeDeclaration{
	{Name: scopeAuditRead, Description: "Read the entries of the trail, the exports and the audit settings", Label: pageTrail, Callers: customerCallers, Tenant: auth.ReachOwn},
	{Name: scopeAuditVerify, Description: "Verify entries and chains and read the signed checkpoints and their keys", Label: pageIntegrity, Callers: customerCallers, Tenant: auth.ReachOwn},
	{Name: scopeExportsWrite, Description: "Export the entries a filter selects", Label: pageExports, Callers: customerCallers, Tenant: auth.ReachOwn, Marks: []string{markStepUp}},
	{Name: scopeSettingsWrite, Description: "Change the audit settings of the tenant", Label: pageSettings, Callers: customerCallers, Tenant: auth.ReachOwn, Marks: []string{markStepUp}},
}}
