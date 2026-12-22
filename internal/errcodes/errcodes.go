package errcodes

import "github.com/kumi-blocks/libs/kumi-core/go/errs"

var (
	InvalidSettings    = errs.Define("KIROKU-0001", "invalid_settings", 422, 3, "Invalid settings")
	ExportNotReady     = errs.Define("KIROKU-0002", "export_not_ready", 409, 9, "Export not ready")
	ExportExpired      = errs.Define("KIROKU-0003", "export_expired", 410, 11, "Export expired")
	ExportsUnavailable = errs.Define("KIROKU-0004", "exports_unavailable", 409, 9, "Exports unavailable")
)

// ListCatalog is every code the service answers besides the chain ones; the contract test fails when a route
// declares none of them.
func ListCatalog() []errs.Definition {
	return []errs.Definition{
		InvalidSettings, ExportNotReady, ExportExpired, ExportsUnavailable,
		errs.NotFound, errs.InvalidCursor, errs.ExtensionDisabled,
	}
}
