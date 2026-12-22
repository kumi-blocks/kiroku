package bootstrap

import (
	"fmt"
	"log/slog"
	"net/http"

	"github.com/danielgtaylor/huma/v2/adapters/humago"
	"github.com/kumi-blocks/libs/kumi-auth/go/auth"
	"github.com/kumi-blocks/libs/kumi-ratelimit/go/ratelimit"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/kiroku/internal/audit/adapters/tenants"
	"github.com/kumi-blocks/kiroku/internal/audit/httpapi"
	"github.com/kumi-blocks/kiroku/internal/platform/httpkit"
)

const (
	rateLimitBucket = tenants.Extension
	apiTitle        = "Kumi Audit API"
)

type APIRouterConfig struct {
	Routes         *httpapi.AuditRoutes
	Verifier       *auth.Verifier
	Resolver       tenancy.Resolver
	RateLimit      func(http.Handler) http.Handler
	AccessRecorder auth.AccessRecorder
	DocsMode       httpkit.DocsMode
	Logger         *slog.Logger
}

// NewAPIRouter serves the operations of the generated spec: the route policy, the docs page and the routes all come
// from httpapi.ExportSpec, so none of them can disagree with the published contract.
func NewAPIRouter(cfg APIRouterConfig) (*http.ServeMux, error) {
	spec, err := httpapi.ExportSpec()
	if err != nil {
		return nil, fmt.Errorf("export the OpenAPI document: %w", err)
	}
	return httpkit.NewRouter(httpkit.RouterConfig{
		Spec:           spec,
		Register:       func(mux humago.Mux) { httpapi.NewAPI(mux, cfg.Routes) },
		Prefix:         httpapi.RoutePrefix,
		Scheme:         httpapi.SecurityScheme,
		Title:          apiTitle,
		Verifier:       cfg.Verifier,
		Resolver:       cfg.Resolver,
		RateLimit:      cfg.RateLimit,
		AccessRecorder: cfg.AccessRecorder,
		DocsMode:       cfg.DocsMode,
		Logger:         cfg.Logger,
	})
}

// NewRateLimit is step 4 of the request chain (ADR 02): one bucket per tid:kiroku, with the rate of the
// tenant's contract, or RATELIMIT_DEFAULT_* when the contract sets none. Without both nothing is limited (ADR 12).
func NewRateLimit(cfg ratelimit.Config, logger *slog.Logger) (func(http.Handler) http.Handler, func(), error) {
	if cfg.Product == "" {
		cfg.Product = rateLimitBucket
	}
	limiter, closeLimiter, err := ratelimit.NewLimiterFromConfig(cfg)
	if err != nil {
		return nil, nil, err
	}
	logger.Info("rate limiting requests", "backend", string(cfg.Backend), "default_rps", cfg.DefaultRPS, "default_burst", cfg.DefaultBurst)
	return ratelimit.NewMiddleware(limiter, cfg.Product, ratelimit.NewContractPolicy(cfg.DefaultPolicy()), logger), closeLimiter, nil
}
