package httpkit

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/danielgtaylor/huma/v2/adapters/humago"
	"github.com/kumi-blocks/libs/kumi-auth/go/auth"
	"github.com/kumi-blocks/libs/kumi-core/go/errs"
	"github.com/kumi-blocks/libs/kumi-openapi/go/apidocs"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"go.opentelemetry.io/otel/trace"
)

type DocsMode string

const (
	DocsProtected DocsMode = "protected"
	DocsPublic    DocsMode = "public"
	DocsOff       DocsMode = "off"
)

func ParseDocsMode(s string) (DocsMode, error) {
	switch m := DocsMode(s); m {
	case DocsProtected, DocsPublic, DocsOff:
		return m, nil
	default:
		return "", fmt.Errorf("API_DOCS_MODE is %q, want protected, public or off", s)
	}
}

type RouterConfig struct {
	// Spec is the document ExportSpec generates: the route policy and the docs page come from it.
	Spec []byte
	// Register puts the huma operations on the mux it is given.
	Register  func(mux humago.Mux)
	Prefix    string
	Scheme    string
	Title     string
	Verifier  *auth.Verifier
	Resolver  tenancy.Resolver
	RateLimit func(http.Handler) http.Handler
	// AccessRecorder takes every authenticated request to the audit trail decision (ADR 23); nil records nothing.
	AccessRecorder auth.AccessRecorder
	DocsMode       DocsMode
	Logger         *slog.Logger
}

// authMux puts kumi-auth in front of every route huma registers. It wraps the handler of each pattern, so the
// middleware sees r.Pattern, the key of the route policy.
type authMux struct {
	*http.ServeMux
	authenticate func(http.Handler) http.Handler
}

func (m authMux) HandleFunc(pattern string, handler func(http.ResponseWriter, *http.Request)) {
	m.Handle(pattern, m.authenticate(http.HandlerFunc(handler)))
}

// NewRouter answers the operations of the spec behind kumi-auth (token, scope from the spec, tenant, rate limit),
// the docs page under <prefix>/docs and a 404 problem for any other path; under the prefix the 404 asks for a token
// first, so the routes cannot be listed without one. It returns the ServeMux itself, which an apierr.Recorder wraps.
func NewRouter(cfg RouterConfig) (*http.ServeMux, error) {
	if cfg.Register == nil || len(cfg.Spec) == 0 || cfg.Prefix == "" {
		return nil, errors.New("httpkit: the router needs the spec, the registration and the prefix")
	}
	policy, err := auth.NewRoutePolicyFromOpenAPI(cfg.Spec, cfg.Scheme)
	if err != nil {
		return nil, err
	}
	if err = policy.AddOpenRoutes(cfg.listOpenRoutes()); err != nil {
		return nil, err
	}
	var opts []auth.MiddlewareOption
	if cfg.RateLimit != nil {
		opts = append(opts, auth.WithRateLimit(cfg.RateLimit))
	}
	if cfg.AccessRecorder != nil {
		opts = append(opts, auth.WithAccessAudit(cfg.AccessRecorder))
	}
	mux := http.NewServeMux()
	cfg.Register(authMux{ServeMux: mux, authenticate: auth.NewMiddleware(cfg.Verifier, policy, cfg.Resolver, cfg.Logger, opts...)})
	if err = mountDocs(mux, cfg); err != nil {
		return nil, err
	}
	notFound := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		WriteError(w, r, cfg.Logger, errs.Newf(errs.NotFound, "route %s %s does not exist", r.Method, r.URL.Path))
	})
	mux.Handle(cfg.Prefix+"/", requireToken(cfg.Verifier, cfg.Logger, notFound))
	mux.Handle("/", notFound)
	return mux, nil
}

// listOpenRoutes are the routes out of the contract, which NewRouter mounts itself.
func (c RouterConfig) listOpenRoutes() map[string]auth.OpenRoute {
	routes := map[string]auth.OpenRoute{}
	docsPattern := "GET " + c.Prefix + "/docs/"
	switch c.DocsMode {
	case DocsPublic:
		routes[docsPattern] = auth.OpenRoute{Class: auth.OpenPublic, Reason: "The public contract, where API_DOCS_MODE opens it."}
	case DocsProtected:
		routes[docsPattern] = auth.OpenRoute{Class: auth.OpenToken, Reason: "The public contract, to who has a token."}
	}
	return routes
}

func mountDocs(mux *http.ServeMux, cfg RouterConfig) error {
	if cfg.DocsMode == DocsOff {
		return nil
	}
	docs, err := apidocs.NewHandler(cfg.Spec, apidocs.WithTitle(cfg.Title))
	if err != nil {
		return err
	}
	var served http.Handler = docs
	if cfg.DocsMode != DocsPublic {
		served = requireToken(cfg.Verifier, cfg.Logger, docs)
	}
	return apidocs.Mount(mux, cfg.Prefix+"/docs", served)
}

// requireToken asks only for a valid access token: the docs page and the unknown routes have no scope in the policy.
func requireToken(verifier *auth.Verifier, logger *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := verifier.VerifyAuthorization(r.Context(), r.Header.Get("Authorization")); err != nil {
			if _, ok := errs.As(err); !ok {
				err = errs.Wrap(errs.Unauthenticated, err, "")
			}
			w.Header().Set("WWW-Authenticate", `Bearer error="invalid_token"`)
			WriteError(w, r, logger, err)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func WriteError(w http.ResponseWriter, r *http.Request, logger *slog.Logger, err error) {
	traceID := ""
	if sc := trace.SpanContextFromContext(r.Context()); sc.HasTraceID() {
		traceID = sc.TraceID().String()
	}
	if werr := errs.WriteProblem(w, errs.ToProblem(err, r.URL.Path, traceID)); werr != nil {
		logger.WarnContext(r.Context(), "write problem response failed", "error", werr)
	}
}
