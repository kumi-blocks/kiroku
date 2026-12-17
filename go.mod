module github.com/kumi-blocks/kiroku

go 1.27.0

toolchain go1.27.5

require (
	github.com/danielgtaylor/huma/v2 v2.41.0
	github.com/jackc/pgx/v5 v5.13.0
	github.com/kumi-blocks/libs/kumi-auth/go v0.1.0
	github.com/kumi-blocks/libs/kumi-core/go v0.1.0
	github.com/kumi-blocks/libs/kumi-events/go v0.1.0
	github.com/kumi-blocks/libs/kumi-keys/go v0.1.0
	github.com/kumi-blocks/libs/kumi-openapi/go v0.1.0
	github.com/kumi-blocks/libs/kumi-ratelimit/go v0.1.0
	github.com/kumi-blocks/libs/kumi-runtime/go v0.2.0
	github.com/kumi-blocks/libs/kumi-store/go v0.1.0
	github.com/kumi-blocks/libs/kumi-tenancy/go v0.1.0
	github.com/minio/minio-go/v7 v7.4.1
	github.com/pressly/goose/v3 v3.30.2
	github.com/twmb/franz-go v1.22.4
	github.com/twmb/franz-go/pkg/kadm v1.20.1
	go.opentelemetry.io/otel v1.48.0
	go.opentelemetry.io/otel/trace v1.48.0
)

require (
	github.com/caarlos0/env/v11 v11.4.2 // indirect
	github.com/cenkalti/backoff/v7 v7.0.3 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/dustin/go-humanize v1.1.0 // indirect
	github.com/exaring/otelpgx v0.14.0 // indirect
	github.com/felixge/httpsnoop v1.1.0 // indirect
	github.com/go-jose/go-jose/v4 v4.1.5 // indirect
	github.com/go-logr/logr v1.4.4 // indirect
	github.com/go-logr/stdr v1.2.2 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/grpc-ecosystem/grpc-gateway/v2 v2.34.0 // indirect
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.3 // indirect
	github.com/klauspost/compress v1.20.5 // indirect
	github.com/klauspost/cpuid/v2 v2.4.2 // indirect
	github.com/klauspost/crc32 v1.3.0 // indirect
	github.com/mfridman/interpolate v0.2.0 // indirect
	github.com/minio/crc64nvme v1.1.1 // indirect
	github.com/minio/md5-simd v1.1.2 // indirect
	github.com/philhofer/fwd v1.2.1 // indirect
	github.com/pierrec/lz4/v4 v4.1.34 // indirect
	github.com/rs/xid v1.6.0 // indirect
	github.com/tinylib/msgp v1.6.5 // indirect
	github.com/twmb/franz-go/pkg/kmsg v1.15.2 // indirect
	github.com/valkey-io/valkey-go v1.0.81 // indirect
	github.com/zeebo/xxh3 v1.1.0 // indirect
	go.opentelemetry.io/auto/sdk v1.2.2 // indirect
	go.opentelemetry.io/contrib/bridges/otelslog v0.21.1 // indirect
	go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp v0.73.0 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp v0.24.0 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp v1.48.0 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlptrace v1.48.0 // indirect
	go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp v1.48.0 // indirect
	go.opentelemetry.io/otel/log v1.48.0 // indirect
	go.opentelemetry.io/otel/metric v1.48.0 // indirect
	go.opentelemetry.io/otel/sdk v1.48.0 // indirect
	go.opentelemetry.io/otel/sdk/log v1.48.0 // indirect
	go.opentelemetry.io/otel/sdk/metric v1.48.0 // indirect
	go.opentelemetry.io/proto/otlp v1.11.0 // indirect
	go.opentelemetry.io/proto/slim/otlp v1.11.1 // indirect
	go.uber.org/multierr v1.11.0 // indirect
	go.yaml.in/yaml/v3 v3.0.6 // indirect
	golang.org/x/crypto v0.59.0 // indirect
	golang.org/x/net v0.63.0 // indirect
	golang.org/x/sync v0.25.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/text v0.44.0 // indirect
	google.golang.org/genproto/googleapis/api v0.0.0-20261202194610-22e8acf14972 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20261202194610-22e8acf14972 // indirect
	google.golang.org/grpc v1.86.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
	gopkg.in/ini.v1 v1.67.3 // indirect
)

replace github.com/kumi-blocks/libs/kumi-keys/go => ./../libs/kumi-keys/go

replace github.com/kumi-blocks/libs/kumi-auth/go => ./../libs/kumi-auth/go

replace github.com/kumi-blocks/libs/kumi-core/go => ./../libs/kumi-core/go

replace github.com/kumi-blocks/libs/kumi-events/go => ./../libs/kumi-events/go

replace github.com/kumi-blocks/libs/kumi-runtime/go => ./../libs/kumi-runtime/go

replace github.com/kumi-blocks/libs/kumi-store/go => ./../libs/kumi-store/go

replace github.com/kumi-blocks/libs/kumi-tenancy/go => ./../libs/kumi-tenancy/go

replace github.com/kumi-blocks/libs/kumi-testkit/go => ./../libs/kumi-testkit/go

replace github.com/kumi-blocks/libs/kumi-openapi/go => ./../libs/kumi-openapi/go

replace github.com/kumi-blocks/libs/kumi-ratelimit/go => ./../libs/kumi-ratelimit/go
