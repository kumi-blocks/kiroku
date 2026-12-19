# syntax=docker/dockerfile:1
# The cd passes GO_VERSION from go.mod; GOTOOLCHAIN=local fails the build when the two differ instead of downloading.
ARG GO_VERSION=1.27.5
FROM --platform=$BUILDPLATFORM golang:${GO_VERSION}-alpine AS build
WORKDIR /src
ENV GOTOOLCHAIN=local CGO_ENABLED=0 GOFLAGS=-trimpath GOWORK=off
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
ARG TARGETOS TARGETARCH VERSION=dev GO_TAGS=""
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    GOOS=$TARGETOS GOARCH=$TARGETARCH go build -tags "${GO_TAGS}" -ldflags "-s -w -X main.version=${VERSION}" -o /out/platform-kiroku ./cmd/platform-kiroku

FROM gcr.io/distroless/static-debian12:nonroot AS service
COPY --from=build /out/platform-kiroku /platform-kiroku
COPY config /etc/kumi
ENV KUMI_CONFIG_DIR=/etc/kumi
EXPOSE 8080 8081
USER 65532:65532
ENTRYPOINT ["/platform-kiroku"]
