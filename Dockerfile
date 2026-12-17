# syntax=docker/dockerfile:1
FROM golang:1.27.5-alpine AS build
WORKDIR /src
ENV GOTOOLCHAIN=local CGO_ENABLED=0 GOFLAGS=-trimpath GOWORK=off GOPRIVATE=github.com/kumi-blocks/*
RUN apk add --no-cache git
COPY go.mod go.sum ./
RUN --mount=type=secret,id=github_token \
    GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0="url.https://x-access-token:$(cat /run/secrets/github_token)@github.com/.insteadOf" GIT_CONFIG_VALUE_0=https://github.com/ \
    go mod download
COPY . .
ARG VERSION=dev
RUN --mount=type=cache,target=/root/.cache/go-build \
    go build -ldflags "-s -w -X main.version=${VERSION}" -o /out/platform-kiroku ./cmd/platform-kiroku

FROM gcr.io/distroless/static-debian12:nonroot AS service
COPY --from=build /out/platform-kiroku /platform-kiroku
COPY config /etc/kumi
ENV KUMI_CONFIG_DIR=/etc/kumi
EXPOSE 8080 8081
ENTRYPOINT ["/platform-kiroku"]
