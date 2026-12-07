# syntax=docker/dockerfile:1
FROM golang:1.27.4-alpine AS builder

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .

ARG VERSION=dev
ARG GIT_SHA=unknown
ARG BUILD_DATE=unknown

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath \
    -ldflags "-s -w \
      -X github.com/zookeeper-operator/zookeeper-operator/internal/version.Version=${VERSION} \
      -X github.com/zookeeper-operator/zookeeper-operator/internal/version.GitSHA=${GIT_SHA} \
      -X github.com/zookeeper-operator/zookeeper-operator/internal/version.BuildDate=${BUILD_DATE}" \
    -o /manager ./cmd
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath \
    -ldflags "-s -w \
      -X github.com/zookeeper-operator/zookeeper-operator/internal/version.Version=${VERSION} \
      -X github.com/zookeeper-operator/zookeeper-operator/internal/version.GitSHA=${GIT_SHA} \
      -X github.com/zookeeper-operator/zookeeper-operator/internal/version.BuildDate=${BUILD_DATE}" \
    -o /certtool ./cmd/certtool

FROM gcr.io/distroless/static:nonroot

COPY --from=builder /manager /manager
COPY --from=builder /certtool /certtool

USER 65532:65532
ENTRYPOINT ["/manager"]