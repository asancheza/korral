FROM --platform=$BUILDPLATFORM golang:1.26-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd cmd
COPY internal internal
COPY pkg pkg
ARG TARGETOS TARGETARCH VERSION=dev
RUN k8s=$(go list -m -f '{{.Version}}' k8s.io/kubernetes) && \
  CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath \
    -ldflags "-s -w -X k8s.io/component-base/version.gitVersion=$k8s+korral.$VERSION" \
    -o /korral ./cmd/gpu-scheduler

FROM gcr.io/distroless/static-debian12:nonroot
COPY LICENSE /LICENSE
COPY --from=build /korral /korral
ENTRYPOINT ["/korral"]
