ARG BUILDER_IMAGE=public.ecr.aws/docker/library/golang:1.27
ARG BASE_IMAGE=gcr.io/distroless/static:nonroot

FROM --platform=${BUILDPLATFORM} ${BUILDER_IMAGE} AS builder
ARG CGO_ENABLED=0
ARG TARGETARCH
ARG TARGETOS
WORKDIR /workspace
COPY go.mod go.sum ./
COPY integrations/sparkconnect/ ./integrations/sparkconnect/
RUN --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=${CGO_ENABLED} GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -mod=readonly -trimpath -o /manager ./integrations/sparkconnect

FROM ${BASE_IMAGE}
COPY --from=builder /manager /manager
USER 65532:65532
ENTRYPOINT ["/manager"]
