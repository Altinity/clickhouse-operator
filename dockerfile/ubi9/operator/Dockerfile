# Red Hat certified variant of dockerfile/operator/Dockerfile: the same build,
# on Red Hat base images only. It ships the production image alone; the debug
# and ACVP variants stay in dockerfile/operator/Dockerfile.

# ===================
# ===== Builder =====
# ===================

# GO_VERSION comes from go.mod, as for dockerfile/operator/Dockerfile.
# go-toolset sets GOTOOLCHAIN=local, so its Go must match go.mod.
ARG GO_VERSION
ARG UBI_IMAGE=registry.access.redhat.com/ubi9/ubi:9.8

FROM --platform=${BUILDPLATFORM} registry.access.redhat.com/ubi9/go-toolset:${GO_VERSION:-latest} AS builder

USER 0

ARG TARGETOS
ARG TARGETARCH
ARG GCFLAGS
ARG GOFIPS140
ARG GIT_SHA

# Reconstruct source tree inside docker
WORKDIR /clickhouse-operator
ADD . .
ENV GOOS="${TARGETOS}"
ENV GOARCH="${TARGETARCH}"
ENV GCFLAGS="${GCFLAGS}"
ENV GOFIPS140="${GOFIPS140}"
ENV GIT_SHA="${GIT_SHA}"

# Build operator binary with explicitly specified output
RUN OPERATOR_BIN=/tmp/clickhouse-operator bash -xe ./dev/go_build_operator.sh

# ======================
# ===== Image Prod =====
# ======================
FROM ${UBI_IMAGE} AS image-prod
# ARGs declared before a FROM are consumed by the FROM and reset in the new stage.
ARG TARGETARCH
ARG UBI_IMAGE
ARG VERSION
ARG RELEASE=1
ARG GO_VERSION
ARG GOFIPS140
ARG GODEBUG_FIPS140=off

LABEL name="ClickHouse operator" \
      maintainer="Altinity <support@altinity.com>" \
      vendor="Altinity" \
      version="${VERSION:-unspecified_version}" \
      release="${RELEASE}" \
      summary="ClickHouse operator" \
      description="ClickHouse operator operates ClickHouse clusters in kubernetes" \
      altinity.fips.module="${GOFIPS140}" \
      altinity.fips.module.status="CMVP-in-review" \
      altinity.fips.build="GOFIPS140=${GOFIPS140}" \
      altinity.fips.runtime="GODEBUG=fips140=${GODEBUG_FIPS140}" \
      altinity.go.version="${GO_VERSION}" \
      altinity.image.base="${UBI_IMAGE}" \
      altinity.image.arch="${TARGETARCH}"

COPY LICENSE THIRD_PARTY_NOTICES.md /licenses/

WORKDIR /

# Add config files from local source dir into image
ADD config /etc/clickhouse-operator/

# Copy clickhouse-operator binary into operator image from builder
COPY --from=builder /tmp/clickhouse-operator .

USER nobody

# FIPS runtime mode, see dockerfile/operator/Dockerfile for the accepted values.
ENV GODEBUG=fips140=${GODEBUG_FIPS140}

ENTRYPOINT ["/clickhouse-operator"]
CMD ["-logtostderr=true", "-v=1"]
