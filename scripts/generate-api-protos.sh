#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
readonly REPO_ROOT
readonly API_ROOT="${REPO_ROOT}/api/protos"
readonly GOBIN="${REPO_ROOT}/bin"
readonly PROTOC_GEN_GO_VERSION="v1.36.12"
readonly PROTOC_GEN_VALIDATE_VERSION="v1.3.3"
export GOBIN

cd "${REPO_ROOT}"
mkdir -p "${GOBIN}"
go install "google.golang.org/protobuf/cmd/protoc-gen-go@${PROTOC_GEN_GO_VERSION}"
go install "github.com/envoyproxy/protoc-gen-validate@${PROTOC_GEN_VALIDATE_VERSION}"

validate_dir="$(go list -m -f '{{.Dir}}' github.com/envoyproxy/protoc-gen-validate)"
printf 'Compiling protos using %s\n' "$(protoc --version)"
protoc \
	-I "${API_ROOT}" \
	-I "${validate_dir}" \
	--plugin="protoc-gen-go=${GOBIN}/protoc-gen-go" \
	--plugin="protoc-gen-validate=${GOBIN}/protoc-gen-validate" \
	--go_out=paths=source_relative:pkg/api \
	--validate_out=lang=go,paths=source_relative:pkg/api \
	"${API_ROOT}/aggregation/v1/aggregation.proto" \
	"${API_ROOT}/bootstrap/v1/bootstrap.proto"
