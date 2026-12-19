#!/usr/bin/env bash
# Build export only. This entrypoint is NOT for a laptop, shared daemon, or self-hosted runner.
set -euo pipefail
umask 077

refuse() { printf 'Build refused: %s\n' "$1" >&2; exit 1; }
[[ ${GITHUB_ACTIONS:-} == true && ${RUNNER_ENVIRONMENT:-} == github-hosted ]] || refuse 'requires a disposable GitHub-hosted runner'
[[ ${RUNNER_OS:-} == Linux && ${RUNNER_ARCH:-} == X64 && $(uname -sm) == 'Linux x86_64' ]] || refuse 'requires native Linux AMD64'
[[ ${GITHUB_RUN_ID:-} =~ ^[0-9]+$ && ${GITHUB_RUN_ATTEMPT:-} == 1 ]] || refuse 'requires a new Actions run, not a rerun'
[[ $# == 2 && -n ${RUNNER_TEMP:-} && ${MYCEL_BUILD_ONLY_APPROVAL:-} =~ ^[0-9a-f]{64}$ ]] || refuse 'requires exact build approval and input/output paths'
inputs=$(cd "$1" && pwd -P)
output=$(realpath -m "$2")
[[ "$output" == "$(realpath -e "$RUNNER_TEMP")"/* && ! -e "$output" && ! -L "$2" ]] || refuse 'output must be new in runner scratch'
expected=$(sha256sum "$inputs/build-inputs.json" | awk '{print $1}')
[[ "$MYCEL_BUILD_ONLY_APPROVAL" == "$expected" ]] || refuse 'approval does not match the input digest'
json() { jq -er "$1" "$inputs/build-inputs.json"; }
sha256() { sha256sum "$1" | awk '{print $1}'; }

daemon=$(json '.daemon.revision')
api=$(json '.api.revision')
context=$(json '.build.contextSHA256')
identity=$(json '.build.identity')
[[ "$daemon" =~ ^[0-9a-f]{40}$ && "$api" =~ ^[0-9a-f]{40}$ && "$context" =~ ^[0-9a-f]{64}$ ]] || refuse 'invalid source/context pins'
[[ $(json '.release') == v0.27.1 && $(json '.scope') == daemon-only ]] || refuse 'wrong release scope'
[[ $(json '.build.contextFormat') == git-archive-tar-v1 && $(json '.build.export') == oci-archive-only ]] || refuse 'wrong build mode'
[[ $(sha256 "$inputs/mycel.tar") == $(json '.daemon.archiveSHA256') ]] || refuse 'daemon archive checksum mismatch'
[[ $(sha256 "$inputs/mycel-api.tar") == $(json '.api.archiveSHA256') ]] || refuse 'API archive checksum mismatch'
[[ $(git get-tar-commit-id < "$inputs/mycel.tar") == "$daemon" ]] || refuse 'daemon archive revision mismatch'
[[ $(git get-tar-commit-id < "$inputs/mycel-api.tar") == "$api" ]] || refuse 'API archive revision mismatch'
[[ $({ tee < "$inputs/mycel.tar" && tee < "$inputs/mycel-api.tar"; } | sha256sum | awk '{print $1}') == "$context" ]] || refuse 'context checksum mismatch'

# Ignore inherited Docker context, connections, and credentials; use only the
# default engine on the reserved GitHub-hosted machine with a new private config.
mkdir -m 700 "$output"
mkdir -m 700 "$output/context" "$output/docker-config"
unset BUILDX_BUILDER BUILDX_CONFIG DOCKER_CONTEXT DOCKER_AUTH_CONFIG DOCKER_TLS DOCKER_TLS_VERIFY DOCKER_CERT_PATH BUILDKIT_HOST
export DOCKER_HOST=unix:///var/run/docker.sock DOCKER_CONFIG="$output/docker-config"
platform=$(docker version --format '{{.Server.Os}}/{{.Server.Arch}}')
containers=$(docker ps -aq --no-trunc)
volumes=$(docker volume ls -q)
networks=$(docker network ls --format '{{.Name}}' | LC_ALL=C sort)
[[ "$platform" == linux/amd64 && -z "$containers" && -z "$volumes" && "$networks" == $'bridge\nhost\nnone' ]] || refuse 'unexpected builder engine inventory'
{
  git --version
  docker version --format '{{.Client.Version}}/{{.Server.Version}}'
  docker buildx version
} > "$output/tools.txt"
tar -xf "$inputs/mycel.tar" -C "$output/context"
tar -xf "$inputs/mycel-api.tar" -C "$output/context"
[[ $(tr -d '[:space:]' < "$output/context/mycel/.release/mycel-api-ref") == "$api" ]] || refuse 'archived daemon API pin mismatch'

builder="mycel-v0271-${GITHUB_RUN_ID}"
docker buildx create --name "$builder" --driver docker-container \
  --driver-opt "image=$(json '.build.images.buildkit.ref')" > "$output/builder.log" 2>&1
docker buildx inspect "$builder" --bootstrap >> "$output/builder.log" 2>&1
[[ $(docker inspect --format '{{.Config.Image}}' "buildx_buildkit_${builder}0") == $(json '.build.images.buildkit.ref') ]] || refuse 'BuildKit image pin mismatch'
# No binfmt install, shared daemon mutation, artifact import, or registry exporter.
docker buildx build --builder "$builder" --platform linux/amd64,linux/arm64 \
  --progress plain --provenance=mode=min --sbom=false \
  --build-context "golang:1.25.5-alpine=docker-image://$(json '.build.images.go.ref')" \
  --build-context "alpine:3.21=docker-image://$(json '.build.images.alpine.ref')" \
  --build-arg "BUILDKIT_SYNTAX=$(json '.build.images.frontend.ref')" \
  --build-arg "SOURCE_REVISION=$daemon" --build-arg SOURCE_DIRTY=false \
  --build-arg "BUILD_CONTEXT_DIGEST=$context" --build-arg "BUILD_IDENTITY=$identity" \
  --tag "$(json '.build.proposedRegistryRef')" --metadata-file "$output/build-metadata.json" \
  --output "type=oci,dest=$output/mycel-v0.27.1.oci.tar" \
  -f "$output/context/mycel/Dockerfile" "$output/context" > "$output/build.private.log" 2>&1
python3 "$inputs/audit-oci.py" "$output/mycel-v0.27.1.oci.tar" "$output/build-metadata.json" \
  "$daemon" "$context" "$identity" > "$output/oci-audit.json"
(cd "$output"; sha256sum mycel-v0.27.1.oci.tar build-metadata.json oci-audit.json tools.txt > SHA256SUMS)
# Retain only selected artifacts in the caller workflow. Never upload Docker
# config, raw build logs, transcripts, or extracted contexts by default.
