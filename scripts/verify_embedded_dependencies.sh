#!/usr/bin/env bash

set -euo pipefail

repo_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${repo_dir}"

targets=(
  ./orisun
  ./sqlite
)

dependencies="$(go list -tags=orisun_embedded -deps "${targets[@]}")"
for forbidden in \
  '^github\.com/nats-io($|/)' \
  '^github\.com/OrisunLabs/Orisun/(nats|postgres|embedded)($|/)'
do
  if matches="$(printf '%s\n' "${dependencies}" | grep -E "${forbidden}")"; then
    echo "embedded dependency guard rejected transport/runtime packages:" >&2
    printf '%s\n' "${matches}" >&2
    exit 1
  fi
done

# Each embedding package must leave the other backend out of the program.
check_backend() {
  local package="$1" other="$2"
  if go list -deps "${package}" | grep -qE "^github\.com/OrisunLabs/Orisun/${other}($|/)"; then
    echo "${package} must not import the ${other} backend" >&2
    exit 1
  fi
}
check_backend ./embedded/sqlite postgres
check_backend ./embedded/postgres sqlite

if matches="$(go list -deps -test ./... | grep -E '^google\.golang\.org/(grpc|protobuf)($|/)')"; then
  echo "dependency guard rejected gRPC/protobuf packages:" >&2
  printf '%s\n' "${matches}" >&2
  exit 1
fi

echo "Embedded dependencies are isolated and free of gRPC/protobuf."
