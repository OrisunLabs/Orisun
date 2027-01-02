#!/usr/bin/env sh
# Builds the C library and the Node addon into build/. Needs Go, a C compiler, and
# the Node headers, which official Node distributions include.
set -eu
cd "$(dirname "$0")"

include="${NODE_INCLUDE:-$(node -p 'require("path").resolve(process.execPath, "../../include/node")')}"
if [ ! -f "$include/node_api.h" ]; then
  echo "node_api.h is not in $include; set NODE_INCLUDE" >&2
  exit 1
fi
mkdir -p build
case "$(uname -s)" in
Darwin)
  library=liborisun.dylib
  # Go caches C objects by these flags, but not by MACOSX_DEPLOYMENT_TARGET.
  export MACOSX_DEPLOYMENT_TARGET=13.0
  export CGO_CFLAGS="-O2 -mmacosx-version-min=13.0"
  export CGO_LDFLAGS="-Wl,-install_name,@rpath/$library"
  link="-bundle -undefined dynamic_lookup -Wl,-rpath,@loader_path"
  ;;
Linux)
  library=liborisun.so
  link="-shared -fPIC -Wl,-rpath,\$ORIGIN"
  ;;
*)
  echo "unsupported system: $(uname -s)" >&2
  exit 1
  ;;
esac
go build -buildmode=c-shared -trimpath -buildvcs=false -ldflags="-s -w" -o "build/$library" ../c
# shellcheck disable=SC2086 # $link holds several flags.
"${CC:-cc}" -std=c11 -D_GNU_SOURCE -O2 -Wall -Wextra -Wno-unused-parameter -I"$include" -I../c \
  addon.c -Lbuild -lorisun $link -o build/orisun.node
