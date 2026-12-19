#!/usr/bin/env bash
# Puts h2spec (HTTP/2 conformance, summerwind/h2spec) at H2SPEC_VERSION into
# a cache directory and prints its path, for running against grpc-compio's
# server:
#
#   h2spec="$(scripts/interop/fetch-h2spec.sh)"
#   "${h2spec}" -h 127.0.0.1 -p 50051 --strict
#
# The cache is $H2SPEC_CACHE, default $INTEROP_CACHE/h2spec/<version>.
# On linux/amd64 and darwin (amd64; arm64 through Rosetta) it downloads the
# release archive and checks its SHA-256. h2spec publishes no other builds,
# so elsewhere (linux/arm64) it builds the same tag from source with Go.
set -euo pipefail
. "$(dirname "$0")/lib.sh"

dir="${H2SPEC_CACHE:-${INTEROP_CACHE}/h2spec/${H2SPEC_VERSION}}"
bin="${dir}/h2spec"
if [[ -x "${bin}" ]]; then
  echo "${bin}"
  exit 0
fi
mkdir -p "${dir}"

os="$(uname -s | tr '[:upper:]' '[:lower:]')"
arch="$(uname -m)"
case "${os}/${arch}" in
  linux/x86_64) asset=linux_amd64; sum="${H2SPEC_SHA256_LINUX_AMD64}" ;;
  darwin/*) asset=darwin_amd64; sum="${H2SPEC_SHA256_DARWIN_AMD64}" ;;
  *) asset="" ;;
esac

if [[ -n "${asset}" ]]; then
  tmp="$(mktemp -d)"
  trap 'rm -rf "${tmp}"' EXIT
  url="https://github.com/summerwind/h2spec/releases/download/${H2SPEC_VERSION}/h2spec_${asset}.tar.gz"
  log "downloading ${url}"
  curl -fsSL -o "${tmp}/h2spec.tar.gz" "${url}"
  if command -v sha256sum >/dev/null; then
    echo "${sum}  ${tmp}/h2spec.tar.gz" | sha256sum -c --quiet -
  else
    echo "${sum}  ${tmp}/h2spec.tar.gz" | shasum -a 256 -c --quiet -
  fi
  tar -xzf "${tmp}/h2spec.tar.gz" -C "${tmp}" h2spec
  mv "${tmp}/h2spec" "${bin}"
else
  GO="${GO:-$(command -v go || echo "${HOME}/.nix-profile/bin/go")}"
  [[ -x "${GO}" ]] || die "no h2spec release for ${os}/${arch} and no Go to build it; set GO=/path/to/go"
  src="${INTEROP_CACHE}/src/h2spec-${H2SPEC_VERSION}"
  [[ -d "${src}" ]] || git -c advice.detachedHead=false clone -q --depth 1 --branch "${H2SPEC_VERSION}" https://github.com/summerwind/h2spec "${src}"
  log "building h2spec ${H2SPEC_VERSION} from source for ${os}/${arch}"
  (cd "${src}" && CGO_ENABLED=0 "${GO}" build -trimpath \
    -ldflags "-X main.VERSION=${H2SPEC_VERSION#v} -X main.COMMIT=$(git rev-parse --short HEAD)" \
    -o "${bin}" ./cmd/h2spec)
fi
chmod +x "${bin}"
"${bin}" --version >&2 || true
echo "${bin}"
