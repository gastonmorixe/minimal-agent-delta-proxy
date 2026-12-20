#!/bin/sh
# Install the delta-proxy binary from the GitHub Releases of the public repo
# gastonmorixe/minimal-agent-delta-proxy. POSIX sh: macOS, Debian, Alpine.
#
#   curl -fsSL https://github.com/gastonmorixe/minimal-agent-delta-proxy/releases/latest/download/install.sh | sh
#   curl -fsSL .../install.sh | sh -s -- --channel nightly
#
# Flow: check the tools, detect the host target, resolve the release tag,
# download delta-proxy-<label>-<target>.tar.gz and SHA256SUMS, verify the
# sha256, extract, run `--version` on the new binary, then swap it in with
# an atomic rename and keep the previous one as delta-proxy.old.
#
# Exit codes: 0 ok, 1 failed, 2 bad arguments, 3 no stable release yet,
# 4 no release or no build for this host, 5 dir not writable.
#
# Test hooks: DELTA_PROXY_INSTALL_BASE (default https://github.com),
# DELTA_PROXY_INSTALL_API (default https://api.github.com),
# DELTA_PROXY_INSTALL_HTTP=curl|wget. When a BASE or API hook is set, http://
# URLs are allowed (a fake local server). The defaults are https only.
#
# Every statement is inside a function and `main "$@"` is the last line, so
# a download that stops early runs nothing.

set -eu

say() { printf '%s\n' "$*"; }
err() { printf 'install.sh: %s\n' "$*" >&2; }
die() {
  code="$1"
  shift
  err "$*"
  exit "$code"
}
have() { command -v "$1" >/dev/null 2>&1; }

usage() {
  cat <<'EOF_USAGE'
Install delta-proxy from the gastonmorixe/minimal-agent-delta-proxy releases.

usage: install.sh [options]

  --channel stable|nightly  release channel (default stable). Env DELTA_PROXY_CHANNEL
  --version X               one exact release: 0.2.0, v0.2.0 or a nightly label
                            (0.2.0-nightly.20261220T174200Z). Wins over --channel.
                            Env DELTA_PROXY_VERSION
  --prefix DIR              install dir (default ~/.local/bin). Env DELTA_PROXY_PREFIX
  --no-service              binary only. Accepted, no effect today: the installer
                            does not install a service yet
  --system                  system service. Not available yet (exit 2)
  -y, --yes                 no prompts. Accepted, the installer has no prompts today.
                            Env DELTA_PROXY_YES=1
  --uninstall               remove DIR/delta-proxy and DIR/delta-proxy.old. Keys and
                            config in $DELTA_PROXY_HOME stay
  -h, --help                this text

GITHUB_TOKEN (optional) is sent only to the GitHub API on the nightly channel,
for the rate limit. A re-run upgrades, or downgrades with --version.

Exit codes: 0 ok, 1 failed, 2 bad arguments, 3 no stable release yet (use
--channel nightly), 4 no release or no build for this host, 5 dir not writable.
EOF_USAGE
}

# --- arguments ----------------------------------------------------------------

parse_args() {
  CHANNEL="${DELTA_PROXY_CHANNEL:-stable}"
  VERSION="${DELTA_PROXY_VERSION:-}"
  PREFIX="${DELTA_PROXY_PREFIX:-}"
  UNINSTALL=0
  while [ $# -gt 0 ]; do
    case "$1" in
      --channel)
        [ $# -ge 2 ] || die 2 "--channel needs a value"
        CHANNEL="$2"
        shift 2
        ;;
      --channel=*)
        CHANNEL="${1#*=}"
        shift
        ;;
      --version)
        [ $# -ge 2 ] || die 2 "--version needs a value"
        VERSION="$2"
        shift 2
        ;;
      --version=*)
        VERSION="${1#*=}"
        shift
        ;;
      --prefix)
        [ $# -ge 2 ] || die 2 "--prefix needs a value"
        PREFIX="$2"
        shift 2
        ;;
      --prefix=*)
        PREFIX="${1#*=}"
        shift
        ;;
      --no-service | -y | --yes) shift ;;
      --system) die 2 "service install is not available yet: install the binary without --system" ;;
      --uninstall)
        UNINSTALL=1
        shift
        ;;
      -h | --help)
        usage
        exit 0
        ;;
      *) die 2 "unknown argument: $1 (see --help)" ;;
    esac
  done

  case "$CHANNEL" in
    stable | nightly) ;;
    *) die 2 "--channel $CHANNEL: use stable or nightly" ;;
  esac
  if [ -n "$VERSION" ]; then
    printf '%s\n' "$VERSION" | grep -Eq '^v?[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?$' ||
      die 2 "--version $VERSION: use x.y.z, vx.y.z or a nightly label"
  fi
  if [ -z "$PREFIX" ]; then
    [ -n "${HOME:-}" ] || die 2 "HOME is not set: pass --prefix DIR"
    PREFIX="$HOME/.local/bin"
  fi
}

# The proxy home, for the next steps text. Same rule as src/home.rs.
proxy_home() {
  h="${DELTA_PROXY_HOME:-}"
  case "$h" in
    "") printf '%s\n' "${HOME:-~}/.minimal-agent/delta-proxy" ;;
    \~/*) printf '%s\n' "${HOME:-~}/${h#\~/}" ;;
    *) printf '%s\n' "$h" ;;
  esac
}

# --- uninstall ----------------------------------------------------------------

uninstall() {
  removed=0
  for f in "$PREFIX/delta-proxy" "$PREFIX/delta-proxy.old"; do
    if [ -e "$f" ] || [ -L "$f" ]; then
      rm -f "$f" || die 5 "cannot remove $f"
      say "removed $f"
      removed=1
    fi
  done
  [ "$removed" = 1 ] || say "nothing to remove in $PREFIX"
  say "Keys and config in $(proxy_home) stay. Delete that dir yourself if you want them gone."
  say "A launchd or systemd service that you set up with deploy/deploy.sh is not touched. Remove it by hand."
}

# --- tools and HTTP ------------------------------------------------------------

setup_tools() {
  REPO="gastonmorixe/minimal-agent-delta-proxy"
  BASE="${DELTA_PROXY_INSTALL_BASE:-https://github.com}"
  API="${DELTA_PROXY_INSTALL_API:-https://api.github.com}"
  # http:// only for the test hooks. The real defaults are https only.
  if [ -n "${DELTA_PROXY_INSTALL_BASE:-}" ] || [ -n "${DELTA_PROXY_INSTALL_API:-}" ]; then
    PROTO="=http,https"
  else
    PROTO="=https"
  fi
  for u in "$BASE" "$API"; do
    case "$u" in
      https://*) ;;
      http://*) [ "$PROTO" != "=https" ] || die 2 "$u: only https is allowed" ;;
      *) die 2 "$u: not an http(s) URL" ;;
    esac
  done

  HTTP="${DELTA_PROXY_INSTALL_HTTP:-}"
  if [ -z "$HTTP" ]; then
    if have curl; then HTTP=curl; elif have wget; then HTTP=wget; else die 1 "need curl or wget"; fi
  fi
  case "$HTTP" in
    curl | wget) ;;
    *) die 2 "DELTA_PROXY_INSTALL_HTTP=$HTTP: use curl or wget" ;;
  esac
  have "$HTTP" || die 1 "$HTTP not found"
  have tar || die 1 "need tar"
  have gzip || die 1 "need gzip"
  if have sha256sum; then
    SHA=sha256sum
  elif have shasum; then
    SHA=shasum
  else
    die 1 "need sha256sum or shasum"
  fi
}

sha256_of() {
  if [ "$SHA" = sha256sum ]; then
    sha256sum "$1" | cut -d' ' -f1
  else
    shasum -a 256 "$1" | cut -d' ' -f1
  fi
}

# fetch URL OUT [HEADERFILE]: GET, follow redirects, body to OUT. Prints the
# final HTTP status code (000 on a network error). HEADERFILE is a curl
# header file or a wgetrc, so a token never reaches argv.
fetch() {
  rm -f "$2"
  if [ "$HTTP" = curl ]; then
    if [ -n "${3:-}" ]; then
      curl --proto "$PROTO" --proto-redir "$PROTO" --tlsv1.2 -sSL -H @"$3" \
        -A delta-proxy-install -o "$2" -w '%{http_code}' "$1" 2>"$TMP/http-err" >"$TMP/code" || true
    else
      curl --proto "$PROTO" --proto-redir "$PROTO" --tlsv1.2 -sSL \
        -A delta-proxy-install -o "$2" -w '%{http_code}' "$1" 2>"$TMP/http-err" >"$TMP/code" || true
    fi
    code="$(cat "$TMP/code")"
  else
    WGETRC="${3:-$TMP/wgetrc-empty}" wget -q -S -U delta-proxy-install -O "$2" "$1" \
      2>"$TMP/http-err" || true
    code="$(sed -n 's/^ *HTTP\/[0-9.]* \([0-9][0-9][0-9]\).*/\1/p' "$TMP/http-err" | tail -n 1)"
  fi
  printf '%s' "${code:-000}"
}

# final_url URL: the URL after every redirect.
final_url() {
  if [ "$HTTP" = curl ]; then
    curl --proto "$PROTO" --proto-redir "$PROTO" --tlsv1.2 -fsSL -A delta-proxy-install \
      -o /dev/null -w '%{url_effective}' "$1" 2>"$TMP/http-err" ||
      die 1 "cannot reach $1: $(cat "$TMP/http-err")"
  else
    WGETRC="$TMP/wgetrc-empty" wget -q -S -U delta-proxy-install -O /dev/null "$1" \
      2>"$TMP/http-err" || die 1 "cannot reach $1: $(tail -n 3 "$TMP/http-err")"
    loc="$(sed -n 's/^ *[Ll]ocation: *\([^ ]*\).*/\1/p' "$TMP/http-err" | tr -d '\r' | tail -n 1)"
    case "$loc" in
      "") printf '%s' "$1" ;;
      /*) printf '%s%s' "$(printf '%s' "$1" | sed 's|^\([a-z]*://[^/]*\).*|\1|')" "$loc" ;;
      *) printf '%s' "$loc" ;;
    esac
  fi
}

# --- host ----------------------------------------------------------------------

detect_target() {
  os="$(uname -s)"
  arch="$(uname -m)"
  case "$os" in
    Linux) os=linux ;;
    Darwin) os=darwin ;;
    *) die 4 "no delta-proxy build for $os (macOS and Linux only)" ;;
  esac
  case "$arch" in
    x86_64 | amd64) arch=x64 ;;
    aarch64 | arm64) arch=arm64 ;;
    *) die 4 "no delta-proxy build for arch $arch" ;;
  esac
  # An x64 shell under Rosetta on Apple silicon: install the native build.
  if [ "$os" = darwin ] && [ "$arch" = x64 ] &&
    [ "$(sysctl -n sysctl.proc_translated 2>/dev/null || echo 0)" = 1 ]; then
    arch=arm64
  fi
  if [ "$os" = darwin ] && [ "$arch" = x64 ]; then
    die 4 "no delta-proxy build for Intel macOS. Build from source: cargo install --git https://github.com/$REPO"
  fi
  TARGET="$os-$arch"
}

# --- release -------------------------------------------------------------------

# newest_nightly JSON: the newest published nightly tag of a release list.
# GitHub's JSON, one key per line: split on , { }. Good enough for tag_name,
# draft and prerelease, which come in this order in each release object.
newest_nightly() {
  tr ',{}' '\012\012\012' <"$1" | awk '
    /"tag_name" *: *"/ { t = $0; sub(/^[^"]*"tag_name" *: *"/, "", t); sub(/".*$/, "", t); tag = t; d = ""; next }
    /"draft" *: *(true|false)/ { d = ($0 ~ /true/) ? "true" : "false"; next }
    /"prerelease" *: *(true|false)/ {
      p = ($0 ~ /true/) ? "true" : "false"
      if (tag ~ /^v[0-9]+\.[0-9]+\.[0-9]+-nightly\.[0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9]T[0-9][0-9][0-9][0-9][0-9][0-9]Z$/ && d == "false" && p == "true") {
        s = tag; sub(/^.*-nightly\./, "", s); print s " " tag
      }
      tag = ""
    }' | sort -r | head -n 1 | cut -d' ' -f2
}

resolve_tag() {
  if [ -n "$VERSION" ]; then
    TAG="v${VERSION#v}"
  elif [ "$CHANNEL" = stable ]; then
    # No API: the latest redirect names the tag (no rate limit).
    url="$(final_url "$BASE/$REPO/releases/latest")"
    TAG="$(printf '%s\n' "$url" | sed -n 's|^.*/releases/tag/\(v[0-9][0-9]*\.[0-9][0-9]*\.[0-9][0-9]*\)$|\1|p')"
    [ -n "$TAG" ] || die 3 "no stable release yet, use --channel nightly"
  else
    hdr=""
    if [ -n "${GITHUB_TOKEN:-}" ]; then
      old_umask="$(umask)"
      umask 077
      if [ "$HTTP" = curl ]; then
        hdr="$TMP/auth-headers"
        printf 'Authorization: Bearer %s\n' "$GITHUB_TOKEN" >"$hdr"
      else
        hdr="$TMP/wgetrc-auth"
        printf 'header = Authorization: Bearer %s\n' "$GITHUB_TOKEN" >"$hdr"
      fi
      umask "$old_umask"
    fi
    code="$(fetch "$API/repos/$REPO/releases?per_page=50" "$TMP/releases.json" "$hdr")"
    rm -f "$TMP/auth-headers" "$TMP/wgetrc-auth"
    case "$code" in
      200) ;;
      403 | 429) die 1 "GitHub API refused the release list ($code): rate limit? Set GITHUB_TOKEN and retry" ;;
      000) die 1 "cannot reach $API: $(cat "$TMP/http-err")" ;;
      *) die 1 "GitHub API error $code for the release list" ;;
    esac
    TAG="$(newest_nightly "$TMP/releases.json")"
    [ -n "$TAG" ] || die 4 "no nightly release found on $REPO"
  fi
  LABEL="${TAG#v}"
}

# --- download, verify, install ---------------------------------------------------

download_verify() {
  ASSET="delta-proxy-$LABEL-$TARGET.tar.gz"
  dl="$BASE/$REPO/releases/download/$TAG"
  say "delta-proxy $LABEL ($TARGET) -> $PREFIX"

  code="$(fetch "$dl/SHA256SUMS" "$TMP/SHA256SUMS")"
  case "$code" in
    200) ;;
    404) die 4 "no release $TAG on $REPO (or it has no SHA256SUMS)" ;;
    000) die 1 "cannot reach $BASE: $(cat "$TMP/http-err")" ;;
    *) die 1 "download of SHA256SUMS failed (HTTP $code)" ;;
  esac
  code="$(fetch "$dl/$ASSET" "$TMP/$ASSET")"
  case "$code" in
    200) ;;
    404) die 4 "$TAG has no build for this host ($TARGET)" ;;
    000) die 1 "cannot reach $BASE: $(cat "$TMP/http-err")" ;;
    *) die 1 "download of $ASSET failed (HTTP $code)" ;;
  esac

  want="$(awk -v n="$ASSET" '{ f = $2; sub(/^\*/, "", f); if (f == n) { print tolower($1); exit } }' "$TMP/SHA256SUMS")"
  [ -n "$want" ] || die 1 "SHA256SUMS has no line for $ASSET. Nothing was installed."
  got="$(sha256_of "$TMP/$ASSET")"
  [ "$got" = "$want" ] ||
    die 1 "checksum mismatch for $ASSET: got $got, SHA256SUMS says $want. Nothing was installed."

  mkdir "$TMP/x"
  tar -xzf "$TMP/$ASSET" -C "$TMP/x" delta-proxy 2>"$TMP/tar-err" ||
    die 1 "$ASSET has no delta-proxy binary: $(cat "$TMP/tar-err")"
  [ -f "$TMP/x/delta-proxy" ] || die 1 "$ASSET has no delta-proxy binary"
}

install_binary() {
  if [ -e "$PREFIX" ] && [ ! -d "$PREFIX" ]; then
    die 5 "$PREFIX is not a directory"
  fi
  mkdir -p "$PREFIX" 2>/dev/null || die 5 "cannot create $PREFIX. Pick a writable dir with --prefix DIR"
  [ -w "$PREFIX" ] || die 5 "$PREFIX is not writable. Pick a writable dir with --prefix DIR"

  dest="$PREFIX/delta-proxy"
  new="$PREFIX/.delta-proxy.new"
  rm -f "$new"
  cp "$TMP/x/delta-proxy" "$new" || die 5 "cannot write $new"
  chmod 755 "$new"
  # Run the new binary in the prefix, not in TMP: TMP can be noexec.
  if ! "$new" --version </dev/null >"$TMP/smoke" 2>&1; then
    rm -f "$new"
    die 1 "the downloaded binary does not run on this host: $(tail -n 3 "$TMP/smoke")"
  fi
  case "$(cat "$TMP/smoke")" in
    *" $LABEL "*) ;;
    *)
      rm -f "$new"
      die 1 "the downloaded binary reports '$(head -n 1 "$TMP/smoke")', not $LABEL. Nothing was installed."
      ;;
  esac
  # Keep the previous binary as .old. The rename of .new over the old name is
  # atomic, so delta-proxy always exists, and a running copy keeps its file.
  if [ -e "$dest" ]; then
    rm -f "$dest.old"
    ln "$dest" "$dest.old" 2>/dev/null || cp -p "$dest" "$dest.old" || true
  fi
  mv -f "$new" "$dest"
  say "installed $dest"
  "$dest" --version </dev/null || true
}

next_steps() {
  home="$(proxy_home)"
  keys="$home/keys/proxy-keys.jsonc"
  case ":${PATH:-}:" in
    *":$PREFIX:"*) ;;
    *)
      say ""
      say "note: $PREFIX is not on PATH. Add it, for example: export PATH=\"$PREFIX:\$PATH\""
      ;;
  esac
  say ""
  say "Next steps (the installer does not set up keys or a service yet):"
  if [ -f "$keys" ]; then
    say "1. Your key file exists: $keys (not shown). Each client sends one key in X-Delta-Proxy-Key."
  else
    say "1. Make a proxy key with: openssl rand -hex 32"
    say "   Put it in $keys (mode 600). The file is JSONC:"
    say '     { "keys": [ { "name": "laptop", "key": "<hex>", "enabled": true } ] }'
    say "   mkdir -p \"$home/keys\" && chmod 700 \"$home\" \"$home/keys\""
    say "   chmod 600 \"$keys\""
    say "   The first start of delta-proxy also writes a commented template with mode 600."
  fi
  say "2. Run it in the foreground (listens on 127.0.0.1:8787):"
  say "     UPSTREAM_URL=https://api.openai.com/v1 delta-proxy"
  say "3. To run it as a launchd or systemd service on a host, use deploy/deploy.sh"
  say "   from a checkout of https://github.com/$REPO (see its README)."
  say "Run this installer again to upgrade. Remove with: sh install.sh --uninstall"
}

main() {
  parse_args "$@"
  if [ "$UNINSTALL" = 1 ]; then
    uninstall
    exit 0
  fi
  setup_tools
  detect_target
  TMP="$(mktemp -d 2>/dev/null || mktemp -d -t delta-proxy-install)"
  trap 'rm -rf "$TMP"' EXIT
  trap 'exit 1' INT TERM HUP
  # New dirs and temp files are private. The binary gets 755 by chmod.
  umask 077
  : >"$TMP/wgetrc-empty"
  resolve_tag
  download_verify
  install_binary
  next_steps
}

main "$@"
