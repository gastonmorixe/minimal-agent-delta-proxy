#!/usr/bin/env bash
# Deploy delta-proxy to a macOS host over SSH, as a LaunchAgent.
#
# Usage: deploy/deploy.sh <ssh-host> <git-ref>
#
# On the host, in $HOME/$DELTA_PROXY_DEPLOY_DIR (a clone of this repo):
#   1. git fetch, then check out <git-ref> (a branch, tag or sha) detached.
#   2. cargo build --release --locked.
#   3. Render deploy/com.gaston.delta-proxy.plist from that ref into
#      ~/Library/LaunchAgents.
#   4. launchctl bootout, then bootstrap in user/<uid>. The user domain works
#      over SSH on a Mac with no GUI login.
#   5. Wait for GET /healthz, then print the sha, version, pid and priority.
#
# Run it again with the same ref: it gives the same result (idempotent).
# It never edits code on the host. It stops when the host checkout has
# tracked changes. It never reads or prints a key.
#
# Env (all optional):
#   DELTA_PROXY_DEPLOY_DIR  checkout dir, relative to the remote $HOME
#                           (default Projects/delta-proxy)
#   DELTA_PROXY_REPO        clone URL when the dir does not exist
#                           (default the GitHub repo over https)
set -euo pipefail

if [ "$#" -ne 2 ]; then
  echo "usage: $0 <ssh-host> <git-ref>" >&2
  exit 2
fi

host=$1
ref=$2
dir=${DELTA_PROXY_DEPLOY_DIR:-Projects/delta-proxy}
repo=${DELTA_PROXY_REPO:-https://github.com/gastonmorixe/minimal-agent-delta-proxy.git}

echo "deploy: host=$host ref=$ref dir=~/$dir"

# The remote login shell can be fish or zsh, so run the script with bash.
ssh -o BatchMode=yes "$host" bash -s -- "$ref" "$dir" "$repo" <<'REMOTE'
set -euo pipefail
ref=$1
dir="$HOME/$2"
repo=$3
export PATH="$HOME/.cargo/bin:/opt/homebrew/bin:/usr/local/bin:$PATH"

step() { echo "==> $*"; }

[ "$(uname -s)" = Darwin ] || { echo "error: this script supports macOS hosts only" >&2; exit 1; }
command -v cargo >/dev/null || { echo "error: cargo not found on PATH" >&2; exit 1; }

if [ ! -e "$dir" ]; then
  step "clone $repo"
  mkdir -p "$(dirname "$dir")"
  git clone --quiet "$repo" "$dir"
fi
cd "$dir"
[ -d .git ] || { echo "error: $dir exists but is not a git checkout" >&2; exit 1; }
if ! git diff --quiet HEAD --; then
  echo "error: $dir has tracked changes. Do not edit code on the host." >&2
  exit 1
fi

step "fetch and check out $ref"
git fetch --quiet --tags --prune origin
if sha=$(git rev-parse --verify --quiet "origin/$ref^{commit}"); then :;
elif sha=$(git rev-parse --verify --quiet "$ref^{commit}"); then :;
else echo "error: unknown ref $ref" >&2; exit 1; fi
git checkout --quiet --detach "$sha"

step "cargo build --release --locked"
cargo build --release --locked --quiet

template=deploy/com.gaston.delta-proxy.plist
label=$(plutil -extract Label raw "$template")
port=$(plutil -extract EnvironmentVariables.PORT raw "$template")
plist="$HOME/Library/LaunchAgents/$label.plist"
uid=$(id -u)
domain="user/$uid"

step "render $plist"
# launchd opens the log file before the binary starts, so the dir must exist.
# The plist sets Umask 077 for new files. chmod also fixes an older log.
log=$(plutil -extract StandardOutPath raw "$template" | sed -e "s|__HOME__|$HOME|g")
(umask 077 && mkdir -p "$(dirname "$log")" && touch "$log")
chmod 600 "$log"
mkdir -p "$(dirname "$plist")"
sed -e "s|DELTA_PROXY_DIR|$dir|g" -e "s|__HOME__|$HOME|g" "$template" > "$plist.new"
plutil -lint -s "$plist.new"
mv "$plist.new" "$plist"

step "reload $domain/$label"
launchctl bootout "$domain/$label" 2>/dev/null || true
for _ in $(seq 1 20); do
  launchctl print "$domain/$label" >/dev/null 2>&1 || break
  sleep 0.5
done
launchctl bootstrap "$domain" "$plist"

step "wait for http://127.0.0.1:$port/healthz"
ok=
for _ in $(seq 1 30); do
  if curl -fsS --max-time 2 "http://127.0.0.1:$port/healthz" >/dev/null 2>&1; then ok=1; break; fi
  sleep 1
done
[ -n "$ok" ] || { echo "error: /healthz did not answer in 30s" >&2; exit 1; }

pid=$(launchctl print "$domain/$label" | awk '$1 == "pid" {print $3; exit}')
version=$(awk -F'"' '/^version *=/ {print $2; exit}' Cargo.toml)
echo "deployed: sha=$(git rev-parse --short HEAD) version=$version label=$label pid=$pid"
ps -o pid=,nice=,pri= -p "$pid" | awk '{print "priority: pid=" $1 " nice=" $2 " pri=" $3}'
REMOTE
