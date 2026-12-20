#!/usr/bin/env bash
# Deploy delta-proxy to a macOS or Linux host over SSH, as a service.
#
# Usage: deploy/deploy.sh <ssh-host> <git-ref>
#
# On the host, in $HOME/$DELTA_PROXY_DEPLOY_DIR (a clone of this repo):
#   1. git fetch, then check out <git-ref> (a branch, tag or sha) detached.
#   2. cargo build --release --locked.
#   3. Check the modes of ~/.minimal-agent/delta-proxy: the dir, keys/ and
#      logs/ must be 0700, each file under keys/ 0600. A wider mode is fixed
#      and printed as "fixed mode <path> <old> -> <new>".
#   4. macOS (uname Darwin), launchd:
#      a. Render deploy/com.gaston.delta-proxy.plist from that ref into
#         ~/Library/LaunchAgents.
#      b. launchctl bootout, then bootstrap in user/<uid>. The user domain
#         works over SSH on a Mac with no GUI login.
#      Linux, systemd:
#      a. Render deploy/delta-proxy.service from that ref. User scope:
#         ~/.config/systemd/user/delta-proxy.service. System scope:
#         /etc/systemd/system/delta-proxy.service, with User=<ssh user>.
#      b. systemd-analyze verify (a failure is only a warning).
#      c. User scope: a WARNING when linger is off. Then the service stops
#         at logout and does not start at boot. The fix is
#         "sudo loginctl enable-linger <user>". The script never runs it.
#      d. systemctl [--user] daemon-reload, enable, restart.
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
#   DELTA_PROXY_SCOPE       user (default) or system. system is Linux only
#                           and needs passwordless sudo on the host.
set -euo pipefail

if [ "$#" -ne 2 ]; then
  echo "usage: $0 <ssh-host> <git-ref>" >&2
  exit 2
fi

host=$1
ref=$2
dir=${DELTA_PROXY_DEPLOY_DIR:-Projects/delta-proxy}
repo=${DELTA_PROXY_REPO:-https://github.com/gastonmorixe/minimal-agent-delta-proxy.git}
scope=${DELTA_PROXY_SCOPE:-user}

case "$scope" in
  user | system) ;;
  *)
    echo "error: DELTA_PROXY_SCOPE must be user or system, not $scope" >&2
    exit 2
    ;;
esac

echo "deploy: host=$host ref=$ref dir=~/$dir"

# The remote login shell can be fish or zsh, so run the script with bash.
ssh -o BatchMode=yes "$host" bash -s -- "$ref" "$dir" "$repo" "$scope" <<'REMOTE'
set -euo pipefail
ref=$1
dir="$HOME/$2"
repo=$3
scope=$4
export PATH="$HOME/.cargo/bin:/opt/homebrew/bin:/usr/local/bin:$PATH"

step() { echo "==> $*"; }

os=$(uname -s)
case "$os" in
  Darwin)
    [ "$scope" = user ] || { echo "error: system scope is Linux only for now" >&2; exit 1; }
    ;;
  Linux) ;;
  *) echo "error: unsupported host OS $os (macOS and Linux only)" >&2; exit 1 ;;
esac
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

# Modes of the proxy home. Print a line only when a mode changes. Never read
# a file.
mode_of() {
  if [ "$os" = Darwin ]; then stat -f %Lp "$1"; else stat -c %a "$1"; fi
}
fix_mode() {
  local want=$1 path=$2 old
  old=$(mode_of "$path")
  if (( (8#$old & ~8#$want) != 0 )); then
    chmod "$want" "$path"
    echo "fixed mode $path $old -> $want"
  fi
}
proxy_home="$HOME/.minimal-agent/delta-proxy"
for d in "$proxy_home" "$proxy_home/keys" "$proxy_home/logs"; do
  if [ -d "$d" ]; then fix_mode 700 "$d"; fi
done
if [ -d "$proxy_home/keys" ]; then
  while IFS= read -r -d '' f; do
    fix_mode 600 "$f"
  done < <(find "$proxy_home/keys" -type f -print0)
fi

if [ "$os" = Darwin ]; then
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
else
  command -v systemctl >/dev/null || { echo "error: systemd not found" >&2; exit 1; }
  template=deploy/delta-proxy.service
  unit=delta-proxy.service
  port=$(sed -n 's/^Environment=PORT=//p' "$template" | head -n 1)
  [ -n "$port" ] || { echo "error: no Environment=PORT= line in $template" >&2; exit 1; }
  user_name=$(id -un)

  if [ "$scope" = user ]; then
    # Over SSH, XDG_RUNTIME_DIR can be unset. systemctl --user then finds no
    # user bus.
    run_dir="/run/user/$(id -u)"
    if [ -z "${XDG_RUNTIME_DIR:-}" ] && [ -d "$run_dir" ]; then
      export XDG_RUNTIME_DIR="$run_dir"
    fi
    systemctl --user show-environment >/dev/null 2>&1 || {
      echo "error: systemctl --user has no user bus (XDG_RUNTIME_DIR=${XDG_RUNTIME_DIR:-unset})" >&2
      exit 1
    }
    show=(systemctl --user)
    ctl=(systemctl --user)
    verify=(systemd-analyze --user verify)
    unit_path="$HOME/.config/systemd/user/$unit"
    user_line=
    wanted_by=default.target
  else
    sudo -n true 2>/dev/null || { echo "error: system scope needs passwordless sudo" >&2; exit 1; }
    show=(systemctl)
    ctl=(sudo systemctl)
    verify=(systemd-analyze verify)
    unit_path="/etc/systemd/system/$unit"
    user_line="User=$user_name"
    wanted_by=multi-user.target
  fi

  step "render $unit_path"
  # systemd opens the log file before the binary starts, so the dir must exist.
  # The unit sets UMask 0077 for new files. chmod also fixes an older log.
  log=$(sed -n 's/^StandardOutput=append://p' "$template" | head -n 1 | sed -e "s|__HOME__|$HOME|g")
  [ -n "$log" ] || { echo "error: no StandardOutput=append: line in $template" >&2; exit 1; }
  (umask 077 && mkdir -p "$(dirname "$log")" && touch "$log")
  chmod 600 "$log"

  tmpd=$(mktemp -d)
  trap 'rm -rf "$tmpd"' EXIT
  # Comment lines keep the placeholder names.
  sed -e "/^#/!s|DELTA_PROXY_DIR|$dir|g" \
    -e "/^#/!s|__HOME__|$HOME|g" \
    -e "/^#/!s|__USER_LINE__|$user_line|g" \
    -e "/^#/!s|__WANTED_BY__|$wanted_by|g" \
    "$template" > "$tmpd/$unit"
  if command -v systemd-analyze >/dev/null; then
    if ! "${verify[@]}" "$tmpd/$unit" > "$tmpd/verify.log" 2>&1; then
      echo "WARNING: systemd-analyze verify failed for $unit (not fatal):" >&2
      sed -e 's/^/  /' "$tmpd/verify.log" >&2
    fi
  else
    echo "WARNING: systemd-analyze not found, unit not verified" >&2
  fi

  if [ "$scope" = user ]; then
    mkdir -p "$(dirname "$unit_path")"
    install -m 0644 "$tmpd/$unit" "$unit_path.new"
    mv "$unit_path.new" "$unit_path"
    linger=$(loginctl show-user "$user_name" -p Linger --value 2>/dev/null || true)
    if [ "$linger" != yes ]; then
      echo "WARNING: linger is off for $user_name. The service stops at logout and does not start at boot. Fix: sudo loginctl enable-linger $user_name" >&2
    fi
  else
    sudo install -m 0644 "$tmpd/$unit" "$unit_path"
  fi

  step "reload $unit ($scope)"
  "${ctl[@]}" daemon-reload
  "${ctl[@]}" enable --quiet "$unit"
  "${ctl[@]}" restart "$unit"
fi

step "wait for http://127.0.0.1:$port/healthz"
ok=
for _ in $(seq 1 30); do
  if curl -fsS --max-time 2 "http://127.0.0.1:$port/healthz" >/dev/null 2>&1; then ok=1; break; fi
  sleep 1
done
[ -n "$ok" ] || { echo "error: /healthz did not answer in 30s" >&2; exit 1; }

version=$(awk -F'"' '/^version *=/ {print $2; exit}' Cargo.toml)
if [ "$os" = Darwin ]; then
  pid=$(launchctl print "$domain/$label" | awk '$1 == "pid" {print $3; exit}')
  echo "deployed: sha=$(git rev-parse --short HEAD) version=$version label=$label pid=$pid"
else
  pid=$("${show[@]}" show -p MainPID --value "$unit")
  echo "deployed: sha=$(git rev-parse --short HEAD) version=$version unit=$unit scope=$scope pid=$pid"
fi
ps -o pid=,nice=,pri= -p "$pid" | awk '{print "priority: pid=" $1 " nice=" $2 " pri=" $3}'
REMOTE
