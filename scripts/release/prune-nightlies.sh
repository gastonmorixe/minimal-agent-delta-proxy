#!/usr/bin/env bash
# Keep the newest nightly releases of a repo. Delete the older ones with their tags.
#
#   scripts/release/prune-nightlies.sh --repo OWNER/NAME [--keep 7] [--current TAG] [--dry-run]
#
# A nightly tag is `v<x.y.z>-nightly.<YYYYMMDDTHHMMSSZ>`. The order is by the
# UTC stamp, so a version bump does not change the order. Drafts do not count
# toward the kept nightlies, and an old draft is deleted too. `--current` (the
# tag this run published) is never deleted. Stable releases are never touched.
#
# Needs `gh` and `GH_TOKEN` with contents: write.
set -euo pipefail

repo=""
keep=7
current=""
dry_run=false

usage() {
  echo "usage: $0 --repo OWNER/NAME [--keep N] [--current TAG] [--dry-run]" >&2
  exit 2
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --repo) repo="${2:-}"; shift 2 ;;
    --keep) keep="${2:-}"; shift 2 ;;
    --current) current="${2:-}"; shift 2 ;;
    --dry-run) dry_run=true; shift ;;
    -h | --help) usage ;;
    *) echo "prune: unknown argument: $1" >&2; usage ;;
  esac
done

[[ -n "${repo}" ]] || usage
if ! [[ "${keep}" =~ ^[1-9][0-9]*$ ]]; then
  echo "prune: --keep ${keep}: need a positive integer" >&2
  exit 2
fi

nightly_re='^v[0-9]+\.[0-9]+\.[0-9]+-nightly\.[0-9]{8}T[0-9]{6}Z$'

# One line per nightly release: "<stamp> <tag> <isDraft>", newest stamp first.
list="$(gh release list --repo "${repo}" --limit 1000 --json tagName,isDraft \
  --jq '.[] | select(.tagName | test("-nightly\\.")) | "\(.tagName) \(.isDraft)"')"

rows=""
while read -r tag draft; do
  [[ -n "${tag:-}" ]] || continue
  [[ "${tag}" =~ ${nightly_re} ]] || continue
  rows+="${tag##*-nightly.} ${tag} ${draft}"$'\n'
done <<<"${list}"
sorted="$(printf '%s' "${rows}" | sort -r -k1,1)"

kept=0
deleted=0
while read -r _stamp tag draft; do
  [[ -n "${tag:-}" ]] || continue
  if [[ "${tag}" == "${current}" ]]; then
    echo "prune: keep ${tag} (current)"
    [[ "${draft}" == "true" ]] || kept=$((kept + 1))
    continue
  fi
  if [[ "${draft}" != "true" && "${kept}" -lt "${keep}" ]]; then
    echo "prune: keep ${tag}"
    kept=$((kept + 1))
    continue
  fi
  deleted=$((deleted + 1))
  if [[ "${dry_run}" == "true" ]]; then
    echo "prune: would delete release and tag ${tag}"
  else
    echo "prune: delete release and tag ${tag}"
    gh release delete "${tag}" --repo "${repo}" --cleanup-tag --yes
  fi
done <<<"${sorted}"

suffix=""
[[ "${dry_run}" == "true" ]] && suffix=" (dry run)"
echo "prune: kept ${kept}, deleted ${deleted}${suffix}"
