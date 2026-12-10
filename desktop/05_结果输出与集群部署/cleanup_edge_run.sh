#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat <<'EOF'
Usage: cleanup_edge_run.sh archive|clean SSH_USER NODE RUN_ID LOCAL_TAR
Only v6 edge nodes .53/.54/.55/.56/.62/.76/.77/.78 are eligible.
Run directory on each node: $HOME/nav-v6/runs/RUN_ID
Stop writers before archiving. Inspect the downloaded tar on the development
machine, then run clean. It compares the full archive against the stopped run
before removing it and prints df -h for the run volume.
EOF
}

if [[ $# == 1 && $1 == --help ]]; then usage; exit 0; fi
[[ $# == 5 ]] || { usage >&2; exit 2; }
mode=$1 user=$2 node=$3 run=$4 archive=$5
[[ "$mode" == archive || "$mode" == clean ]] || exit 2
[[ "$user" =~ ^[a-zA-Z_][a-zA-Z0-9_-]*$ && "$run" =~ ^[a-zA-Z0-9][a-zA-Z0-9_.-]*$ ]] || exit 2
case "$node" in 53|54|55|56|62|76|77|78) ;; *) printf 'Ineligible edge node\n' >&2; exit 2 ;; esac

remote() {
  ssh -o BatchMode=yes "$user@192.168.10.$node" bash -s -- "$mode" "$node" "$run" "${1:-none}" <<'REMOTE'
set -euo pipefail
mode=$1 node=$2 run=$3 expected=$4
ips=" $(hostname -I) "
[[ "$ips" == *" 192.168.10.$node "* && "$ips" != *' 192.168.225.69 '* && "$ips" != *' 192.168.225.61 '* && "$ips" != *' 192.168.225.64 '* && "$ips" != *' 192.168.10.189 '* ]]
root="$HOME/nav-v6/runs"
dir="$root/$run"
[[ "$(realpath -e -- "$dir")" == "$(realpath -e -- "$HOME")/nav-v6/runs/$run" && -d "$dir" && ! -L "$root" && ! -L "$dir" && -O "$dir" ]]
exec 9<"$root"
flock -x 9
if mountpoint -q -- "$dir"; then exit 1; fi
archive_run() { LC_ALL=C tar --sort=name --one-file-system -cf - -C "$root" -- "$run"; }
if [[ "$mode" == archive ]]; then
  archive_run
else
  actual=$(archive_run | sha256sum)
  [[ "${actual%% *}" == "$expected" ]] || { printf 'Archive mismatch; run preserved\n' >&2; exit 1; }
  rm -r --one-file-system -- "$dir"
  df -h -- "$root"
fi
REMOTE
}

if [[ "$mode" == archive ]]; then
  tmp=$(mktemp -- "${archive}.partial.XXXXXXXX")
  trap 'rm -f -- "$tmp"' EXIT
  remote >"$tmp"
  tar -tf "$tmp" >/dev/null
  ln -T -- "$tmp" "$archive"
  sha256sum -- "$archive"
else
  [[ -s "$archive" && -f "$archive" ]]
  tar -tf "$archive" >/dev/null
  digest=$(sha256sum <"$archive")
  remote "${digest%% *}"
fi
