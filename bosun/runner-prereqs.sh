#!/bin/bash
# BRAIN-1150/BRAIN-1157/BRAIN-1145, bosun README "Installing"; also the lane child's bosun setup (--dry-run/--apply). Keep /bin/bash 3.2 compatible: it runs before brew bash exists.
# Darwin installs system tools with Homebrew; Linux never uses root and only reports a missing system tool with its apt fix.
# --wheels-only (PKG-464) covers only python3 and the PyPI wheels, for a dispatch host that is no runner but runs lanes locally on fallback.
# --browsers false (the manifest's default) skips the Playwright browsers; true installs them and prunes old builds; without the flag they are installed and nothing is pruned, as installed configs expect.
# RUNNER_PREREQS_UNAME overrides `uname -s`; tests use it to force a platform branch.
set -u

usage() {
  echo "usage: $0 (--check | --install | --dry-run | --apply) [--wheels-only] [--path <dir>:<dir>...] [--browsers true|false]" >&2
  exit 2
}

here=$(cd "$(dirname "$0")" && pwd)
brewfile="$here/Brewfile.lane-runner"
wheels="$here/requirements.lane-runner.txt"
playwrights="$here/playwright.lane-runner.txt"
want_browsers=
mode=""
scope=all
os=${RUNNER_PREREQS_UNAME:-$(uname -s)}
case "$os" in
  Darwin)
    path="/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin"
    hint_bash="brew bash"
    hint_timeout="brew coreutils"
    hint_flock="brew flock"
    hint_python="brew python"
    hint_node=""
    ;;
  Linux)
    path="/usr/local/bin:/usr/bin:/bin"
    hint_bash="apt install bash"
    hint_timeout="apt install coreutils"
    hint_flock="apt install util-linux"
    hint_python="apt install python3 python3-pip"
    hint_node=" (apt install nodejs npm)"
    ;;
  *)
    echo "unsupported platform $os: the lane runner prerequisites cover Darwin and Linux" >&2
    exit 2
    ;;
esac
while [ $# -gt 0 ]; do
  case "$1" in
    --check | --dry-run) mode=check ;;
    --install | --apply) mode=install ;;
    --wheels-only) scope=wheels ;;
    --path)
      [ $# -ge 2 ] || usage
      path=$2
      shift
      ;;
    --browsers)
      [ $# -ge 2 ] || usage
      case "$2" in true | false) want_browsers=$2 ;; *) usage ;; esac
      shift
      ;;
    *) usage ;;
  esac
  shift
done
[ -n "$mode" ] || usage

on_path() { env PATH="$path" "$@"; }

python_ok() { on_path python3 -c 'import sys, tomllib; sys.exit(sys.version_info < (3, 12))' > /dev/null 2>&1; }
python_need="python3 >= 3.12 with tomllib ($hint_python)"

wheel_pins() { sed -n 's/^\([A-Za-z0-9._-]*\)==\([^ ;\\]*\).*/\1 \2/p' "$wheels"; }

# Exit 0 when the pinned version is installed, 1 (printing the installed one) for another version, 2 when absent.
wheel_probe='import importlib.metadata as m, sys
try:
    v = m.version(sys.argv[1])
except m.PackageNotFoundError:
    sys.exit(2)
print(v)
sys.exit(v != sys.argv[2])'

playwright_versions() { grep -Ev '^[[:space:]]*(#|$)' "$playwrights" | awk '{ print $1 }'; }
browsers_for() { grep -Ev '^[[:space:]]*(#|$)' "$playwrights" | awk -v version="$1" '$1 == version { $1 = ""; sub(/^ +/, ""); print }'; }

# The browser directories one Playwright version installs, as its own `install --dry-run` names them; fails when that dry run does.
browser_locations() {
  local listing
  listing=$(cd /tmp && on_path npx -y "playwright@$1" install --dry-run $(browsers_for "$1") 2> /dev/null) || return 1
  printf '%s\n' "$listing" | sed -n 's/^ *Install location: *//p'
}

has_browsers() {
  local locations dir
  locations=$(browser_locations "$1") || return 1
  [ -n "$locations" ] || return 1
  while IFS= read -r dir; do [ -d "$dir" ] || return 1; done <<< "$locations"
}

# Playwright's own rule for its browser cache; "0" (package-local) or a relative path is not one directory to prune.
browser_cache() {
  local dir=""
  if [ -n "${PLAYWRIGHT_BROWSERS_PATH:-}" ]; then
    dir=$PLAYWRIGHT_BROWSERS_PATH
  elif [ -n "${HOME:-}" ] && [ "$os" = Darwin ]; then
    dir="$HOME/Library/Caches/ms-playwright"
  elif [ -n "${XDG_CACHE_HOME:-}" ]; then
    dir="$XDG_CACHE_HOME/ms-playwright"
  elif [ -n "${HOME:-}" ]; then
    dir="$HOME/.cache/ms-playwright"
  fi
  dir=${dir%/}
  case "$dir" in /?*) echo "$dir" ;; *) return 1 ;; esac
}

playwright_build='^(chromium|chromium_headless_shell|chromium_tip_of_tree|firefox|firefox_beta|webkit|ffmpeg|winldd|android)-[0-9]+$'

# The build families one pin line's browsers must each show in the dry run: a browser's own, and ffmpeg for chromium and webkit.
families_for() {
  local browser
  for browser in $(browsers_for "$1"); do
    echo "$browser" | tr - _
    case "$browser" in chromium | webkit) echo ffmpeg ;; esac
  done | sort -u
}

# Completed Playwright builds in the cache that no pinned version installs. Nothing, and why, unless every pinned version listed a build for each browser it pins, inside that cache.
stale_browsers() {
  local cache versions needed=/ version locations dir family entry
  refuse() { echo "not pruning Playwright browsers: $1" >&2; }
  cache=$(browser_cache) || { refuse "no absolute cache directory (PLAYWRIGHT_BROWSERS_PATH, HOME)"; return 0; }
  versions=$(playwright_versions)
  [ -n "$versions" ] || { refuse "no Playwright version pinned in ${playwrights##*/}"; return 0; }
  for version in $versions; do
    [ -n "$(browsers_for "$version")" ] || { refuse "playwright $version pins no browsers"; return 0; }
    locations=$(browser_locations "$version") || { refuse "playwright $version install --dry-run failed"; return 0; }
    [ -n "$locations" ] || { refuse "playwright $version named no builds"; return 0; }
    while IFS= read -r dir; do
      [ "${dir%/*}" = "$cache" ] || { refuse "playwright $version installs into ${dir%/*}, not $cache"; return 0; }
      needed="$needed${dir##*/}/"
    done <<< "$locations"
    for family in $(families_for "$version"); do
      case "$needed" in */"$family"-[0-9]*) ;; *) refuse "playwright $version listed no $family build"; return 0 ;; esac
    done
  done
  for entry in "$cache"/*; do
    [ -d "$entry" ] && [ ! -L "$entry" ] && [ -f "$entry/INSTALLATION_COMPLETE" ] && [[ ${entry##*/} =~ $playwright_build ]] || continue
    case "$needed" in */"${entry##*/}"/*) continue ;; esac
    echo "$entry"
  done
}

prune_browsers() {
  local entry
  while IFS= read -r entry; do
    if [ "$mode" = check ]; then
      echo "would prune: $entry"
    elif rm -rf -- "$entry"; then
      echo "pruned: $entry"
    else
      failed=1
    fi
  done < <(stale_browsers)
}

is_on_path() {
  local IFS=: dir
  for dir in $path; do [ -x "$dir/$1" ] && return 0; done
  return 1
}

system_lacks() {
  on_path bash -c '[ "${BASH_VERSINFO[0]}" -ge 5 ]' > /dev/null 2>&1 || echo "bash >= 5 ($hint_bash)"
  on_path timeout -k 1 5 true > /dev/null 2>&1 || echo "timeout with -k ($hint_timeout)"
  local lock
  lock=$(mktemp "${TMPDIR:-/tmp}/runner-prereqs.XXXXXX")
  on_path flock "$lock" true > /dev/null 2>&1 || echo "flock ($hint_flock)"
  rm -f "$lock"
  python_ok || echo "$python_need"
}

check() {
  missing=0
  miss() {
    echo "missing: $1" >&2
    missing=$((missing + 1))
  }
  if [ "$scope" = wheels ]; then
    python_ok || miss "$python_need"
  else
    while IFS= read -r item; do miss "$item"; done < <(system_lacks)
  fi
  local name version installed
  while read -r name version; do
    installed=$(on_path python3 -c "$wheel_probe" "$name" "$version" 2> /dev/null < /dev/null)
    case $? in
      0) ;;
      1) miss "python3 $name==$version ($installed installed)" ;;
      *) miss "python3 $name==$version (pip -r ${wheels##*/})" ;;
    esac
  done < <(wheel_pins)
  if [ "$scope" = wheels ] || [ "$want_browsers" = false ]; then
    :
  elif [ -z "$(playwright_versions)" ]; then
    miss "a pinned Playwright version (${playwrights##*/})"
  elif is_on_path npx; then
    for version in $(playwright_versions); do
      has_browsers "$version" || miss "playwright $version browsers ($(browsers_for "$version"))"
    done
  else
    miss "npx (node), for the playwright browsers$hint_node"
  fi
  local what="lane-runner prerequisite"
  [ "$scope" = wheels ] && what="lane Python wheel prerequisite"
  if [ "$missing" -gt 0 ]; then
    echo "$missing $what(s) missing on PATH=$path" >&2
    return 1
  fi
  echo "ok: every $what is on PATH=$path"
}

# Neither `brew bundle check` nor `brew list` works for a user who does not own Homebrew, so the capability checks decide.
install_system_darwin() {
  if ! is_on_path brew; then
    echo "brew is not on PATH=$path: install Homebrew first, or pass --path" >&2
    exit 2
  fi
  export HOMEBREW_NO_AUTO_UPDATE=1
  local brew_missing cellar locks owner item
  brew_missing=$(system_lacks)
  [ -n "$brew_missing" ] || return 0
  cellar=$(on_path brew --cellar)
  locks="$(on_path brew --prefix)/var/homebrew/locks"
  if [ -w "$cellar" ] && { [ ! -d "$locks" ] || [ -w "$locks" ]; }; then
    on_path brew bundle --no-upgrade --file="$brewfile" || failed=1
  else
    failed=1
    while IFS= read -r item; do echo "missing from Homebrew: $item" >&2; done <<< "$brew_missing"
    owner=$(ls -ld "$cellar" | awk '{print $3}')
    echo "Homebrew is not writable by $(id -un): its owner $owner must run: brew bundle --file=$brewfile" >&2
  fi
}

if [ "$mode" = install ]; then
  if [ "$(id -u)" -eq 0 ]; then
    echo "refusing to run as root: the runner prerequisites install as the service user" >&2
    exit 2
  fi
  failed=0
  [ "$os" = Darwin ] && [ "$scope" = all ] && install_system_darwin
  if python_ok; then
    on_path python3 -m pip install --quiet --disable-pip-version-check --user --break-system-packages \
      --require-hashes --only-binary=:all: -r "$wheels" || failed=1
  else
    echo "skipping the PyPI wheels: no python3 >= 3.12 yet" >&2
  fi
  if [ "$scope" = all ] && [ "$want_browsers" != false ]; then
    for version in $(playwright_versions); do
      (cd /tmp && on_path npx -y "playwright@$version" install $(browsers_for "$version")) || failed=1
    done
  fi
  check || exit 1
  [ "$scope" = all ] && [ "$want_browsers" = true ] && prune_browsers
  exit "$failed"
fi
check
status=$?
[ "$scope" = all ] && [ "$want_browsers" = true ] && is_on_path npx && prune_browsers
exit "$status"
