#!/usr/bin/env bash
# Prints the `go test` arguments for the tests a change can affect: the packages it touched and
# every package that imports them, and inside ./services only the test suites whose files changed
# (each suite creates data on the shared test instance, so running fewer of them matters).
# Prints ./... when it cannot tell, and nothing when no test is affected.
# Each output line is "<-run regex>TAB<packages>", with "-" for no regex: a bare TAB would be read as
# whitespace and swallowed by `read`, leaving the packages in the regex field.
# BASE is the branch the change is measured against (default origin/main).
set -euo pipefail

BASE="${BASE:-origin/main}"
log() { echo "changed-tests: $*" >&2; }
everything() { log "$1: running every test"; printf -- '-\t./...\n'; exit 0; }

cd "$(git rev-parse --show-toplevel)"
root="$(pwd -P)"

merge_base="$(git merge-base "$BASE" HEAD 2>/dev/null)" || everything "no merge base with $BASE"
files="$( { git diff --name-only "$merge_base"; git ls-files --others --exclude-standard; } | sort -u )"
[ -n "$files" ] || { log "no changed files"; exit 0; }

# Inputs every test depends on (dependencies, build, generated code, schema): select everything.
if grep -Eq '(^|/)(go\.mod|go\.sum|Makefile)$|^internal/schema/|^types/generated\.go$|\.graphql$' <<<"$files"; then
  everything "a shared input changed"
fi

module="$(go list -m)"
pkgs="$(go list -f '{{.Dir}} {{.ImportPath}}' ./... 2>/dev/null)" || everything "go list failed"

changed=""
suites=""      # services test files that changed
helpers=0      # a services test helper (not a suite) changed
while IFS= read -r f; do
  case "$f" in docs/*|.github/*|.pesto/*|.script/*|*.md|CODEOWNERS|LICENSE|NOTICE|renovate.json|sonar-project.properties) continue ;; esac
  dir="$root/$(dirname "$f")"
  found=""
  while :; do
    found="$(awk -v d="$dir" '$1 == d { print $2; exit }' <<<"$pkgs")"
    { [ -n "$found" ] || [ "$dir" = "$root" ] || [ "$dir" = "/" ]; } && break
    dir="$(dirname "$dir")"
  done
  if [ -z "$found" ]; then
    case "$f" in *.go) everything "$f is in no package" ;; *) continue ;; esac
  fi
  changed="$changed$found"$'\n'
  case "$f" in
    services/*_test.go) suites="$suites$f"$'\n' ;;
  esac
done <<<"$files"
[ -n "${changed//[$'\n']/}" ] || { log "only files no test depends on changed"; exit 0; }

# Every test package affected by the changed packages.
changed_file="$(mktemp)"; trap 'rm -f "$changed_file"' EXIT
printf '%s' "$changed" > "$changed_file"
affected="$(go list -test -f '{{.ImportPath}} {{join .Deps " "}}' ./... |
  awk -v module="$module" '
    NR == FNR { if ($0 != "") want[$0] = 1; next }
    $1 ~ /\.test$/ && $1 !~ /[\[ ]/ {
      pkg = $1; sub(/\.test$/, "", pkg)
      hit = (pkg in want)
      for (i = 2; i <= NF && !hit; i++) if ($i in want) hit = 1
      if (hit) print pkg
    }' "$changed_file" - | sort -u)" || everything "go list -test failed"
[ -n "$affected" ] || { log "no test is affected"; exit 0; }

# Output: one line per `go test` call, "<-run regex or empty><TAB><packages>". -run filters every
# package of a call, so a narrowed ./services gets a call of its own.
others=""
services_re=""
while IFS= read -r pkg; do
  [ -n "$pkg" ] || continue
  if [ "$pkg" != "$module/services" ]; then others="$others ${pkg/#$module/.}"; continue; fi

  # A change confined to suite test files narrows ./services to those suites. Any other change can
  # reach every suite: a source file in services, a change in any other package (every suite imports
  # them), or a suite file that declares a package-level helper other suites may call.
  only_suites=1
  if [ -n "$(grep -vxF "$module/services" <<<"$changed" | grep .)" ]; then only_suites=0; fi
  while IFS= read -r f; do
    case "$f" in services/*.go) case "$f" in *_test.go) ;; *) only_suites=0 ;; esac ;; esac
  done <<<"$files"
  run=""
  if [ "$only_suites" = 1 ] && [ -n "$suites" ]; then
    while IFS= read -r f; do
      [ -n "$f" ] || continue
      if grep -Eq '^func [A-Za-z_]' "$f" && grep -E '^func [A-Za-z_]' "$f" | grep -qvE '^func Test'; then only_suites=0; break; fi
      names="$(grep -E '^func Test[A-Za-z0-9_]*\(t \*testing\.T\)' "$f" | sed -E 's/^func (Test[A-Za-z0-9_]*)\(.*/\1/' || true)"
      if [ -z "$names" ]; then run=""; only_suites=0; break; fi
      run="$run $(tr '\n' ' ' <<<"$names")"
    done <<<"$suites"
  else
    only_suites=0
  fi
  if [ "$only_suites" = 1 ] && [ -n "${run// /}" ]; then
    services_re="^($(tr -s ' ' '\n' <<<"$run" | grep . | sort -u | paste -sd'|' -))\$"
    log "./services narrowed to: $(tr -s ' ' <<<"$run")"
  fi
  services=1
done <<<"$affected"

[ -z "${others// /}" ] || printf -- '-\t%s\n' "${others# }"
[ -z "${services:-}" ] || printf '%s\t./services\n' "${services_re:--}"
