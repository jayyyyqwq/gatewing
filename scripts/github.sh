#!/usr/bin/env bash
# Prepare the initial GitHub publication. Run only when ready to publish.
set -euo pipefail
cd "$(dirname "$0")/.."

fail() { printf '%s\n' "$*" >&2; exit 1; }
scan() {
  local status=0
  grep -rIlE --exclude-dir=.git --exclude-dir=bin --exclude-dir=dist \
    --exclude=github.sh --exclude=.env --exclude=gatewing.json "$1" . || status=$?
  [[ "$status" == 0 || "$status" == 1 ]] || fail "Source scan failed"
}

command -v gh >/dev/null || fail "GitHub CLI is required"
gh auth status >/dev/null 2>&1 || fail "Sign in with gh auth login"
grep -qxF '.env' .gitignore || fail ".gitignore must exclude .env"
grep -qxF '/gatewing.json' .gitignore || fail ".gitignore must exclude gatewing.json"
if git rev-parse --git-dir >/dev/null 2>&1; then
  fail "This script is for initial publication. A Git repository already exists."
fi

key_pattern='(gh[pousr]_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{30,}|AKIA[0-9A-Z]{16}|sk-[A-Za-z0-9_-]{24,}|-----BEGIN [A-Z ]*PRIVATE KEY-----)'
attribution_pattern='([Cc]o-[Aa]uthored-[Bb]y:|[Gg]enerated with|[Aa]nth'"ropic"'|[Cc]o'"dex"')'
key_hits="$(scan "$key_pattern")" || fail "Key material scan failed"
attribution_hits="$(scan "$attribution_pattern")" || fail "Attribution scan failed"
[[ -z "$key_hits" ]] || fail "Possible key material in the working tree"
[[ -z "$attribution_hits" ]] || fail "Remove attribution text before publishing"
[[ -n "$(git config user.name)" && -n "$(git config user.email)" ]] || fail "Configure your Git author first"

read -r -p "Create the public gatewing repository and push its first commit? [y/N] " answer
[[ "$answer" == y || "$answer" == Y ]] || exit 0
git init -b main
git add -A
git update-index --chmod=+x scripts/setup.sh scripts/run.sh scripts/github.sh
git commit -m "feat: release gatewing"
gh repo create gatewing --public --source=. --remote=origin --push \
  --description "Go reverse proxy with bounded retries, circuit breakers and atomic hot reload"
owner="$(gh api user --jq .login)"
for topic in go golang reverse-proxy load-balancer circuit-breaker rate-limiting consistent-hashing; do
  gh repo edit "$owner/gatewing" --add-topic "$topic" >/dev/null
done
