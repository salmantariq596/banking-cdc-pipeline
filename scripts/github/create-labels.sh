#!/usr/bin/env bash
# Create or update the labels used by the AI review gate and issue templates.
# Usage: scripts/github/create-labels.sh [owner/repo]     (defaults to the current repo)
set -euo pipefail
REPO="${1:-$(gh repo view --json nameWithOwner -q .nameWithOwner)}"

label() { gh label create "$1" --repo "$REPO" --color "$2" --description "$3" --force >/dev/null && echo "  $1"; }

echo "Labels for $REPO:"
label "ai-review:override"       "b60205" "Maintainer accepts the AI review's blocking findings (removed on new commits)"
label "ai-review:human-verified" "0e8a16" "Maintainer reviewed the sensitive areas in this PR (removed on new commits)"
label "sensitive:auth"           "d93f0b" "Touches authentication, permissions, roles or grants"
label "sensitive:money"          "d93f0b" "Touches money movement, balances, ledgers, transfers or reversals"
label "sensitive:data-deletion"  "d93f0b" "Touches deletes, truncation, drops, purges or retention"
label "sensitive:migration"      "d93f0b" "Touches database schema or migrations"
label "sensitive:crypto-pii"     "d93f0b" "Touches cryptography, hashing, masking or PII"
label "sensitive:ci-cd"          "d93f0b" "Touches CI/CD, build, deployment or infrastructure"
label "bug"                      "d73a4a" "Something is wrong"
label "task"                     "1d76db" "Planned work from tasks.md"
