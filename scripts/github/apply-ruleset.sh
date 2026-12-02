#!/usr/bin/env bash
# Create or update the "main-protection" ruleset on the default branch.
#
# Usage: scripts/github/apply-ruleset.sh [owner/repo]
#
# Settings (environment variables). When the ruleset already exists, unset values are kept from
# it, so re-applying never silently drops a requirement:
#   APPROVALS    required approving reviews. 0 for a solo maintainer (GitHub never lets an
#                author approve their own PR); 1+ once there is a second reviewer.
#   CODE_OWNERS  true to require code-owner review (use with APPROVALS>=1).
#   CODERABBIT   true (default) to require the CodeRabbit check, so a PR cannot merge before
#                CodeRabbit has finished reviewing it.
#   AI_GATE      true to require the paid Claude gate (ai-review-gate). Defaults to the
#                repository variable AI_REVIEW_ENABLED, and must match it: requiring a gate whose
#                workflow is skipped would let PRs merge on a "skipped" (= passing) check.
#
# Requires admin rights. Rulesets on PRIVATE repos need GitHub Pro/Team; public repos are free.
set -euo pipefail

REPO="${1:-$(gh repo view --json nameWithOwner -q .nameWithOwner)}"
NAME="main-protection"
GITHUB_ACTIONS_APP_ID=15368   # checks produced by GitHub Actions workflows
CODERABBIT_APP_ID=347564      # checks produced by the CodeRabbit GitHub App

# No "|| true": a repo without rulesets returns [] successfully; any error must stop the script.
EXISTING_ID="$(gh api "repos/$REPO/rulesets" --jq ".[] | select(.name == \"$NAME\") | .id")"
if [[ -n "$EXISTING_ID" ]]; then
  current() { gh api "repos/$REPO/rulesets/$EXISTING_ID" --jq "$1"; }
  APPROVALS="${APPROVALS:-$(current '.rules[] | select(.type=="pull_request") | .parameters.required_approving_review_count')}"
  CODE_OWNERS="${CODE_OWNERS:-$(current '.rules[] | select(.type=="pull_request") | .parameters.require_code_owner_review')}"
fi
APPROVALS="${APPROVALS:-0}"
CODE_OWNERS="${CODE_OWNERS:-false}"
CODERABBIT="${CODERABBIT:-true}"

# Only a confirmed "not found" means disabled; any other lookup error aborts before the ruleset
# is touched, so a transient API failure can never silently drop an enabled gate.
if LOOKUP="$(gh api "repos/$REPO/actions/variables/AI_REVIEW_ENABLED" --jq .value 2>&1)"; then
  AI_ENABLED="${LOOKUP,,}"   # lowercase: workflow expressions compare strings case-insensitively
elif grep -q "HTTP 404" <<<"$LOOKUP"; then
  AI_ENABLED="false"
else
  echo "Could not read the AI_REVIEW_ENABLED variable; ruleset left unchanged." >&2
  echo "$LOOKUP" >&2
  exit 1
fi
AI_GATE="${AI_GATE:-$AI_ENABLED}"
AI_GATE="${AI_GATE,,}"
if [[ "$AI_GATE" == "true" && "$AI_ENABLED" != "true" ]]; then
  echo "Refusing: AI_GATE=true but the repository variable AI_REVIEW_ENABLED is not 'true'." >&2
  echo "The ai-review workflow would be skipped, and GitHub treats a skipped check as passing." >&2
  echo "Run: gh variable set AI_REVIEW_ENABLED --body true   (and set the ANTHROPIC_API_KEY secret)" >&2
  exit 1
fi

CHECKS="{ \"context\": \"ci-gate\", \"integration_id\": $GITHUB_ACTIONS_APP_ID }"
[[ "$CODERABBIT" == "true" ]] && CHECKS="$CHECKS, { \"context\": \"CodeRabbit\", \"integration_id\": $CODERABBIT_APP_ID }"
[[ "$AI_GATE" == "true" ]] && CHECKS="$CHECKS, { \"context\": \"ai-review-gate\", \"integration_id\": $GITHUB_ACTIONS_APP_ID }"

read -r -d '' BODY <<JSON || true
{
  "name": "$NAME",
  "target": "branch",
  "enforcement": "active",
  "bypass_actors": [],
  "conditions": { "ref_name": { "include": ["~DEFAULT_BRANCH"], "exclude": [] } },
  "rules": [
    { "type": "deletion" },
    { "type": "non_fast_forward" },
    { "type": "required_linear_history" },
    {
      "type": "pull_request",
      "parameters": {
        "required_approving_review_count": $APPROVALS,
        "dismiss_stale_reviews_on_push": true,
        "require_code_owner_review": $CODE_OWNERS,
        "require_last_push_approval": false,
        "required_review_thread_resolution": true,
        "allowed_merge_methods": ["squash"]
      }
    },
    {
      "type": "required_status_checks",
      "parameters": {
        "strict_required_status_checks_policy": true,
        "required_status_checks": [ $CHECKS ]
      }
    }
  ]
}
JSON

if [[ -n "$EXISTING_ID" ]]; then
  echo "$BODY" | gh api --method PUT "repos/$REPO/rulesets/$EXISTING_ID" --input - >/dev/null
  echo "Updated ruleset $NAME ($EXISTING_ID) on $REPO"
else
  echo "$BODY" | gh api --method POST "repos/$REPO/rulesets" --input - >/dev/null
  echo "Created ruleset $NAME on $REPO"
fi
echo "Approvals: $APPROVALS · code owners: $CODE_OWNERS · CodeRabbit check: $CODERABBIT · AI gate: $AI_GATE · conversation resolution: on"

if [[ "$AI_GATE" == "true" ]]; then
  OPEN="$(gh pr list --repo "$REPO" --state open --json number --jq '.[].number' | tr '\n' ' ')"
  if [[ -n "${OPEN// /}" ]]; then
    echo "Open PRs opened before the gate was enabled may carry a skipped ai-review-gate check."
    echo "Re-trigger the review on each (push a commit, or close and reopen): $OPEN"
  fi
fi
