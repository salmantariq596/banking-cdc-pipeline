#!/usr/bin/env bash
# Create or update the "main-protection" ruleset on the default branch.
#
# Usage: APPROVALS=0 AI_GATE=false scripts/github/apply-ruleset.sh [owner/repo]
#   APPROVALS=0 for a solo maintainer (GitHub does not let you approve your own PR).
#   APPROVALS=1+ once there is a second reviewer; also set CODE_OWNERS=true.
#   AI_GATE=true also requires the paid Claude review gate (needs the ANTHROPIC_API_KEY
#   secret and the AI_REVIEW_ENABLED=true repository variable). Default: CodeRabbit (free)
#   reviews, and conversation resolution makes you answer every comment before merging.
#
# Requires admin rights. Rulesets on PRIVATE repos need GitHub Pro/Team; public repos are free.
set -euo pipefail
REPO="${1:-$(gh repo view --json nameWithOwner -q .nameWithOwner)}"
APPROVALS="${APPROVALS:-0}"
CODE_OWNERS="${CODE_OWNERS:-false}"
AI_GATE="${AI_GATE:-false}"
CHECKS='{ "context": "ci-gate" }'
if [[ "$AI_GATE" == "true" ]]; then CHECKS="$CHECKS, { \"context\": \"ai-review-gate\" }"; fi
NAME="main-protection"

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

EXISTING_ID="$(gh api "repos/$REPO/rulesets" --jq ".[] | select(.name == \"$NAME\") | .id" || true)"
if [[ -n "$EXISTING_ID" ]]; then
  echo "$BODY" | gh api --method PUT "repos/$REPO/rulesets/$EXISTING_ID" --input - >/dev/null
  echo "Updated ruleset $NAME ($EXISTING_ID) on $REPO"
else
  echo "$BODY" | gh api --method POST "repos/$REPO/rulesets" --input - >/dev/null
  echo "Created ruleset $NAME on $REPO"
fi
echo "Required checks: ci-gate$([[ "$AI_GATE" == "true" ]] && echo ", ai-review-gate") · approvals: $APPROVALS · conversation resolution: on"
