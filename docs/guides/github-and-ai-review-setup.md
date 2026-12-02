# GitHub, CodeRabbit and AI review gate: setup and daily use

This guide sets up the merge pipeline for this repository (and any repository that copies
`.github/`): CI, a custom Claude-based review gate that posts inline comments and blocks merges,
CodeRabbit as a second conversational reviewer, and branch rules that enforce all of it.

## How the pieces fit

```mermaid
flowchart LR
    PR["Pull request<br/>opened / pushed"] --> CI["ci.yml<br/>pre-commit · gitleaks · ruff · mypy<br/>pytest · compose/Docker/workflow lint"]
    PR --> AI["ai-review.yml<br/>Claude review → inline comments<br/>sensitive-area labels → gate"]
    PR --> CR["CodeRabbit app<br/>summary + conversational review"]
    CI --> G1{{"ci-gate"}}
    AI --> G2{{"ai-review-gate"}}
    G1 & G2 --> RS["Ruleset on main<br/>required checks + all conversations resolved"]
    RS --> M["Squash merge"]
```

| Requirement you asked for | Where it is implemented |
|---|---|
| AI reviewer on every PR | `.github/workflows/ai-review.yml` → `.github/actions/ai-review/` |
| Logic errors, edge cases, N+1, SQL injection, business logic, security, performance | Reviewer prompt: `.github/actions/ai-review/prompt.md` |
| Ignore style preferences | Prompt "What you must NOT report"; CodeRabbit `path_instructions` |
| Inline comments you confirm before merging | Review comments on diff lines + ruleset "require conversation resolution" |
| Flag auth, payments, data deletion | Deterministic detection in `review.py` → `sensitive:*` labels → gate requires `ai-review:human-verified` |
| Catch what breaks in production, not lint | Severity model: only critical/high block; low-confidence findings are dropped |
| PR cannot merge until AI review passes | `ai-review-gate` is a required status check; it fails closed on errors |

## One-time setup

### 1. Create the repository and push `main`

```bash
gh repo create banking-cdc-pipeline --public --source . --remote origin --push
```

Use `--private` if you prefer, but note step 5: rulesets on private repositories need GitHub Pro.

### 2. Add the Anthropic API key

Create a key at https://console.anthropic.com (Settings → API keys), set a monthly spend limit
there, then:

```bash
gh secret set ANTHROPIC_API_KEY          # paste the key when prompted
```

Optional repository variables (defaults shown):

```bash
gh variable set AI_REVIEW_MODEL  --body claude-opus-5-5   # or claude-sonnet-5-5 for lower cost
gh variable set AI_REVIEW_EFFORT --body high              # low | medium | high | xhigh | max
```

### 3. Install CodeRabbit

1. Open https://github.com/apps/coderabbitai and click **Install**.
2. Choose **Only select repositories** → `banking-cdc-pipeline`.
3. Sign in at https://app.coderabbit.ai with GitHub. Public repositories are free on the Pro tier;
   private repositories need a paid seat.
4. The repository's `.coderabbit.yaml` configures it: assertive profile, no style comments,
   banking-specific path instructions, and it requests changes on blocking issues.

CodeRabbit's approval does **not** satisfy required human approvals (GitHub ignores app
approvals for that rule), which is why the merge gate is the custom `ai-review-gate` check.

### 4. Create labels

```bash
scripts/github/create-labels.sh
```

### 5. Apply branch rules

```bash
APPROVALS=0 scripts/github/apply-ruleset.sh     # solo maintainer
APPROVALS=1 CODE_OWNERS=true scripts/github/apply-ruleset.sh   # once you have a second reviewer
```

The ruleset on `main` blocks deletion and force-push, requires a PR, requires `ci-gate` and
`ai-review-gate`, requires branches to be up to date, requires **every review conversation to be
resolved**, and allows only squash merges.

> Why `APPROVALS=0` when you are alone: GitHub never lets an author approve their own PR, so
> requiring one approval would block every merge. The AI gate and conversation resolution still
> apply.

### 6. Turn on GitHub's built-in security

Settings → Code security: enable **Dependabot alerts**, **Dependabot security updates**,
**Secret scanning** with **Push protection**, and **CodeQL** default setup (free for public repos).

### 7. Prove it works

```bash
git switch -c test/ai-gate
# Introduce an obvious defect, e.g. build SQL with an f-string in src/, or remove a balance check
git commit -am "test: deliberate defect for AI gate" && git push -u origin test/ai-gate
gh pr create --fill
```

Expected: inline comments on the defect, a summary comment with the gate status, a failing
`ai-review-gate`, and the merge button disabled. Close the PR afterwards.

## Daily use

1. Open a PR. Within a few minutes you get CodeRabbit's walkthrough and the AI gate's inline
   comments plus one summary comment (updated in place on every push).
2. For each inline comment:
   - **Real issue:** fix it and push. The new commit is re-reviewed (only files that changed).
   - **False positive:** reply with your reasoning, resolve the conversation; a maintainer then
     adds `ai-review:override`.
3. If the PR touches a sensitive area (`sensitive:*` labels), read those changes yourself and add
   `ai-review:human-verified`.
4. Resolve every conversation. Merge (squash) once all checks are green.

Both control labels are removed automatically on the next push, because they refer to the code
that was reviewed. Labels only count when added by an admin or maintainer.

## Cost and limits

- A typical 200-400 line PR costs roughly USD 0.10-0.40 per review run on Claude Opus 5.5
  ($4 / $20 per million input/output tokens); later pushes re-review only changed files. Switch
  to `claude-sonnet-5-5` to roughly halve the cost.
- The static system prompt and project context are prompt-cached between batches.
- Very large PRs are split into batches (`max-diff-chars`); a single file diff above the limit
  fails the gate with "split this PR", which is deliberate.
- Lockfiles, images, Parquet and `data/` are not sent to the model.

## Security model

| Risk | Mitigation |
|---|---|
| A fork PR steals the API key | `pull_request` trigger: forks get no secrets; the gate fails closed and asks a maintainer |
| A PR modifies the reviewer or its rules to pass itself | Reviewer code is checked out from the **base** commit; `AGENTS.md` context is read from the base commit |
| Prompt injection in code or PR text | Prompt treats PR content as data and reports injection attempts as critical findings |
| A contributor adds the override label | Labels count only if the last person to add them is an admin/maintainer |
| Someone fakes the state comment | Only comments by `github-actions[bot]` are read as state |
| API outage or model refusal | Gate fails closed with the reason; re-run the job or override after manual review |

Changes to `.github/actions/ai-review/` take effect only after they merge into `main`.

## Alternatives you can swap in

- **anthropics/claude-code-action**: Claude Code running inside Actions; good for interactive
  `@claude` requests on PRs. Less deterministic as a gate than this action's schema-validated
  output.
- **GitHub Copilot code review**: add Copilot as a reviewer; reads `.github/copilot-instructions.md`.
  Not a blocking gate on its own.
- **Semgrep / CodeQL**: rule-based SAST. Complements, never replaces, the AI review.

## Troubleshooting

| Symptom | Fix |
|---|---|
| `ai-review-gate` says "has not completed for the current commit" | The review job was cancelled by a newer push or failed; re-run the latest workflow |
| "ANTHROPIC_API_KEY is not available" | Secret missing, or the PR comes from a fork |
| Required check never appears in the ruleset picker | The check must have run once; open any PR first |
| Inline comment shown only in the summary | The model pointed at a line outside the diff; it still counts toward the gate |
| CodeRabbit silent | App not installed on this repository, or the PR is a draft |
