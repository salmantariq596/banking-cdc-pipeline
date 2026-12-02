# GitHub, CodeRabbit and AI review: setup and daily use

This guide sets up the merge pipeline for this repository (and any repository that copies
`.github/`). There are two modes:

- **Free (default, active here):** CI plus CodeRabbit. CodeRabbit posts inline review comments,
  and the ruleset's "require conversation resolution" means you must fix or answer every comment
  before the merge button unlocks.
- **Paid gate (optional):** adds a custom Claude reviewer (`.github/actions/ai-review/`) that
  becomes a required check, fails on critical/high findings, and forces human sign-off on
  sensitive areas. Costs roughly USD 0.10-0.40 per PR update.

## How the pieces fit

```mermaid
flowchart LR
    PR["Pull request<br/>opened / pushed"] --> CI["ci.yml<br/>pre-commit · gitleaks · ruff · mypy<br/>pytest · compose/Docker/workflow lint"]
    PR --> CR["CodeRabbit app (free)<br/>summary + inline comments"]
    PR --> CQ["CodeQL (free)<br/>security scanning"]
    PR -.optional.-> AI["ai-review.yml (paid)<br/>Claude review → gate"]
    CI --> G1{{"ci-gate"}}
    CR --> CV["Every conversation resolved"]
    G1 & CV --> RS["Ruleset on main"]
    AI -.when enabled.-> RS
    RS --> M["Squash merge"]
```

| Requirement | Free mode | Paid gate adds |
|---|---|---|
| AI reviewer on every PR | CodeRabbit (`.coderabbit.yaml`) | Claude reviewer with your own prompt |
| Logic, edge cases, N+1, SQL injection, business logic, security, performance | CodeRabbit `path_instructions` | `.github/actions/ai-review/prompt.md` |
| Ignore style preferences | `tone_instructions` and `path_instructions` | Prompt "What you must NOT report" |
| Inline comments you confirm before merging | Ruleset: require conversation resolution | Same |
| Flag auth, payments, data deletion | CodeRabbit is instructed to call these out | Deterministic `sensitive:*` labels plus required `ai-review:human-verified` |
| PR cannot merge until review passes | The `CodeRabbit` check must finish (the review exists) and every comment must be resolved | `ai-review-gate` fails on critical/high findings, fails closed |

Limit of free mode: CodeRabbit's check turns green when its review is complete, not when the
code is clean, and GitHub does not count app reviews toward required approvals. The enforcement
is the pair of rules: the `CodeRabbit` check is required (so the review must exist) and every
conversation must be resolved (so you must answer every finding).

## One-time setup (free mode)

### 1. Create the repository and push `main`

```bash
gh repo create banking-cdc-pipeline --public --source . --remote origin --push
```

Rulesets on private repositories need GitHub Pro; public repositories are free.

### 2. Install CodeRabbit

1. Open https://github.com/apps/coderabbitai, click **Install**, choose **Only select
   repositories**, and pick the repository.
2. Sign in at https://app.coderabbit.ai with GitHub. Public repositories are free.
3. `.coderabbit.yaml` configures it: assertive profile, no style comments, banking-specific
   path instructions, and it requests changes on blocking issues.
4. CodeRabbit reviews new pushes automatically. To review an existing PR, comment
   `@coderabbitai review`.

### 3. Create labels and apply branch rules

```bash
scripts/github/create-labels.sh
APPROVALS=0 scripts/github/apply-ruleset.sh                    # solo maintainer
APPROVALS=1 CODE_OWNERS=true scripts/github/apply-ruleset.sh   # once you have a second reviewer
```

The ruleset on `main` blocks deletion and force-push, requires a PR, requires the `ci-gate` and
`CodeRabbit` checks (each pinned to the app that produces it), requires branches to be up to
date, requires **every review conversation to be resolved**, and allows only squash merges.
Re-running the script keeps existing approval and code-owner settings unless you pass new ones.

> Why `APPROVALS=0` when you are alone: GitHub never lets an author approve their own PR, so
> requiring one approval would block every merge.

### 4. Turn on GitHub's built-in security

Settings → Code security: enable **Dependabot alerts**, **Dependabot security updates**,
**Secret scanning** with **Push protection**, and **CodeQL** default setup (free for public repos).

## Daily use (free mode)

1. Open a PR. CodeRabbit posts a walkthrough and inline comments within a few minutes.
2. For each comment:
   - **Real issue:** fix it and push. CodeRabbit re-reviews the new commit.
   - **False positive:** reply with your reasoning (CodeRabbit learns from replies), then resolve
     the conversation.
3. If the PR touches auth, permissions, money movement, data deletion, migrations, crypto/PII or
   CI/CD, read those changes yourself; the PR template checklist asks you to tick them.
4. Merge (squash) once `ci-gate` and `CodeRabbit` are green and every conversation is resolved.
   If the `CodeRabbit` check never appears (for example the PR was opened as a draft), comment
   `@coderabbitai review`.

Useful CodeRabbit commands in a PR comment: `@coderabbitai review` (re-review),
`@coderabbitai full review` (from scratch), `@coderabbitai resolve` (resolve its comments after
you have addressed them), `@coderabbitai pause` / `resume`.

## Optional: enable the paid Claude gate

1. Create a key at https://console.anthropic.com (set a monthly spend limit there) and run:

   ```bash
   gh secret set ANTHROPIC_API_KEY
   gh variable set AI_REVIEW_ENABLED --body true
   gh variable set AI_REVIEW_MODEL  --body claude-opus-5-5   # optional; claude-sonnet-5-5 is cheaper
   gh variable set AI_REVIEW_EFFORT --body high              # optional
   ```

2. Make it required. The script reads `AI_REVIEW_ENABLED`, keeps your existing approval and
   code-owner settings, and refuses to require the gate while the workflow is disabled:

   ```bash
   scripts/github/apply-ruleset.sh
   ```

   PRs opened before you enabled the gate carry a *skipped* `ai-review-gate` check, and GitHub
   treats skipped as passing. The script lists open PRs; push a commit to each (or close and
   reopen it) so the review actually runs.

3. Daily use with the gate: blocking (critical/high) findings fail the check. Fix and push, or
   reply to each comment and add `ai-review:override` as a maintainer. PRs with `sensitive:*`
   labels need your `ai-review:human-verified` label. Both labels are removed on every new push,
   and they only count when added by an admin or maintainer.

To prove it works, open a PR with a deliberate defect (for example SQL built with an f-string)
and confirm the inline comment appears and the merge button stays disabled.

The sections below describe the paid gate.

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
