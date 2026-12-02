# CLAUDE.md

@AGENTS.md

## Claude Code specifics

- The full standard is `docs/standards/AI-ENGINEERING-PLAYBOOK.md`. Read the relevant section
  before design, review, CI or security work instead of relying on memory.
- This repo is developed on Windows. Use the Bash tool (Git Bash) for POSIX scripts and `make`.
  Write files with the Write/Edit tools (UTF-8, no BOM), never with PowerShell `Out-File`.
- Before marking a Kiro task done, update `.kiro/specs/banking-cdc-pipeline/tasks.md`.
- Use `/code-review` on your own diff before asking the user to open a PR.
