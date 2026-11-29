# Contributing

Three people work in this repo. The rules are short so they are easy to follow.

## Branch flow

1. Branch off `dev`: `git switch dev && git pull && git switch -c feat/<short-name>`.
2. Commit small, with a message that says what changed and why.
3. Run `make check` (lint + tests) before pushing. CI runs the same checks.
4. Open a pull request into `dev`. Link the issue it closes (for example `Closes #4`).
5. One approving review is required. The author does not approve their own pull request.
6. The pull request is squash-merged into `dev` once CI is green and it is approved.
7. `dev` goes to `main` with a **merge commit** (not a squash), so `main` keeps the history of what shipped.

CI checks: branch policy, lint and tests, Docker build, Terraform.

## Reviewing

- Read the diff and the CI result. Say in the review what you ran yourself and what you did not.
- Ask for changes in comments, then approve once they are done.
- Small follow-ups that do not block the merge go in a comment or a new issue.

## Local setup

```bash
make setup            # .venv from uv.lock + git hooks
make env              # creates .env; add AISSTREAM_API_KEY and AIRNOW_API_KEY
make check            # lint + tests
```

Use the repo's own tools (`.venv/bin/ruff`, `make check`), not globally installed copies, so versions match CI.

## Data

`data/` is not committed. Get the lake zip from the shared Drive, unzip it into `data/`, then see the README for the warehouse commands.
