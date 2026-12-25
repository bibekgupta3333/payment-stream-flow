# Repository Guidelines

## Scope and structure

This repository contains a Python payment lakehouse. Start at [README.md](README.md) and [WBS.md](WBS.md). Keep technical designs under `docs/` and number new decision records sequentially. Use [the Python layout](docs/engineering.md) for new code. Keep HTTP endpoints under `apps/`, data processing under `jobs/`, reusable contracts under `shared/`, tests under `tests/`, Airflow definitions under `dags/` and local tools under `scripts/` and deployment assets under `infra/`.

## Development and verification

Run the offline tests described in README.md. Check relative Markdown links and run `git diff --cached --check` before committing. Compare event names, units, timestamps and deletion semantics across documents.

For Python work, use four spaces, type annotations, PascalCase classes and snake_case methods. Prefer constructor injection for external clients and keep transformations deterministic. Use Ruff and pytest. Name tests `test_*.py` and cover late changes, retries, malformed values and failed publication before adding new features.

## Commits and review

Use short imperative subjects. Check author and committer identities before publishing. Keep each phase in its own pull request with logical commits. Update CHANGELOG.md, MEMORY.md and WBS.md together. Describe scope, checks, open risks and relevant issues. Include screenshots for interface changes and redacted evidence for operational claims.

Apply the WBS review rubric. Assign parallel contributors distinct files and reconcile shared contracts before merging. Never commit card data, credentials, local Terraform state or downloaded datasets. Treat any EKS deployment as separate from planning. Document unverified assumptions and avoid reporting target metrics as observed outcomes.
