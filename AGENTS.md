# Repository Guidelines

This repository is empty apart from this guide and Git metadata. The following conventions are starting points for the first contributions. Update this guide as the project adopts tools and workflows.

## Project Structure

When adding the first module, follow the chosen framework’s directory conventions. If the framework leaves the layout open, use `src/` for application code, `tests/` for automated tests, and `assets/` for static files. Create each directory when it has content. Keep sample inputs under `tests/fixtures/` and use synthetic payment data.

## Local Development and Verification

No build, run, or test commands are configured yet. When introducing a toolchain, document the required runtime version and exact commands to install dependencies, start the application, build it, and run tests. Verify those steps from a clean checkout.

For now, run `git status --short` to review changed and untracked files. After staging changes, run `git diff --cached --check` to catch whitespace errors and `git diff --cached` to review the proposed commit.

## Coding Style and Naming

Use the language’s standard formatter and its default indentation. Commit shared formatting and linting configuration alongside the first source files. Choose names that describe behavior, such as `validate_payment` in a language that uses snake case.

## Testing

No test framework or coverage threshold has been established. Add tests alongside each behavior change. Follow the selected test runner’s file discovery rules and name cases after the expected outcome. For example, a payment validator might test that a missing currency code is rejected.

## Commits and Pull Requests

There is no commit history yet. Start with short, imperative subjects such as `Add payment validation tests`. Keep each commit focused on one change.

In each pull request, explain the motivation, summarize the change, and list the checks you ran and their results. Link related issues when available. Include screenshots for visible interface changes, with sensitive data removed.
