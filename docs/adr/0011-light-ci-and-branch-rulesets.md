# ADR 0011: Two light CI checks and branch rulesets

**Status:** accepted · **Date:** 2026-12

## Context
Changes move from `dev` to `staging` to `main` by pull request, and a broken DAG or a committed secret should be caught before it reaches a shared branch. Heavy test setups (a database loaded with sample data) cost more effort than this learning project warrants.

## Options considered
- **Two quick checks, "project loads" and "secret scan", required by branch rulesets** (chosen).
- Full CI with lint, type checks, unit tests and a dbt build on a sample database: strongest, but much more to build and maintain.
- No CI, rely on discipline: nothing to maintain, but nothing catches a slip.
- An upgrade test (build the old version, then the new one, on an empty database): catches changes that break against existing tables, but is complex to set up.

## Decision
`.github/workflows/ci.yml` runs on pull requests to `staging` and `main`. `project-loads` installs the locked dependencies, runs `dbt deps` and `dbt parse` with dummy variables, and imports every DAG. `secret-scan` runs gitleaks. Both are required checks. The repository is public so that rulesets (no direct push, no force-push, no deletion, merge commits only) are available on the free plan.

## Rationale
- Both checks are quick, need no database or credentials, and cover the mistakes that actually happened: broken YAML, bad imports and wrong references.
- Problems that appear only against existing tables are caught by running the pipeline on `staging`, which holds the previous version's tables.
- Rulesets make the pull-request flow enforced rather than a habit.

## Trade-offs
- No lint, no type checks and no unit tests for the Python code; they are known gaps.
- Data-dependent failures (for example a test that fails only at one simulated date) appear only when a pipeline run reaches them.
- A public repository means everything committed, including history, is visible; the history was scanned for secrets first.
