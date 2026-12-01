# Repository instructions — PySparky Vector

Read [README.md](README.md), the API source, tests, and `PROVENANCE.md` before
changing vector metric or search behavior.

## Repository purpose and boundaries

This package provides Spark-native expressions for vector distance and
similarity. Prefer public SQL higher-order functions; do not add UDFs, Pandas,
or another PySparky package as a runtime dependency without an evidenced need.

## Project tracking and recovery

Use the single private organization-level GitHub Project for strategic work
across all PySparky repositories. Keep issues in their owning repositories and
add active strategic work when you have maintainer access. Contributors without
Project access should use issues in the owning repository; board access is not
required to contribute. Do not create another organization, repository, team,
or local Kanban board. Follow the [organization project-tracking policy](https://github.com/PySparky/.github/blob/main/CONTRIBUTING.md#project-tracking-and-recovery).
For substantial work, use a private workspace `TASK.md` checklist; do not
create remote issues for temporary steps.

## Vector API boundaries

- Define NULL, empty vector, zero norm, length mismatch, and tie-order behavior
  explicitly for each metric or search operation.
- Keep query vectors and column types validated without triggering hidden
  actions or collecting source rows.
- Use small synthetic arrays and deterministic ordering in tests and examples.
- Follow the existing test and packaging configuration; preserve the CC0-1.0
  notice for copied `.gitignore` content.
