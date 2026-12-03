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

## Documentation site

- The site source is `src/content/docs/`; generated build output under `dist/` is not source.
- The site uses pinned Astro, Starlight, and starlight-pydocs dependencies plus Griffe 2.4.1 for API extraction.
- Preserve the project Pages base path `/pysparky-vector` and the existing README homepage when changing routes.
- Build and validate with `mise install`, `mise run docs:install`, and `mise run docs:check`.
- API signatures and parameter descriptions come from `pysparky_vector/` through generated Pydocs pages.
- Do not change the MIT license or the separate CC0-1.0 notice for `.gitignore` material.
