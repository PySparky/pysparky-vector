---
title: Documentation maintenance
description: Build, validate, and publish the PySpark Vector documentation site.
---

# Documentation maintenance

The site preserves the former README-based homepage and adds an API reference
generated directly from `pysparky_vector/` with Griffe 2.4.1. The source links
in generated pages point to the build commit. API extraction parses source; it
does not start Spark or load package modules.

## Local workflow

From the repository root, install the pinned tools and Node dependencies, then
build and validate the static output:

```sh
mise install
mise run docs:install
mise run docs:check
```

`mise run docs:serve` starts a live development server. GitHub Actions checks
pull requests and pushes to `main`. A workflow dispatch from `main` publishes
a validated Pages artifact after the repository's Pages source is set to
GitHub Actions.

## Published paths

The site keeps the existing project homepage at
`https://pysparky.github.io/pysparky-vector/`. The generated API reference is
under `/api/pysparky_vector/`; its pages, symbol catalog, Sphinx inventory,
`llms.txt`, and Markdown representations are built from the same source
revision.
