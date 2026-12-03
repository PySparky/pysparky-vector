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
pull requests and pushes to `main`. Pushes to `main` publish a validated Pages
artifact; a workflow dispatch from `main` is available for manual redeployment.

## Published paths

The site keeps the existing project homepage at
`https://pysparky.github.io/pysparky-vector/`. The generated API reference is
under `/api/pysparky_vector/`; its pages, symbol catalog, Sphinx inventory,
`llms.txt`, and Markdown representations are built from the same source
revision.
