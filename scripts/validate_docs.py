#!/usr/bin/env python3
"""Validate the static homepage and generated package API artifacts."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote, urlsplit


ROOT = Path(__file__).resolve().parents[1]
DIST = ROOT / "dist"
BASE_PATH = "/pysparky-vector"
ROUTES = (
    "/",
    "/api/",
    "/about/licensing/",
    "/about/third-party-notices/",
    "/development/documentation/",
)


def require_file(path: Path, description: str) -> bytes:
    if not path.is_file():
        raise ValueError(f"missing {description}: {path.relative_to(DIST)}")
    data = path.read_bytes()
    if not data.strip():
        raise ValueError(f"empty {description}: {path.relative_to(DIST)}")
    return data


def validate_routes() -> None:
    for route in ROUTES:
        relative = route.lstrip("/")
        page = DIST / (Path(relative) / "index.html" if relative else "index.html")
        require_file(page, f"documentation route {route}")
        print(f"route ok: {route}")

    home = require_file(DIST / "index.html", "homepage").decode()
    for heading in ("Features", "Installation", "Quick Start", "API Overview", "License"):
        if heading not in home:
            raise ValueError(f"homepage is missing the legacy README section {heading!r}")


def validate_api() -> None:
    base = DIST / "api" / "pysparky_vector"
    require_file(base / "index.html", "generated package API index")
    require_file(base / "llms.txt", "package llms.txt")
    inventory = require_file(base / "objects.inv", "Sphinx inventory")
    if not inventory.startswith(b"# Sphinx inventory version 2"):
        raise ValueError("objects.inv has an invalid Sphinx inventory header")

    symbols = json.loads(require_file(base / "symbols.json", "symbol catalog").decode())
    if symbols.get("package") != "pysparky_vector":
        raise ValueError("symbol catalog identifies the wrong package")
    if symbols.get("base") != "api/pysparky_vector" or not symbols.get("symbols"):
        raise ValueError("symbol catalog is empty or has the wrong API base")
    names = {symbol["path"] for symbol in symbols["symbols"]}
    for name in (
        "pysparky_vector.core.vector_ops.vector_distance",
        "pysparky_vector.core.vector_ops.vector_search",
    ):
        if name not in names:
            raise ValueError(f"symbol catalog is missing public export {name}")

    require_file(DIST / "api" / "pysparky_vector.md", "Markdown API output")
    revision = os.environ.get("GITHUB_SHA") or subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
    ).strip()
    source_pages = "".join(page.read_text(encoding="utf-8") for page in base.rglob("*.html"))
    expected_source = f"github.com/PySparky/pysparky-vector/blob/{revision}/"
    if expected_source not in source_pages:
        raise ValueError(f"generated API source links do not use build commit {revision}")
    print(f"API ok: pysparky_vector at {revision} ({len(names)} symbols)")


class LinkParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.hrefs: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "a":
            self.hrefs.extend(value for name, value in attrs if name == "href" and value)


def validate_internal_links() -> None:
    missing: list[str] = []
    for page in DIST.rglob("*.html"):
        parser = LinkParser()
        parser.feed(page.read_text(encoding="utf-8"))
        for href in parser.hrefs:
            parsed = urlsplit(href)
            if parsed.scheme or parsed.netloc or not parsed.path:
                continue
            path = unquote(parsed.path)
            if path == BASE_PATH:
                path = "/"
            elif path.startswith(BASE_PATH + "/"):
                path = path[len(BASE_PATH) :]
            elif path.startswith("/"):
                missing.append(f"{page.relative_to(DIST)} -> {href} (missing Pages base path)")
                continue
            candidate = DIST / path.lstrip("/") if path.startswith("/") else page.parent / path
            if path.endswith("/") or not candidate.suffix:
                candidate = candidate / "index.html"
            try:
                candidate.resolve().relative_to(DIST.resolve())
            except ValueError:
                continue
            if not candidate.is_file():
                missing.append(f"{page.relative_to(DIST)} -> {href}")

    if missing:
        raise ValueError("broken internal links:\n  " + "\n  ".join(missing[:20]))
    print("internal links ok")


def validate_search() -> None:
    require_file(DIST / "pagefind" / "pagefind.js", "Pagefind search runtime")
    if not list((DIST / "pagefind").glob("*.pf_meta")):
        raise ValueError("Pagefind search index metadata is missing")


def main() -> None:
    try:
        validate_routes()
        validate_api()
        validate_internal_links()
        validate_search()
    except (OSError, ValueError, json.JSONDecodeError) as error:
        raise SystemExit(f"documentation output validation failed: {error}") from error
    print("documentation output validation passed")


if __name__ == "__main__":
    main()
