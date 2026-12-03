# Third-party notices

## GitHub Python ignore template

The repository's `.gitignore` contains material from the Python template in
[`github/gitignore`](https://github.com/github/gitignore/blob/main/Python.gitignore).
The exact upstream revision used when the file was created is not recorded in
Git history. The upstream repository publishes its template material under
[CC0-1.0](https://github.com/github/gitignore/blob/main/LICENSE). That grant
continues to apply to the reused template material; the PySparky MIT license
does not replace or restrict it.

No third-party Python implementation code is vendored in the package. PySpark
is an external runtime dependency and is not included in this repository's
source or built distributions.

## Documentation site toolchain

The static site is built with these pinned direct tools. Their transitive
dependency versions are recorded in `pnpm-lock.yaml`; package licenses remain
with the upstream projects. The generated site does not include copied
third-party implementation source.

| Component | License | Source / license |
| --- | --- | --- |
| Astro 7.4.14 | MIT | [Package metadata](https://www.npmjs.com/package/astro/v/7.4.14) |
| Starlight 0.43.2 | MIT | [Package metadata](https://www.npmjs.com/package/@astrojs/starlight/v/0.43.2) |
| starlight-pydocs 0.5.1 | MIT | [Source](https://github.com/ewels/starlight-pydocs) |
| Griffe 2.4.1 | ISC | [Package metadata](https://pypi.org/project/griffe/2.4.1/) |
| Pagefind 1.6.0 | MIT | [Source and license](https://github.com/Pagefind/pagefind/tree/v1.6.0) |
