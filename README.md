# Litnav

Litnav is a fast, pipeline-friendly CLI for scholarly metadata discovery and
citation navigation. It searches documented public APIs, reconciles identifiers
in a global SQLite cache, follows bounded citation routes, and downloads PDFs
without interpreting their contents.

## Install for development

```bash
uv tool install --editable /home/hac/litnav
litnav --help
```

The executable is installed in the uv tool bin directory, normally
`~/.local/bin`, and can be called from any working directory.

## Examples

```bash
litnav paper search "cross-embodiment robot policy" --jsonl
litnav paper show arxiv:2407.15002 --json
litnav paper related arxiv:2407.15002 --ids-only
litnav graph references arxiv:2407.15002 --jsonl
litnav pdf fetch arxiv:2407.15002 --output ./papers
```

Every command and command group has its own `--help`. List output can be emitted
as compact text, JSON, JSON Lines, or identifiers only. Diagnostics are written
to stderr so stdout remains safe for `jq`, `rg`, and other Unix tools.

## Credentials

Credentials are optional, but authenticated services generally provide higher
limits:

```bash
export OPENALEX_API_KEY="..."
export SEMANTIC_SCHOLAR_API_KEY="..."
export CROSSREF_MAILTO="researcher@example.edu"
```

Litnav does not scrape Google Scholar. Its cache defaults to
`${XDG_CACHE_HOME:-~/.cache}/litnav/`.
