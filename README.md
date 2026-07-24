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

## PDF networking

PDF downloads honor the standard `HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY`, and `NO_PROXY` environment variables. Transparent TUN routing requires no Litnav configuration. Downloads remain HTTPS-only: when a publisher redirects through an HTTP URL, Litnav tries the HTTPS-equivalent target without making a plaintext request, then falls back to another known PDF source. HTTP/2 transport failures automatically retry over HTTP/1.1.

Candidate order follows the supplied identifier. An `arxiv:` request prefers the canonical arXiv PDF; DOI, OpenAlex, and Semantic Scholar requests prefer their resolved publisher or open-access URL and use arXiv as a fallback when available. Use `litnav pdf fetch <identifier> --refresh` to replace stale cached metadata before downloading.
