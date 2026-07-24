# Changelog

## 0.1.1 - 2026-07-24

- Made PDF retrieval resilient to stale cached URLs by selecting ordered publisher and arXiv candidates from the supplied identifier.
- Preserved HTTPS-only downloads while safely upgrading plaintext redirect targets and falling back across verified candidates.
- Added bounded transient retries, automatic HTTP/2-to-HTTP/1.1 fallback, standard proxy environment support, and refreshable cached metadata.

## 0.1.0 - 2026-07-12

- Establish the standalone Litnav CLI package and public command hierarchy.
- Add asynchronous scholarly search, identifier resolution, recommendations,
  citation navigation, global caching, BibTeX export, and safe PDF retrieval.
- Provide stable text, JSON, JSONL, and identifier-only pipeline outputs.
