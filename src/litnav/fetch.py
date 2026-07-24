"""Safe asynchronous PDF retrieval with bounded memory and atomic persistence."""

from __future__ import annotations

import asyncio
from hashlib import sha256
from pathlib import Path
import os
import tempfile
from urllib.parse import urljoin, urlsplit, urlunsplit

import httpx

from .models import Identifier, Work, safe_https_url


MAX_PDF_BYTES = 100 * 1024 * 1024
MAX_REDIRECTS = 8
MAX_ATTEMPTS = 3
PDF_CONTENT_TYPES = {"application/pdf", "application/x-pdf", "application/octet-stream"}
REDIRECT_STATUSES = {301, 302, 303, 307, 308}
RETRYABLE_STATUSES = {429, 500, 502, 503, 504}


class DownloadError(ValueError):
    """Raised when a PDF response is unsafe, invalid, or cannot be persisted."""


class _TransientDownloadError(RuntimeError):
    """Mark a retryable HTTP response without exposing it as a public error type."""

    def __init__(self, status_code: int, retry_after: str | None = None):
        super().__init__(f"HTTP {status_code}")
        self.retry_after = retry_after


def destination_for(work: Work, output: Path | None, cache_root: Path) -> Path:
    """Resolve an explicit file/directory target or the global PDF cache path."""

    if output is None:
        directory = cache_root / "pdfs"
        directory.mkdir(parents=True, exist_ok=True)
        return (directory / f"{work.citekey}.pdf").resolve()
    output = output.expanduser().resolve()
    if output.exists() and output.is_dir():
        return (output / f"{work.citekey}.pdf").resolve()
    if output.suffix.lower() == ".pdf":
        output.parent.mkdir(parents=True, exist_ok=True)
        return output
    output.mkdir(parents=True, exist_ok=True)
    return (output / f"{work.citekey}.pdf").resolve()


def pdf_candidates(work: Work, identifier: Identifier | None = None) -> tuple[str, ...]:
    """Order safe PDF candidates by the identifier the user explicitly supplied."""

    arxiv_url = (
        safe_https_url(f"https://arxiv.org/pdf/{work.arxiv_id}.pdf")
        if work.arxiv_id
        else None
    )
    resolved_url = safe_https_url(work.pdf_url)
    ordered = (
        (arxiv_url, resolved_url)
        if identifier and identifier.kind == "arxiv"
        else (resolved_url, arxiv_url)
    )
    return tuple(dict.fromkeys(url for url in ordered if url))


def _redirect_url(current_url: str, location: str | None) -> str | None:
    """Resolve one redirect and upgrade HTTP locations without requesting plaintext."""

    if not location:
        return None
    target = urljoin(current_url, location.strip())
    parsed = urlsplit(target)
    if parsed.scheme.casefold() == "http":
        if not parsed.hostname or parsed.username or parsed.password:
            return None
        try:
            port = parsed.port
        except ValueError:
            return None
        host = parsed.hostname
        if ":" in host and not host.startswith("["):
            host = f"[{host}]"
        if port and port != 80:
            host = f"{host}:{port}"
        target = urlunsplit(("https", host, parsed.path, parsed.query, parsed.fragment))
    return safe_https_url(target)


def _retry_delay(error: _TransientDownloadError | httpx.TransportError, attempt: int) -> float:
    """Return a short bounded retry delay, honoring numeric Retry-After values."""

    if isinstance(error, _TransientDownloadError) and error.retry_after:
        try:
            return max(0.0, min(float(error.retry_after), 10.0))
        except ValueError:
            pass
    return min(0.5 * (2**attempt), 2.0)


async def _download_once(
    client: httpx.AsyncClient,
    url: str,
    destination: Path,
    max_bytes: int,
) -> tuple[int, str, str]:
    """Follow validated redirects and atomically persist one PDF candidate."""

    current_url = url
    visited: set[str] = set()
    for redirect_count in range(MAX_REDIRECTS + 1):
        if current_url in visited:
            raise DownloadError("PDF redirect loop detected")
        visited.add(current_url)

        async with client.stream(
            "GET", current_url, headers={"User-Agent": "litnav/0.1.1"}
        ) as response:
            if response.status_code in REDIRECT_STATUSES:
                if redirect_count == MAX_REDIRECTS:
                    raise DownloadError("PDF redirect limit exceeded")
                next_url = _redirect_url(current_url, response.headers.get("Location"))
                if not next_url:
                    raise DownloadError("PDF redirect target must be a valid HTTPS URL")
                current_url = next_url
                continue
            if response.status_code in RETRYABLE_STATUSES:
                raise _TransientDownloadError(
                    response.status_code, response.headers.get("Retry-After")
                )
            try:
                response.raise_for_status()
            except httpx.HTTPStatusError as error:
                raise DownloadError(
                    f"HTTP {response.status_code} from {response.url}"
                ) from error

            content_type = (
                response.headers.get("Content-Type", "").split(";", 1)[0].strip().lower()
            )
            if content_type and content_type not in PDF_CONTENT_TYPES:
                raise DownloadError(f"unsafe PDF content type: {content_type}")
            announced = response.headers.get("Content-Length")
            if announced:
                try:
                    announced_size = int(announced)
                except ValueError as error:
                    raise DownloadError("invalid PDF Content-Length") from error
                if announced_size > max_bytes:
                    raise DownloadError("PDF exceeds the configured size limit")

            digest = sha256()
            size = 0
            prefix = bytearray()
            temporary: Path | None = None
            try:
                with tempfile.NamedTemporaryFile(
                    "wb", dir=destination.parent, delete=False
                ) as handle:
                    temporary = Path(handle.name)
                    async for chunk in response.aiter_bytes(chunk_size=64 * 1024):
                        size += len(chunk)
                        if size > max_bytes:
                            raise DownloadError("PDF exceeds the configured size limit")
                        prefix.extend(chunk[: max(0, 1_024 - len(prefix))])
                        digest.update(chunk)
                        handle.write(chunk)
                    handle.flush()
                    os.fsync(handle.fileno())
                if size == 0:
                    raise DownloadError("PDF response body is empty")
                if b"%PDF-" not in prefix:
                    raise DownloadError("PDF signature was not found near the start of the response")
                os.replace(temporary, destination)
                temporary = None
                return size, digest.hexdigest(), current_url
            finally:
                if temporary is not None:
                    temporary.unlink(missing_ok=True)
    raise DownloadError("PDF redirect limit exceeded")


async def _download_candidate(
    url: str,
    destination: Path,
    max_bytes: int,
    *,
    transport: httpx.AsyncBaseTransport | None,
) -> tuple[int, str, str]:
    """Retry one candidate and downgrade HTTP/2 transport failures to HTTP/1.1."""

    timeout = httpx.Timeout(connect=5.0, read=60.0, write=10.0, pool=5.0)
    last_error: Exception | None = None
    for http2 in (True, False):
        for attempt in range(MAX_ATTEMPTS):
            try:
                async with httpx.AsyncClient(
                    timeout=timeout,
                    follow_redirects=False,
                    http2=http2,
                    transport=transport,
                    trust_env=True,
                ) as client:
                    return await _download_once(client, url, destination, max_bytes)
            except httpx.ProtocolError as error:
                last_error = error
                break
            except (httpx.TransportError, _TransientDownloadError) as error:
                last_error = error
                if attempt < MAX_ATTEMPTS - 1:
                    await asyncio.sleep(_retry_delay(error, attempt))
                    continue
                break
            except OSError as error:
                raise DownloadError(str(error)) from error
    raise DownloadError(str(last_error or "PDF request failed")) from last_error


async def download_pdf(
    work: Work,
    destination: Path,
    *,
    identifier: Identifier | None = None,
    force: bool = False,
    max_bytes: int = MAX_PDF_BYTES,
    transport: httpx.AsyncBaseTransport | None = None,
) -> dict[str, object]:
    """Try ordered HTTPS candidates while streaming one validated PDF to disk."""

    if destination.exists() and not force:
        raise DownloadError(f"PDF already exists: {destination}")
    if not 1 <= max_bytes <= MAX_PDF_BYTES:
        raise DownloadError(f"max bytes must be between 1 and {MAX_PDF_BYTES}")
    candidates = pdf_candidates(work, identifier)
    if not candidates:
        raise DownloadError("no validated HTTPS PDF URL is available")

    destination.parent.mkdir(parents=True, exist_ok=True)
    failures: list[str] = []
    for url in candidates:
        try:
            size, digest, final_url = await _download_candidate(
                url, destination, max_bytes, transport=transport
            )
            return {
                "bytes": size,
                "path": str(destination),
                "sha256": digest,
                "url": final_url,
                "work": work.to_dict(include_abstract=False),
            }
        except DownloadError as error:
            failures.append(f"{url}: {error}")
    raise DownloadError("all PDF candidates failed: " + "; ".join(failures))
