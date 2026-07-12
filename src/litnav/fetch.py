"""Safe asynchronous PDF retrieval with bounded memory and atomic persistence."""

from __future__ import annotations

from hashlib import sha256
from pathlib import Path
import os
import tempfile

import httpx

from .models import Work, safe_https_url


MAX_PDF_BYTES = 100 * 1024 * 1024
PDF_CONTENT_TYPES = {"application/pdf", "application/x-pdf", "application/octet-stream"}


class DownloadError(ValueError):
    """Raised when a PDF response is unsafe, invalid, or cannot be persisted."""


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


async def download_pdf(
    work: Work,
    destination: Path,
    *,
    force: bool = False,
    max_bytes: int = MAX_PDF_BYTES,
) -> dict[str, object]:
    """Stream one validated HTTPS PDF while incrementally computing SHA-256."""

    if destination.exists() and not force:
        raise DownloadError(f"PDF already exists: {destination}")
    if not 1 <= max_bytes <= MAX_PDF_BYTES:
        raise DownloadError(f"max bytes must be between 1 and {MAX_PDF_BYTES}")
    url = work.pdf_url or (f"https://arxiv.org/pdf/{work.arxiv_id}.pdf" if work.arxiv_id else None)
    url = safe_https_url(url)
    if not url:
        raise DownloadError("no validated HTTPS PDF URL is available")

    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary: Path | None = None
    timeout = httpx.Timeout(connect=5.0, read=60.0, write=10.0, pool=5.0)
    try:
        async with httpx.AsyncClient(timeout=timeout, follow_redirects=True, http2=True) as client:
            async with client.stream(
                "GET", url, headers={"User-Agent": "litnav/0.1.0"}
            ) as response:
                response.raise_for_status()
                if any(not safe_https_url(str(item.url)) for item in [*response.history, response]):
                    raise DownloadError("PDF redirect chain must remain HTTPS")
                content_type = (
                    response.headers.get("Content-Type", "").split(";", 1)[0].strip().lower()
                )
                if content_type and content_type not in PDF_CONTENT_TYPES:
                    raise DownloadError(f"unsafe PDF content type: {content_type}")
                announced = response.headers.get("Content-Length")
                if announced and int(announced) > max_bytes:
                    raise DownloadError("PDF exceeds the configured size limit")

                digest = sha256()
                size = 0
                prefix = bytearray()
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
        return {
            "bytes": size,
            "path": str(destination),
            "sha256": digest.hexdigest(),
            "url": url,
            "work": work.to_dict(include_abstract=False),
        }
    except (httpx.HTTPError, OSError, ValueError) as error:
        if isinstance(error, DownloadError):
            raise
        raise DownloadError(str(error)) from error
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
