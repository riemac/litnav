from __future__ import annotations

import asyncio

import httpx
import pytest

from litnav.fetch import DownloadError, download_pdf, pdf_candidates
from litnav.models import Identifier, Work


PDF_BYTES = b"%PDF-1.7\n1 0 obj\n<<>>\nendobj\n%%EOF\n"


def test_arxiv_identifier_prefers_canonical_arxiv_pdf(tmp_path):
    requested: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requested.append(str(request.url))
        return httpx.Response(200, headers={"Content-Type": "application/pdf"}, content=PDF_BYTES)

    work = Work(
        title="Candidate Ordering",
        doi="10.1000/order",
        arxiv_id="2302.10433",
        pdf_url="https://publisher.example/paper.pdf",
    )
    identifier = Identifier("arxiv", "2302.10433")
    destination = tmp_path / "paper.pdf"

    payload = asyncio.run(
        download_pdf(
            work,
            destination,
            identifier=identifier,
            transport=httpx.MockTransport(handler),
        )
    )

    assert pdf_candidates(work, identifier) == (
        "https://arxiv.org/pdf/2302.10433.pdf",
        "https://publisher.example/paper.pdf",
    )
    assert requested == ["https://arxiv.org/pdf/2302.10433.pdf"]
    assert payload["url"] == requested[0]
    assert destination.read_bytes() == PDF_BYTES


def test_http_redirect_is_upgraded_without_plaintext_request(tmp_path):
    requested: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requested.append(str(request.url))
        assert request.url.scheme == "https"
        if request.url.host == "doi.org":
            return httpx.Response(
                302,
                headers={"Location": "http://publisher.example/paper.pdf"},
            )
        return httpx.Response(200, headers={"Content-Type": "application/pdf"}, content=PDF_BYTES)

    work = Work(
        title="HTTPS Upgrade",
        doi="10.1000/upgrade",
        pdf_url="https://doi.org/10.1000/upgrade",
    )
    destination = tmp_path / "paper.pdf"

    payload = asyncio.run(
        download_pdf(
            work,
            destination,
            identifier=Identifier("doi", "10.1000/upgrade"),
            transport=httpx.MockTransport(handler),
        )
    )

    assert requested == [
        "https://doi.org/10.1000/upgrade",
        "https://publisher.example/paper.pdf",
    ]
    assert payload["url"] == "https://publisher.example/paper.pdf"


def test_failed_publisher_candidate_falls_back_to_arxiv(tmp_path):
    requested: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requested.append(str(request.url))
        if request.url.host == "publisher.example":
            return httpx.Response(404)
        return httpx.Response(200, headers={"Content-Type": "application/pdf"}, content=PDF_BYTES)

    work = Work(
        title="Candidate Fallback",
        doi="10.1000/fallback",
        arxiv_id="2401.00001",
        pdf_url="https://publisher.example/missing.pdf",
    )

    asyncio.run(
        download_pdf(
            work,
            tmp_path / "paper.pdf",
            identifier=Identifier("doi", "10.1000/fallback"),
            transport=httpx.MockTransport(handler),
        )
    )

    assert requested == [
        "https://publisher.example/missing.pdf",
        "https://arxiv.org/pdf/2401.00001.pdf",
    ]


def test_transient_response_retries_same_candidate(tmp_path, monkeypatch):
    calls = 0

    async def no_sleep(_: float) -> None:
        return None

    monkeypatch.setattr("litnav.fetch.asyncio.sleep", no_sleep)

    def handler(_: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(503)
        return httpx.Response(200, headers={"Content-Type": "application/pdf"}, content=PDF_BYTES)

    work = Work(title="Transient Retry", pdf_url="https://publisher.example/retry.pdf")
    asyncio.run(
        download_pdf(work, tmp_path / "paper.pdf", transport=httpx.MockTransport(handler))
    )

    assert calls == 2


def test_protocol_failure_falls_back_without_retry_delay(tmp_path, monkeypatch):
    calls = 0

    async def unexpected_sleep(_: float) -> None:
        raise AssertionError("protocol fallback should not sleep")

    monkeypatch.setattr("litnav.fetch.asyncio.sleep", unexpected_sleep)

    def handler(_: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise httpx.RemoteProtocolError("HTTP/2 connection terminated")
        return httpx.Response(200, headers={"Content-Type": "application/pdf"}, content=PDF_BYTES)

    work = Work(title="Protocol Fallback", pdf_url="https://publisher.example/protocol.pdf")
    asyncio.run(
        download_pdf(work, tmp_path / "paper.pdf", transport=httpx.MockTransport(handler))
    )

    assert calls == 2


@pytest.mark.parametrize(
    ("headers", "content", "message"),
    [
        ({"Content-Type": "text/html"}, b"not a PDF", "unsafe PDF content type"),
        (
            {"Content-Type": "application/pdf", "Content-Length": "1000"},
            PDF_BYTES,
            "configured size limit",
        ),
    ],
)
def test_invalid_pdf_does_not_leave_partial_file(tmp_path, headers, content, message):
    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(200, headers=headers, content=content)

    work = Work(title="Invalid PDF", pdf_url="https://publisher.example/invalid.pdf")
    destination = tmp_path / "paper.pdf"

    with pytest.raises(DownloadError, match=message):
        asyncio.run(
            download_pdf(
                work,
                destination,
                max_bytes=100,
                transport=httpx.MockTransport(handler),
            )
        )

    assert not destination.exists()
    assert list(tmp_path.iterdir()) == []


def test_unsafe_redirect_is_rejected_without_requesting_target(tmp_path):
    requested: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requested.append(str(request.url))
        return httpx.Response(302, headers={"Location": "ftp://publisher.example/paper.pdf"})

    work = Work(title="Unsafe Redirect", pdf_url="https://publisher.example/start")

    with pytest.raises(DownloadError, match="valid HTTPS URL"):
        asyncio.run(
            download_pdf(
                work,
                tmp_path / "paper.pdf",
                transport=httpx.MockTransport(handler),
            )
        )

    assert requested == ["https://publisher.example/start"]
