"""Bounded asynchronous clients for documented scholarly metadata APIs."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
import os
import random
import re
from typing import Any, Awaitable, Callable
from urllib.parse import quote
import xml.etree.ElementTree as ET

import httpx

from .models import Identifier, ProviderResult, Work, clean_text, merge_results


SUPPORTED_SOURCES = ("arxiv", "openalex", "semantic-scholar", "crossref")
SOURCE_CONCURRENCY = {"arxiv": 1, "openalex": 4, "semantic-scholar": 2, "crossref": 2}


class RemoteError(RuntimeError):
    """Describe one provider failure without discarding successful peers."""

    def __init__(self, provider: str, message: str):
        super().__init__(f"{provider}: {message}")
        self.provider = provider


class AsyncHttpClient:
    """Share connection pools while enforcing global and provider-level bounds."""

    def __init__(self, *, transport: httpx.AsyncBaseTransport | None = None):
        """Create the shared HTTP/2-capable client and conservative semaphores."""

        timeout = httpx.Timeout(connect=5.0, read=30.0, write=10.0, pool=5.0)
        limits = httpx.Limits(max_connections=16, max_keepalive_connections=8)
        self.client = httpx.AsyncClient(
            timeout=timeout,
            limits=limits,
            http2=True,
            follow_redirects=True,
            transport=transport,
            headers={"User-Agent": "litnav/0.1.0 (scholarly metadata CLI)"},
        )
        self.global_limit = asyncio.Semaphore(8)
        self.provider_limits = {
            provider: asyncio.Semaphore(limit) for provider, limit in SOURCE_CONCURRENCY.items()
        }

    async def __aenter__(self) -> "AsyncHttpClient":
        """Return this reusable client for one CLI command."""

        return self

    async def __aexit__(self, *_: object) -> None:
        """Close pooled sockets deterministically after command completion."""

        await self.client.aclose()

    @staticmethod
    def _retry_delay(response: httpx.Response, attempt: int) -> float:
        """Respect Retry-After before falling back to jittered exponential delay."""

        retry_after = response.headers.get("Retry-After")
        if retry_after:
            try:
                return max(0.0, min(float(retry_after), 60.0))
            except ValueError:
                try:
                    target = parsedate_to_datetime(retry_after)
                    if target.tzinfo is None:
                        target = target.replace(tzinfo=UTC)
                    return max(0.0, min((target - datetime.now(UTC)).total_seconds(), 60.0))
                except (TypeError, ValueError, OverflowError):
                    pass
        return min(0.5 * (2**attempt) + random.uniform(0.0, 0.25), 8.0)

    async def request(self, provider: str, method: str, url: str, **kwargs: Any) -> httpx.Response:
        """Execute one bounded request with finite retries for transient failures."""

        last_error: Exception | None = None
        for attempt in range(3):
            try:
                async with self.global_limit, self.provider_limits[provider]:
                    response = await self.client.request(method, url, **kwargs)
                if response.status_code not in {429, 500, 502, 503, 504}:
                    response.raise_for_status()
                    return response
                last_error = RemoteError(
                    provider, f"HTTP {response.status_code} from {response.url}"
                )
                if attempt < 2:
                    await asyncio.sleep(self._retry_delay(response, attempt))
            except (httpx.TimeoutException, httpx.NetworkError) as error:
                last_error = error
                if attempt < 2:
                    await asyncio.sleep(min(0.5 * (2**attempt) + random.uniform(0.0, 0.25), 8.0))
            except httpx.HTTPStatusError as error:
                raise RemoteError(
                    provider, f"HTTP {error.response.status_code} from {error.request.url}"
                ) from error
        raise RemoteError(provider, str(last_error or "request failed"))


def _year(value: object) -> int | None:
    """Extract a plausible publication year from a provider date field."""

    match = re.search(r"(?:19|20)\d{2}", clean_text(value, limit=100))
    return int(match.group(0)) if match else None


def _openalex_abstract(index: object) -> str | None:
    """Restore OpenAlex's compact inverted-index abstract representation."""

    if not isinstance(index, dict):
        return None
    positions: list[tuple[int, str]] = []
    for word, raw_positions in index.items():
        if not isinstance(raw_positions, list):
            continue
        positions.extend(
            (int(position), str(word)) for position in raw_positions if isinstance(position, int)
        )
    return clean_text(" ".join(word for _, word in sorted(positions))) or None


def _openalex_work(item: dict[str, Any]) -> Work:
    """Normalize one OpenAlex work object into Litnav's provider-neutral model."""

    authors = tuple(
        clean_text(authorship.get("author", {}).get("display_name"), limit=300)
        for authorship in item.get("authorships", [])
        if isinstance(authorship, dict)
    )
    primary = item.get("primary_location") or {}
    source = primary.get("source") or {}
    openalex_id = clean_text(item.get("id"), limit=100).rsplit("/", 1)[-1]
    ids = item.get("ids") or {}
    arxiv = clean_text(ids.get("arxiv"), limit=200) or None
    return Work(
        title=item.get("display_name") or item.get("title") or "Untitled work",
        authors=authors,
        year=item.get("publication_year"),
        doi=item.get("doi"),
        arxiv_id=arxiv,
        openalex_id=openalex_id,
        abstract=_openalex_abstract(item.get("abstract_inverted_index")),
        venue=source.get("display_name"),
        url=item.get("doi") or item.get("id"),
        pdf_url=primary.get("pdf_url"),
    )


def _s2_work(item: dict[str, Any]) -> Work:
    """Normalize Semantic Scholar graph or recommendation metadata."""

    external = item.get("externalIds") or {}
    open_access = item.get("openAccessPdf") or {}
    venue = item.get("venue") or item.get("publicationVenue", {}).get("name")
    return Work(
        title=item.get("title") or "Untitled work",
        authors=tuple(
            author.get("name", "") for author in item.get("authors", []) if isinstance(author, dict)
        ),
        year=item.get("year"),
        doi=external.get("DOI"),
        arxiv_id=external.get("ArXiv"),
        s2_id=item.get("paperId"),
        abstract=item.get("abstract"),
        venue=venue,
        url=item.get("url"),
        pdf_url=open_access.get("url"),
    )


def _crossref_work(item: dict[str, Any]) -> Work:
    """Normalize one Crossref message item without trusting HTML-rich fields."""

    title_values = item.get("title") or []
    title = title_values[0] if title_values else "Untitled work"
    authors = tuple(
        " ".join(filter(None, (author.get("given"), author.get("family"))))
        for author in item.get("author", [])
        if isinstance(author, dict)
    )
    date_parts = (item.get("published") or item.get("issued") or {}).get("date-parts") or []
    year = date_parts[0][0] if date_parts and date_parts[0] else None
    containers = item.get("container-title") or []
    links = item.get("link") or []
    pdf_url = next(
        (
            link.get("URL")
            for link in links
            if isinstance(link, dict) and "pdf" in str(link.get("content-type", "")).lower()
        ),
        None,
    )
    return Work(
        title=title,
        authors=authors,
        year=year,
        doi=item.get("DOI"),
        abstract=item.get("abstract"),
        venue=containers[0] if containers else None,
        url=item.get("URL"),
        pdf_url=pdf_url,
    )


class ArxivBackend:
    """Search and resolve arXiv's documented Atom API."""

    name = "arxiv"
    endpoint = "https://export.arxiv.org/api/query"

    def __init__(self, http: AsyncHttpClient):
        self.http = http

    @staticmethod
    def _parse(xml: str) -> list[Work]:
        """Parse Atom entries while preserving abstracts and canonical PDF links."""

        root = ET.fromstring(xml)
        namespace = {
            "atom": "http://www.w3.org/2005/Atom",
            "arxiv": "http://arxiv.org/schemas/atom",
        }
        works: list[Work] = []
        for entry in root.findall("atom:entry", namespace):
            entry_id = entry.findtext("atom:id", default="", namespaces=namespace)
            arxiv_id = entry_id.rstrip("/").rsplit("/", 1)[-1]
            authors = tuple(
                author.findtext("atom:name", default="", namespaces=namespace)
                for author in entry.findall("atom:author", namespace)
            )
            doi = entry.findtext("arxiv:doi", default="", namespaces=namespace)
            works.append(
                Work(
                    title=entry.findtext(
                        "atom:title", default="Untitled work", namespaces=namespace
                    ),
                    authors=authors,
                    year=_year(entry.findtext("atom:published", default="", namespaces=namespace)),
                    doi=doi,
                    arxiv_id=arxiv_id,
                    abstract=entry.findtext("atom:summary", default="", namespaces=namespace),
                    venue=entry.findtext("arxiv:journal_ref", default="", namespaces=namespace),
                    url=f"https://arxiv.org/abs/{arxiv_id}",
                    pdf_url=f"https://arxiv.org/pdf/{arxiv_id}.pdf",
                )
            )
        return works

    async def search(self, query: str, limit: int) -> list[Work]:
        """Search arXiv title, abstract, and author-indexed text."""

        response = await self.http.request(
            self.name,
            "GET",
            self.endpoint,
            params={
                "search_query": f'all:"{query}"',
                "start": 0,
                "max_results": min(limit, 100),
                "sortBy": "relevance",
            },
        )
        return self._parse(response.text)

    async def resolve(self, identifier: Identifier) -> list[Work]:
        """Resolve arXiv identifiers; other identifier kinds are unsupported here."""

        if identifier.kind != "arxiv":
            return []
        response = await self.http.request(
            self.name, "GET", self.endpoint, params={"id_list": identifier.value}
        )
        return self._parse(response.text)


class OpenAlexBackend:
    """Search, resolve, and traverse the OpenAlex works graph."""

    name = "openalex"
    endpoint = "https://api.openalex.org/works"

    def __init__(self, http: AsyncHttpClient):
        self.http = http

    @staticmethod
    def _params() -> dict[str, str]:
        """Attach the optional API key without exposing it in output."""

        key = os.getenv("OPENALEX_API_KEY")
        return {"api_key": key} if key else {}

    async def search(self, query: str, limit: int) -> list[Work]:
        """Search OpenAlex's relevance-ranked works endpoint."""

        params = {"search": query, "per-page": min(limit, 200), **self._params()}
        response = await self.http.request(self.name, "GET", self.endpoint, params=params)
        return [_openalex_work(item) for item in response.json().get("results", [])]

    async def resolve(self, identifier: Identifier) -> list[Work]:
        """Resolve DOI, OpenAlex, or arXiv identifiers through OpenAlex."""

        if identifier.kind == "openalex":
            response = await self.http.request(
                self.name, "GET", f"{self.endpoint}/{identifier.value}", params=self._params()
            )
            return [_openalex_work(response.json())]
        filters = {
            "doi": f"doi:https://doi.org/{identifier.value}",
            "arxiv": f"locations.landing_page_url:https://arxiv.org/abs/{identifier.value}",
        }
        if identifier.kind not in filters:
            return []
        response = await self.http.request(
            self.name,
            "GET",
            self.endpoint,
            params={"filter": filters[identifier.kind], "per-page": 5, **self._params()},
        )
        return [_openalex_work(item) for item in response.json().get("results", [])]

    async def graph(self, identifier: Identifier, direction: str, limit: int) -> list[Work]:
        """Return direct OpenAlex references or citations for one resolvable work."""

        roots = await self.resolve(identifier)
        if not roots or not roots[0].openalex_id:
            return []
        root_id = roots[0].openalex_id
        if direction == "citations":
            params = {"filter": f"cites:{root_id}", "per-page": min(limit, 200), **self._params()}
            response = await self.http.request(self.name, "GET", self.endpoint, params=params)
            return [_openalex_work(item) for item in response.json().get("results", [])]
        response = await self.http.request(
            self.name, "GET", f"{self.endpoint}/{root_id}", params=self._params()
        )
        reference_ids = response.json().get("referenced_works", [])[:limit]
        if not reference_ids:
            return []
        compact_ids = [clean_text(value).rsplit("/", 1)[-1] for value in reference_ids]
        params = {
            "filter": "openalex_id:" + "|".join(compact_ids),
            "per-page": min(len(compact_ids), 200),
            **self._params(),
        }
        related = await self.http.request(self.name, "GET", self.endpoint, params=params)
        return [_openalex_work(item) for item in related.json().get("results", [])]


class SemanticScholarBackend:
    """Use Semantic Scholar graph search, traversal, and recommendations."""

    name = "semantic-scholar"
    graph_endpoint = "https://api.semanticscholar.org/graph/v1"
    recommendation_endpoint = "https://api.semanticscholar.org/recommendations/v1"
    fields = "paperId,title,authors,year,abstract,venue,url,externalIds,openAccessPdf"

    def __init__(self, http: AsyncHttpClient):
        self.http = http

    @staticmethod
    def _headers() -> dict[str, str]:
        """Attach an optional API key without persisting credential values."""

        key = os.getenv("SEMANTIC_SCHOLAR_API_KEY")
        return {"x-api-key": key} if key else {}

    @staticmethod
    def _provider_id(identifier: Identifier) -> str:
        """Translate Litnav identifiers into Semantic Scholar path identifiers."""

        prefix = {"doi": "DOI", "arxiv": "ARXIV", "corpus": "CorpusId", "s2": ""}[identifier.kind]
        return f"{prefix}:{identifier.value}" if prefix else identifier.value

    async def search(self, query: str, limit: int) -> list[Work]:
        """Search title and abstract metadata through Semantic Scholar."""

        response = await self.http.request(
            self.name,
            "GET",
            f"{self.graph_endpoint}/paper/search",
            params={"query": query, "limit": min(limit, 100), "fields": self.fields},
            headers=self._headers(),
        )
        return [_s2_work(item) for item in response.json().get("data", [])]

    async def resolve(self, identifier: Identifier) -> list[Work]:
        """Resolve DOI, arXiv, corpus, or S2 paper identifiers."""

        if identifier.kind not in {"doi", "arxiv", "corpus", "s2"}:
            return []
        response = await self.http.request(
            self.name,
            "GET",
            f"{self.graph_endpoint}/paper/{quote(self._provider_id(identifier), safe=':')}",
            params={"fields": self.fields},
            headers=self._headers(),
        )
        return [_s2_work(response.json())]

    async def graph(self, identifier: Identifier, direction: str, limit: int) -> list[Work]:
        """Return direct references or citations with embedded neighbor metadata."""

        if identifier.kind not in {"doi", "arxiv", "corpus", "s2"}:
            return []
        response = await self.http.request(
            self.name,
            "GET",
            f"{self.graph_endpoint}/paper/{quote(self._provider_id(identifier), safe=':')}/{direction}",
            params={"limit": min(limit, 1_000), "fields": self.fields},
            headers=self._headers(),
        )
        neighbor_key = "citedPaper" if direction == "references" else "citingPaper"
        return [
            _s2_work(item[neighbor_key])
            for item in response.json().get("data", [])
            if isinstance(item, dict)
            and isinstance(item.get(neighbor_key), dict)
            and item[neighbor_key].get("title")
        ]

    async def related(self, identifier: Identifier, limit: int) -> list[Work]:
        """Return provider recommendations without conflating them with citations."""

        resolved = await self.resolve(identifier)
        if not resolved or not resolved[0].s2_id:
            return []
        response = await self.http.request(
            self.name,
            "GET",
            f"{self.recommendation_endpoint}/papers/forpaper/{resolved[0].s2_id}",
            params={"limit": min(limit, 500), "fields": self.fields},
            headers=self._headers(),
        )
        return [_s2_work(item) for item in response.json().get("recommendedPapers", [])]


class CrossrefBackend:
    """Search and normalize DOI publication metadata through Crossref."""

    name = "crossref"
    endpoint = "https://api.crossref.org/works"

    def __init__(self, http: AsyncHttpClient):
        self.http = http

    @staticmethod
    def _params() -> dict[str, str]:
        """Join Crossref's polite pool when a contact address is configured."""

        mailto = os.getenv("CROSSREF_MAILTO")
        return {"mailto": mailto} if mailto else {}

    async def search(self, query: str, limit: int) -> list[Work]:
        """Search Crossref bibliographic metadata."""

        response = await self.http.request(
            self.name,
            "GET",
            self.endpoint,
            params={"query.bibliographic": query, "rows": min(limit, 1_000), **self._params()},
        )
        return [
            _crossref_work(item) for item in response.json().get("message", {}).get("items", [])
        ]

    async def resolve(self, identifier: Identifier) -> list[Work]:
        """Resolve DOI publication metadata from Crossref."""

        if identifier.kind != "doi":
            return []
        response = await self.http.request(
            self.name,
            "GET",
            f"{self.endpoint}/{quote(identifier.value, safe='')}",
            params=self._params(),
        )
        return [_crossref_work(response.json().get("message", {}))]


class BackendManager:
    """Fan out bounded provider work while preserving partial successes."""

    def __init__(self, *, transport: httpx.AsyncBaseTransport | None = None):
        """Build all provider adapters over one shared async HTTP client."""

        self.http = AsyncHttpClient(transport=transport)
        self.backends = {
            "arxiv": ArxivBackend(self.http),
            "openalex": OpenAlexBackend(self.http),
            "semantic-scholar": SemanticScholarBackend(self.http),
            "crossref": CrossrefBackend(self.http),
        }

    async def __aenter__(self) -> "BackendManager":
        """Enter the shared HTTP client lifecycle."""

        await self.http.__aenter__()
        return self

    async def __aexit__(self, *_: object) -> None:
        """Close all shared network resources."""

        await self.http.__aexit__()

    @staticmethod
    def credentials() -> dict[str, bool]:
        """Report credential presence without reading or printing secret values."""

        return {
            "openalex_api_key": bool(os.getenv("OPENALEX_API_KEY")),
            "semantic_scholar_api_key": bool(os.getenv("SEMANTIC_SCHOLAR_API_KEY")),
            "crossref_mailto": bool(os.getenv("CROSSREF_MAILTO")),
        }

    async def _capture(
        self, provider: str, operation: Callable[[], Awaitable[list[Work]]]
    ) -> tuple[str, list[Work], str | None]:
        """Convert one provider exception into data so peers continue running."""

        try:
            return provider, await operation(), None
        except (RemoteError, httpx.HTTPError, ET.ParseError, ValueError, KeyError) as error:
            return provider, [], str(error)

    async def search(
        self, query: str, sources: list[str], limit: int
    ) -> tuple[list[Work], list[str]]:
        """Search providers concurrently, then reconcile records deterministically."""

        tasks: dict[str, asyncio.Task[tuple[str, list[Work], str | None]]] = {}
        async with asyncio.TaskGroup() as group:
            for provider in sources:
                backend = self.backends[provider]
                tasks[provider] = group.create_task(
                    self._capture(provider, lambda backend=backend: backend.search(query, limit))
                )
        records: list[ProviderResult] = []
        errors: list[str] = []
        for provider in sources:
            _, works, error = tasks[provider].result()
            if error:
                errors.append(error)
            records.extend(
                ProviderResult(provider, rank, work) for rank, work in enumerate(works, start=1)
            )
        return merge_results(records, limit=limit), errors

    async def resolve(self, identifier: Identifier) -> tuple[list[Work], list[str]]:
        """Resolve one identifier through every compatible authority concurrently."""

        source_map = {
            "doi": ["crossref", "openalex", "semantic-scholar"],
            "arxiv": ["arxiv", "openalex", "semantic-scholar"],
            "openalex": ["openalex"],
            "s2": ["semantic-scholar"],
            "corpus": ["semantic-scholar"],
        }
        sources = source_map[identifier.kind]
        tasks: dict[str, asyncio.Task[tuple[str, list[Work], str | None]]] = {}
        async with asyncio.TaskGroup() as group:
            for provider in sources:
                backend = self.backends[provider]
                tasks[provider] = group.create_task(
                    self._capture(provider, lambda backend=backend: backend.resolve(identifier))
                )
        records: list[ProviderResult] = []
        errors: list[str] = []
        for provider in sources:
            _, works, error = tasks[provider].result()
            if error:
                errors.append(error)
            records.extend(
                ProviderResult(provider, rank, work) for rank, work in enumerate(works, start=1)
            )
        return merge_results(records, limit=10), errors

    async def graph(
        self, identifier: Identifier, direction: str, limit: int
    ) -> tuple[list[Work], list[str]]:
        """Merge one-hop graph neighbors from Semantic Scholar and OpenAlex."""

        sources = ["semantic-scholar", "openalex"]
        tasks: dict[str, asyncio.Task[tuple[str, list[Work], str | None]]] = {}
        async with asyncio.TaskGroup() as group:
            for provider in sources:
                backend = self.backends[provider]
                tasks[provider] = group.create_task(
                    self._capture(
                        provider,
                        lambda backend=backend: backend.graph(identifier, direction, limit),
                    )
                )
        records: list[ProviderResult] = []
        errors: list[str] = []
        for provider in sources:
            _, works, error = tasks[provider].result()
            if error:
                errors.append(error)
            records.extend(
                ProviderResult(provider, rank, work) for rank, work in enumerate(works, start=1)
            )
        return merge_results(records, limit=limit), errors

    async def related(self, identifier: Identifier, limit: int) -> tuple[list[Work], list[str]]:
        """Retrieve provider recommendations as a relation distinct from citations."""

        backend = self.backends["semantic-scholar"]
        _, works, error = await self._capture(
            "semantic-scholar", lambda: backend.related(identifier, limit)
        )
        return works[:limit], [error] if error else []
