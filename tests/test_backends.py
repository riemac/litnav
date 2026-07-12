from __future__ import annotations

import asyncio

import httpx

from litnav.backends import BackendManager
from litnav.models import Identifier


def test_concurrent_provider_search_and_related_recommendations():
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        if request.url.host == "api.openalex.org":
            return httpx.Response(
                200,
                json={
                    "results": [
                        {
                            "id": "https://openalex.org/W1",
                            "display_name": "Concurrent Work",
                            "publication_year": 2025,
                            "authorships": [{"author": {"display_name": "Ada Researcher"}}],
                            "ids": {"doi": "https://doi.org/10.1000/concurrent"},
                            "primary_location": {},
                        }
                    ]
                },
                request=request,
            )
        if request.url.path.endswith("/paper/search"):
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "paperId": "a" * 40,
                            "title": "Concurrent Work",
                            "year": 2025,
                            "authors": [{"name": "Ada Researcher"}],
                            "externalIds": {"DOI": "10.1000/concurrent"},
                        }
                    ]
                },
                request=request,
            )
        if "/recommendations/" in request.url.path:
            return httpx.Response(
                200,
                json={
                    "recommendedPapers": [
                        {
                            "paperId": "b" * 40,
                            "title": "Recommended Work",
                            "year": 2026,
                            "authors": [{"name": "Lin Scholar"}],
                            "externalIds": {},
                        }
                    ]
                },
                request=request,
            )
        if "/paper/" in request.url.path:
            return httpx.Response(
                200,
                json={
                    "paperId": "a" * 40,
                    "title": "Seed Work",
                    "year": 2025,
                    "authors": [],
                    "externalIds": {"DOI": "10.1000/seed"},
                },
                request=request,
            )
        raise AssertionError(f"unexpected request: {request.url}")

    async def run():
        transport = httpx.MockTransport(handler)
        async with BackendManager(transport=transport) as manager:
            works, errors = await manager.search("query", ["openalex", "semantic-scholar"], 10)
            related, related_errors = await manager.related(Identifier("doi", "10.1000/seed"), 5)
        return works, errors, related, related_errors

    works, errors, related, related_errors = asyncio.run(run())
    assert errors == []
    assert len(works) == 1
    assert works[0].openalex_id == "W1"
    assert works[0].s2_id == "a" * 40
    assert related_errors == []
    assert [work.title for work in related] == ["Recommended Work"]
    assert "/works" in calls
    assert "/graph/v1/paper/search" in calls
