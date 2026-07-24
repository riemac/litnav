from __future__ import annotations

from litnav.cache import Cache
from litnav.models import Identifier, ProviderResult, Work, merge_results, parse_identifier


def test_identifier_parsing_and_cross_provider_merge():
    doi = parse_identifier("https://doi.org/10.1000/Example")
    arxiv = parse_identifier("arXiv:2407.15002v2")

    assert doi == Identifier("doi", "10.1000/example")
    assert arxiv == Identifier("arxiv", "2407.15002")

    records = [
        ProviderResult(
            "arxiv",
            1,
            Work(
                title="A Shared Paper",
                authors=("Ada Researcher",),
                year=2025,
                arxiv_id="2501.00001",
                abstract="Short abstract.",
            ),
        ),
        ProviderResult(
            "crossref",
            1,
            Work(
                title="A Shared Paper",
                authors=("Ada Researcher", "Lin Scholar"),
                year=2026,
                doi="10.1000/shared",
                abstract="A longer and more authoritative abstract.",
            ),
        ),
    ]

    works = merge_results(records, limit=10)
    assert len(works) == 1
    assert works[0].doi == "10.1000/shared"
    assert works[0].arxiv_id == "2501.00001"
    assert len(works[0].authors) == 2


def test_global_cache_reconciles_identifiers_and_result_sets(tmp_path):
    path = tmp_path / "cache" / "litnav.sqlite"
    first = Work(title="Cache Work", authors=("Ada Researcher",), year=2025, arxiv_id="2501.12345")
    second = Work(title="Cache Work", authors=("Ada Researcher",), year=2026, doi="10.1000/cache")

    with Cache(path) as cache:
        cache.put_result_set("search:key", "search", [first, second])
        cached = cache.get_result_set("search:key", ttl_hours=24)

        assert cached is not None
        assert len(cached) == 1
        # Result-set insertion occurs sequentially; the second metadata record
        # bridges into the first row after title/year reconciliation.
        resolved = cache.get_work(Identifier("doi", "10.1000/cache"))
        assert resolved is not None
        assert resolved[1].arxiv_id == "2501.12345"
        assert cache.stats()["works"] == 1


def test_cache_refresh_prefers_incoming_pdf_url(tmp_path):
    with Cache(tmp_path / "litnav.sqlite") as cache:
        cache.upsert_work(
            Work(
                title="Refreshable PDF",
                doi="10.1000/refresh",
                arxiv_id="2501.00002",
                pdf_url="https://doi.org/10.1000/refresh",
            )
        )
        cache.upsert_work(
            Work(
                title="Refreshable PDF",
                doi="10.1000/refresh",
                arxiv_id="2501.00002",
                pdf_url="https://arxiv.org/pdf/2501.00002.pdf",
            ),
            prefer_incoming=True,
        )
        cached = cache.get_work(Identifier("arxiv", "2501.00002"))

    assert cached is not None
    assert cached[1].pdf_url == "https://arxiv.org/pdf/2501.00002.pdf"
