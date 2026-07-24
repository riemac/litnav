from __future__ import annotations

import asyncio
import json

from litnav.cache import Cache
from litnav.cli import EXIT_OK, _resolve_many, build_parser, main
from litnav.models import Identifier, Work


def test_every_command_group_exposes_help():
    parser = build_parser()
    assert parser.prog == "litnav"

    for argv in (
        ["paper", "-h"],
        ["graph", "-h"],
        ["pdf", "-h"],
        ["export", "-h"],
        ["cache", "-h"],
    ):
        try:
            parser.parse_args(argv)
        except SystemExit as error:
            assert error.code == 0
        else:
            raise AssertionError(f"help did not exit for {argv}")


def test_pdf_fetch_accepts_refresh():
    args = build_parser().parse_args(
        ["pdf", "fetch", "arxiv:2302.10433", "--refresh", "--json"]
    )

    assert args.refresh is True


def test_cached_show_jsonl_and_bibtex_pipeline(tmp_path, capsys):
    cache_root = tmp_path / "cache"
    with Cache(cache_root / "litnav.sqlite") as cache:
        cache.upsert_work(
            Work(
                title="Pipeline Work",
                authors=("Ada Researcher",),
                year=2026,
                doi="10.1000/pipeline",
                abstract="A compact abstract.",
            )
        )

    status = main(
        [
            "--cache-dir",
            str(cache_root),
            "paper",
            "show",
            "doi:10.1000/pipeline",
            "--jsonl",
            "--include-abstracts",
        ]
    )
    output = capsys.readouterr().out.strip()
    assert status == EXIT_OK
    assert json.loads(output)["abstract"] == "A compact abstract."

    status = main(
        [
            "--cache-dir",
            str(cache_root),
            "export",
            "bibtex",
            "doi:10.1000/pipeline",
        ]
    )
    output = capsys.readouterr().out
    assert status == EXIT_OK
    assert "@misc{" in output
    assert "Pipeline Work" in output


def test_cache_stats_are_compact_json(tmp_path, capsys):
    status = main(["--cache-dir", str(tmp_path), "cache", "stats", "--json"])
    output = capsys.readouterr().out.strip()

    assert status == EXIT_OK
    assert json.loads(output) == {"downloads": 0, "result_sets": 0, "works": 0}
    assert ": " not in output


def test_batch_resolution_runs_uncached_identifiers_concurrently(tmp_path):
    active = 0
    peak = 0

    class FakeManager:
        async def resolve(self, identifier):
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            await asyncio.sleep(0.01)
            active -= 1
            return [Work(title=f"Work {identifier.value}", doi=identifier.value)], []

    async def run():
        with Cache(tmp_path / "litnav.sqlite") as cache:
            return await _resolve_many(
                cache,
                FakeManager(),
                [Identifier("doi", "10.1000/one"), Identifier("doi", "10.1000/two")],
                refresh=False,
            )

    works, errors = asyncio.run(run())
    assert errors == []
    assert len(works) == 2
    assert peak == 2
