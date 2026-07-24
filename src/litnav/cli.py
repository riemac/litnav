"""Pipeline-safe command-line interface for Litnav's scholarly data primitives."""

from __future__ import annotations

import argparse
import asyncio
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import sys
from typing import Sequence

from . import __version__
from .backends import BackendManager, SUPPORTED_SOURCES
from .cache import Cache, default_cache_root
from .exports import ExportError, bibtex, write_atomic
from .fetch import DownloadError, download_pdf, destination_for
from .models import Identifier, ValidationError, Work, clean_text, parse_identifier


EXIT_OK = 0
EXIT_EMPTY = 1
EXIT_USAGE = 2
EXIT_REMOTE = 3
EXIT_LOCAL = 4
CACHE_TTL_HOURS = 24


def _output_options(parser: argparse.ArgumentParser, *, abstracts: bool = False) -> None:
    """Add mutually exclusive, pipeline-stable result formats to one leaf command."""

    formats = parser.add_mutually_exclusive_group()
    formats.add_argument("--json", action="store_true", help="emit one stable JSON object")
    formats.add_argument(
        "--jsonl", action="store_true", help="emit one compact JSON object per work"
    )
    formats.add_argument(
        "--ids-only", action="store_true", help="emit one canonical identifier per line"
    )
    if abstracts:
        parser.add_argument(
            "--include-abstracts", action="store_true", help="include abstracts in output"
        )


def _identifier_input(parser: argparse.ArgumentParser, *, plural: bool = True) -> None:
    """Add positional identifiers plus explicit stdin batching support."""

    parser.add_argument("identifiers" if plural else "identifier", nargs="*" if plural else None)
    if plural:
        parser.add_argument(
            "--stdin", action="store_true", help="read additional identifiers, one per line"
        )


def build_parser() -> argparse.ArgumentParser:
    """Construct the complete nested command tree without importing network state."""

    parser = argparse.ArgumentParser(
        prog="litnav",
        description="Fast, composable scholarly metadata and citation navigation",
    )
    parser.add_argument("--version", action="version", version=f"litnav {__version__}")
    parser.add_argument(
        "--cache-dir",
        type=Path,
        default=default_cache_root(),
        help="global cache directory (default: %(default)s)",
    )
    commands = parser.add_subparsers(dest="command", required=True)

    paper = commands.add_parser("paper", help="search, inspect, and recommend papers")
    paper_commands = paper.add_subparsers(dest="paper_command", required=True)
    search = paper_commands.add_parser("search", help="search and deduplicate scholarly metadata")
    search.add_argument("query")
    search.add_argument("--sources", default=",".join(SUPPORTED_SOURCES))
    search.add_argument("--limit", type=int, default=20)
    search.add_argument("--refresh", action="store_true")
    _output_options(search, abstracts=True)
    show = paper_commands.add_parser("show", help="resolve canonical metadata for identifiers")
    _identifier_input(show)
    show.add_argument("--refresh", action="store_true")
    _output_options(show, abstracts=True)
    related = paper_commands.add_parser("related", help="retrieve provider-recommended papers")
    _identifier_input(related, plural=False)
    related.add_argument("--limit", type=int, default=20)
    related.add_argument("--refresh", action="store_true")
    _output_options(related, abstracts=True)

    graph = commands.add_parser("graph", help="navigate direct citation relationships")
    graph_commands = graph.add_subparsers(dest="graph_command", required=True)
    for name, help_text in (
        ("references", "list works referenced by one paper"),
        ("citations", "list works that cite one paper"),
        ("expand", "merge selected one-hop citation directions"),
    ):
        command = graph_commands.add_parser(name, help=help_text)
        _identifier_input(command, plural=False)
        command.add_argument("--limit", type=int, default=20)
        command.add_argument("--refresh", action="store_true")
        if name == "expand":
            command.add_argument(
                "--direction", choices=("references", "citations", "both"), default="both"
            )
        _output_options(command, abstracts=True)

    pdf = commands.add_parser("pdf", help="download validated PDFs without interpreting them")
    pdf_commands = pdf.add_subparsers(dest="pdf_command", required=True)
    fetch = pdf_commands.add_parser("fetch", help="stream one paper PDF to disk")
    _identifier_input(fetch, plural=False)
    fetch.add_argument("--output", type=Path)
    fetch.add_argument("--refresh", action="store_true")
    fetch.add_argument("--force", action="store_true")
    fetch.add_argument("--max-bytes", type=int, default=100 * 1024 * 1024)
    fetch.add_argument("--json", action="store_true")

    export = commands.add_parser("export", help="export explicitly selected cached metadata")
    export_commands = export.add_subparsers(dest="export_command", required=True)
    bib = export_commands.add_parser("bibtex", help="export selected identifiers as BibTeX")
    _identifier_input(bib)
    bib.add_argument("--output", type=Path)

    cache = commands.add_parser("cache", help="inspect and prune global cached metadata")
    cache_commands = cache.add_subparsers(dest="cache_command", required=True)
    stats = cache_commands.add_parser("stats", help="show cache cardinalities")
    stats.add_argument("--json", action="store_true")
    prune = cache_commands.add_parser("prune", help="remove stale query and graph result sets")
    prune.add_argument("--days", type=int, default=180)
    prune.add_argument("--json", action="store_true")

    doctor = commands.add_parser("doctor", help="report cache, runtime, and credential readiness")
    doctor.add_argument("--json", action="store_true")
    return parser


def _sources(value: str) -> list[str]:
    """Parse an ordered provider list and reject unknown backend names."""

    sources = list(dict.fromkeys(source.strip() for source in value.split(",") if source.strip()))
    unknown = sorted(set(sources).difference(SUPPORTED_SOURCES))
    if not sources:
        raise ValidationError("at least one source is required")
    if unknown:
        raise ValidationError("unsupported source(s): " + ", ".join(unknown))
    return sources


def _limit(value: int) -> int:
    """Validate global work limits before any provider request is scheduled."""

    if not 1 <= value <= 2_000:
        raise ValidationError("limit must be between 1 and 2000")
    return value


def _cache_key(kind: str, *parts: object) -> str:
    """Hash normalized operation semantics into a compact global cache key."""

    serialized = json.dumps(
        [kind, *parts], ensure_ascii=False, sort_keys=True, separators=(",", ":")
    )
    return f"{kind}:{sha256(serialized.encode('utf-8')).hexdigest()}"


def _read_identifiers(args: argparse.Namespace) -> list[Identifier]:
    """Combine positional and explicitly requested stdin identifiers without duplicates."""

    values = list(args.identifiers)
    if args.stdin:
        values.extend(line.strip() for line in sys.stdin if line.strip())
    if not values:
        raise ValidationError("provide at least one identifier or use --stdin")
    identifiers = [parse_identifier(value) for value in values]
    return list({identifier.canonical: identifier for identifier in identifiers}.values())


def _emit_works(works: list[Work], args: argparse.Namespace) -> None:
    """Emit selected fields without contaminating stdout with diagnostics."""

    include_abstract = bool(getattr(args, "include_abstracts", False))
    if getattr(args, "ids_only", False):
        for work in works:
            sys.stdout.write(work.identifier + "\n")
        return
    payloads = [work.to_dict(include_abstract=include_abstract) for work in works]
    if getattr(args, "jsonl", False):
        for payload in payloads:
            sys.stdout.write(
                json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
                + "\n"
            )
        return
    if getattr(args, "json", False):
        sys.stdout.write(
            json.dumps(
                {"results": payloads}, ensure_ascii=False, sort_keys=True, separators=(",", ":")
            )
            + "\n"
        )
        return
    for work in works:
        authors = ", ".join(work.authors[:3])
        suffix = f" — {authors}" if authors else ""
        sys.stdout.write(f"{work.title} ({work.year or 'n.d.'}) [{work.identifier}]{suffix}\n")


def _remote_status(works: list[Work], errors: list[str]) -> int:
    """Map partial success and empty remote outcomes onto stable exit codes."""

    for error in errors:
        sys.stderr.write(f"warning: {error}\n")
    if works:
        return EXIT_OK
    return EXIT_REMOTE if errors else EXIT_EMPTY


async def _resolve_one(
    cache: Cache, manager: BackendManager, identifier: Identifier, *, refresh: bool
) -> tuple[Work | None, list[str]]:
    """Use canonical cached metadata before contacting compatible authorities."""

    cached = cache.get_work(identifier)
    if cached and not refresh:
        return cached[1], []
    works, errors = await manager.resolve(identifier)
    if not works:
        return None, errors
    cache.upsert_many(works, prefer_incoming=refresh)
    cached = cache.get_work(identifier)
    return (cached[1] if cached else works[0]), errors


async def _resolve_many(
    cache: Cache,
    manager: BackendManager,
    identifiers: list[Identifier],
    *,
    refresh: bool,
) -> tuple[list[Work], list[str]]:
    """Resolve uncached identifiers concurrently, then serialize cache writes."""

    resolved: dict[str, Work] = {}
    pending: dict[str, asyncio.Task[tuple[list[Work], list[str]]]] = {}
    async with asyncio.TaskGroup() as group:
        for identifier in identifiers:
            cached = cache.get_work(identifier)
            if cached and not refresh:
                resolved[identifier.canonical] = cached[1]
                continue
            pending[identifier.canonical] = group.create_task(manager.resolve(identifier))

    errors: list[str] = []
    for identifier in identifiers:
        task = pending.get(identifier.canonical)
        if task is None:
            continue
        works, item_errors = task.result()
        errors.extend(item_errors)
        if not works:
            continue
        cache.upsert_many(works, prefer_incoming=refresh)
        cached = cache.get_work(identifier)
        resolved[identifier.canonical] = cached[1] if cached else works[0]

    ordered: list[Work] = []
    seen: set[str] = set()
    for identifier in identifiers:
        work = resolved.get(identifier.canonical)
        if work and work.identifier not in seen:
            ordered.append(work)
            seen.add(work.identifier)
    return ordered, errors


async def _paper_search(args: argparse.Namespace, cache: Cache) -> int:
    """Run cache-first concurrent provider search and deterministic reconciliation."""

    query = clean_text(args.query, limit=2_000)
    if not query:
        raise ValidationError("query must not be empty")
    sources = _sources(args.sources)
    limit = _limit(args.limit)
    key = _cache_key("search", query, sources, limit)
    if (
        not args.refresh
        and (cached := cache.get_result_set(key, ttl_hours=CACHE_TTL_HOURS)) is not None
    ):
        _emit_works(cached, args)
        return EXIT_OK if cached else EXIT_EMPTY
    async with BackendManager() as manager:
        works, errors = await manager.search(query, sources, limit)
    cache.put_result_set(key, "search", works)
    _emit_works(works, args)
    return _remote_status(works, errors)


async def _paper_show(args: argparse.Namespace, cache: Cache) -> int:
    """Resolve a batch of identifiers while retaining successful peers."""

    identifiers = _read_identifiers(args)
    async with BackendManager() as manager:
        works, errors = await _resolve_many(cache, manager, identifiers, refresh=args.refresh)
    _emit_works(works, args)
    return _remote_status(works, errors)


async def _paper_related(args: argparse.Namespace, cache: Cache) -> int:
    """Retrieve and cache Semantic Scholar recommendations separately from citations."""

    identifier = parse_identifier(args.identifier)
    limit = _limit(args.limit)
    key = _cache_key("related", identifier.canonical, limit)
    if (
        not args.refresh
        and (cached := cache.get_result_set(key, ttl_hours=CACHE_TTL_HOURS)) is not None
    ):
        _emit_works(cached, args)
        return EXIT_OK if cached else EXIT_EMPTY
    async with BackendManager() as manager:
        works, errors = await manager.related(identifier, limit)
    cache.put_result_set(key, "related", works)
    _emit_works(works, args)
    return _remote_status(works, errors)


async def _graph(args: argparse.Namespace, cache: Cache) -> int:
    """Retrieve direct graph neighbors with an explicit bounded direction."""

    identifier = parse_identifier(args.identifier)
    limit = _limit(args.limit)
    directions = (
        ["references", "citations"]
        if args.graph_command == "expand" and args.direction == "both"
        else [args.direction]
        if args.graph_command == "expand"
        else [args.graph_command]
    )
    neighbors_by_direction: dict[str, list[Work]] = {}
    pending: dict[str, asyncio.Task[tuple[list[Work], list[str]]]] = {}
    errors: list[str] = []
    async with BackendManager() as manager:
        async with asyncio.TaskGroup() as group:
            for direction in directions:
                key = _cache_key("graph", identifier.canonical, direction, limit)
                cached = (
                    None if args.refresh else cache.get_result_set(key, ttl_hours=CACHE_TTL_HOURS)
                )
                if cached is not None:
                    neighbors_by_direction[direction] = cached
                    continue
                pending[direction] = group.create_task(manager.graph(identifier, direction, limit))
        for direction, task in pending.items():
            neighbors, item_errors = task.result()
            key = _cache_key("graph", identifier.canonical, direction, limit)
            cache.put_result_set(key, f"graph-{direction}", neighbors)
            neighbors_by_direction[direction] = neighbors
            errors.extend(item_errors)

    works: list[Work] = []
    seen: set[str] = set()
    for direction in directions:
        for work in neighbors_by_direction.get(direction, []):
            if work.identifier in seen:
                continue
            works.append(work)
            seen.add(work.identifier)
            if len(works) == limit:
                break
    _emit_works(works[:limit], args)
    return _remote_status(works, errors)


async def _pdf_fetch(args: argparse.Namespace, cache: Cache, cache_root: Path) -> int:
    """Resolve metadata, stream one PDF, then persist its verified digest."""

    identifier = parse_identifier(args.identifier)
    async with BackendManager() as manager:
        work, errors = await _resolve_one(cache, manager, identifier, refresh=args.refresh)
    if not work:
        return _remote_status([], errors)
    work_id = cache.upsert_work(work)
    destination = destination_for(work, args.output, cache_root)
    payload = await download_pdf(
        work,
        destination,
        identifier=identifier,
        force=args.force,
        max_bytes=args.max_bytes,
    )
    cache.record_download(
        work_id,
        url=str(payload["url"]),
        path=destination,
        sha256=str(payload["sha256"]),
        size=int(payload["bytes"]),
    )
    if args.json:
        sys.stdout.write(
            json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n"
        )
    else:
        sys.stdout.write(f"{destination}\n")
    return EXIT_OK


async def _export_bibtex(args: argparse.Namespace, cache: Cache) -> int:
    """Resolve explicit identifiers and render only their selected BibTeX entries."""

    identifiers = _read_identifiers(args)
    async with BackendManager() as manager:
        works, errors = await _resolve_many(cache, manager, identifiers, refresh=False)
    if not works:
        return _remote_status([], errors)
    content = bibtex(works)
    if args.output:
        sys.stdout.write(str(write_atomic(content, args.output)) + "\n")
    else:
        sys.stdout.write(content)
    return _remote_status(works, errors)


async def _dispatch(args: argparse.Namespace) -> int:
    """Route one parsed command through a single cache connection lifecycle."""

    cache_root = args.cache_dir.expanduser().resolve()
    with Cache(cache_root / "litnav.sqlite") as cache:
        if args.command == "paper" and args.paper_command == "search":
            return await _paper_search(args, cache)
        if args.command == "paper" and args.paper_command == "show":
            return await _paper_show(args, cache)
        if args.command == "paper" and args.paper_command == "related":
            return await _paper_related(args, cache)
        if args.command == "graph":
            return await _graph(args, cache)
        if args.command == "pdf":
            return await _pdf_fetch(args, cache, cache_root)
        if args.command == "export":
            return await _export_bibtex(args, cache)
        if args.command == "cache":
            payload = (
                cache.stats() if args.cache_command == "stats" else cache.prune(days=args.days)
            )
            if args.json:
                sys.stdout.write(json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n")
            else:
                sys.stdout.write(
                    "\n".join(f"{key}: {value}" for key, value in sorted(payload.items())) + "\n"
                )
            return EXIT_OK
        if args.command == "doctor":
            payload = {
                "cache": {"path": str(cache.path), **cache.stats()},
                "credentials": BackendManager.credentials(),
                "python": ".".join(map(str, sys.version_info[:3])),
                "version": __version__,
            }
            if args.json:
                sys.stdout.write(json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n")
            else:
                sys.stdout.write(
                    f"Litnav: {__version__}\nPython: {payload['python']}\nCache: {cache.path}\n"
                    + "Credentials: "
                    + (
                        ", ".join(key for key, present in payload["credentials"].items() if present)
                        or "none"
                    )
                    + "\n"
                )
            return EXIT_OK
    raise AssertionError("unreachable command dispatch")


def main(argv: Sequence[str] | None = None) -> int:
    """Parse arguments, execute one async command, and return a stable exit code."""

    args = build_parser().parse_args(argv)
    try:
        return asyncio.run(_dispatch(args))
    except KeyboardInterrupt:
        sys.stderr.write("error: cancelled\n")
        return EXIT_LOCAL
    except (ValidationError, ValueError) as error:
        sys.stderr.write(f"error: {error}\n")
        return EXIT_USAGE
    except (DownloadError, ExportError, OSError, sqlite3.Error) as error:
        sys.stderr.write(f"error: {error}\n")
        return EXIT_LOCAL


if __name__ == "__main__":
    raise SystemExit(main())
