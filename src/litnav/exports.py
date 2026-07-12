"""Deterministic BibTeX rendering for explicitly selected works."""

from __future__ import annotations

from pathlib import Path
import os
import tempfile

from .models import Work


class ExportError(ValueError):
    """Raised when an export destination or selected record is unsuitable."""


def _escape(value: str) -> str:
    """Escape conservative BibTeX control characters without altering Unicode."""

    replacements = {
        "\\": r"\textbackslash{}",
        "{": r"\{",
        "}": r"\}",
        "&": r"\&",
        "%": r"\%",
        "$": r"\$",
        "#": r"\#",
        "_": r"\_",
        "~": r"\textasciitilde{}",
        "^": r"\textasciicircum{}",
    }
    return "".join(replacements.get(character, character) for character in value)


def bibtex(works: list[Work]) -> str:
    """Render stable, compact entries for only the caller-selected works."""

    entries: list[str] = []
    for work in sorted(works, key=lambda item: item.citekey):
        fields: list[tuple[str, str]] = [("title", work.title)]
        if work.authors:
            fields.insert(0, ("author", " and ".join(work.authors)))
        if work.venue:
            fields.append(("journal", work.venue))
        if work.year:
            fields.append(("year", str(work.year)))
        if work.doi:
            fields.append(("doi", work.doi))
        if work.arxiv_id:
            fields.extend((("eprint", work.arxiv_id), ("archivePrefix", "arXiv")))
        if work.url:
            fields.append(("url", work.url))
        kind = "article" if work.venue else "misc"
        lines = [f"@{kind}{{{work.citekey},"]
        lines.extend(f"  {name} = {{{_escape(value)}}}," for name, value in fields)
        lines.append("}")
        entries.append("\n".join(lines))
    return "\n\n".join(entries) + ("\n" if entries else "")


def write_atomic(content: str, output: str | Path) -> Path:
    """Write an export atomically without exposing a partially written file."""

    path = Path(output).expanduser().resolve()
    if path.exists() and path.is_dir():
        raise ExportError("output path is a directory")
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        "w", encoding="utf-8", dir=path.parent, delete=False
    ) as handle:
        handle.write(content)
        handle.flush()
        os.fsync(handle.fileno())
        temporary = Path(handle.name)
    os.replace(temporary, path)
    return path
