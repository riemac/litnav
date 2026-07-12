"""Normalized scholarly identifiers, works, and provider records."""

from __future__ import annotations

from dataclasses import asdict, dataclass, replace
from hashlib import sha1
import re
import unicodedata
from urllib.parse import urlparse


class ValidationError(ValueError):
    """Raised when an identifier, URL, or remote metadata value is unsafe."""


def clean_text(value: object, *, limit: int = 20_000) -> str:
    """Collapse control characters and whitespace in untrusted remote text."""

    if value is None:
        return ""
    text = unicodedata.normalize("NFKC", str(value))
    text = "".join(character if character >= " " else " " for character in text)
    return " ".join(text.split())[:limit]


def normalize_title(value: object) -> str:
    """Build a conservative key for cross-provider title reconciliation."""

    title = clean_text(value, limit=1_000).casefold()
    return "".join(character for character in title if character.isalnum())


def normalize_doi(value: object) -> str | None:
    """Normalize DOI URLs and prefixes into the lowercase DOI identifier."""

    doi = clean_text(value, limit=500)
    doi = re.sub(r"^(?:https?://(?:dx\.)?doi\.org/|doi:\s*)", "", doi, flags=re.I)
    doi = doi.strip().lower()
    return doi if doi.startswith("10.") and "/" in doi and " " not in doi else None


def normalize_arxiv(value: object) -> str | None:
    """Normalize modern and legacy arXiv identifiers while dropping versions."""

    arxiv = clean_text(value, limit=200)
    arxiv = re.sub(r"^(?:https?://arxiv\.org/(?:abs|pdf)/|arxiv:\s*)", "", arxiv, flags=re.I)
    arxiv = re.sub(r"\.pdf$", "", arxiv, flags=re.I)
    arxiv = re.sub(r"v\d+$", "", arxiv, flags=re.I)
    if re.fullmatch(r"\d{4}\.\d{4,5}", arxiv) or re.fullmatch(
        r"[a-z-]+(?:\.[A-Z]{2})?/\d{7}", arxiv, re.I
    ):
        return arxiv
    return None


def safe_https_url(value: object) -> str | None:
    """Return a normalized HTTPS URL without credentials or unsafe hosts."""

    url = clean_text(value, limit=2_000)
    if not url:
        return None
    parsed = urlparse(url)
    if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password:
        return None
    return url


@dataclass(frozen=True)
class Identifier:
    """A normalized external identifier accepted by Litnav commands."""

    kind: str
    value: str

    @property
    def canonical(self) -> str:
        """Return a stable, provider-explicit identifier for pipeline output."""

        return f"{self.kind}:{self.value}"


def parse_identifier(value: str) -> Identifier:
    """Parse DOI, arXiv, OpenAlex, Semantic Scholar, or Corpus identifiers."""

    raw = clean_text(value, limit=1_000)
    if not raw:
        raise ValidationError("identifier must not be empty")
    if doi := normalize_doi(raw):
        return Identifier("doi", doi)
    if arxiv := normalize_arxiv(raw):
        return Identifier("arxiv", arxiv)
    lowered = raw.lower()
    if lowered.startswith("openalex:"):
        raw = raw.split(":", 1)[1]
    raw = re.sub(r"^https?://openalex\.org/", "", raw, flags=re.I)
    if re.fullmatch(r"W\d+", raw, re.I):
        return Identifier("openalex", raw.upper())
    for prefix, kind in (("s2:", "s2"), ("corpus:", "corpus"), ("corpusid:", "corpus")):
        if lowered.startswith(prefix):
            resolved = raw[len(prefix) :].strip()
            if resolved:
                return Identifier(kind, resolved)
    if re.fullmatch(r"[0-9a-f]{40}", raw, re.I):
        return Identifier("s2", raw.lower())
    raise ValidationError(f"unsupported identifier: {value}")


@dataclass(frozen=True)
class Work:
    """Canonical scholarly metadata merged from one or more providers."""

    title: str
    authors: tuple[str, ...] = ()
    year: int | None = None
    doi: str | None = None
    arxiv_id: str | None = None
    openalex_id: str | None = None
    s2_id: str | None = None
    abstract: str | None = None
    venue: str | None = None
    url: str | None = None
    pdf_url: str | None = None

    def __post_init__(self) -> None:
        """Normalize all remote fields before they can enter storage or output."""

        object.__setattr__(self, "title", clean_text(self.title, limit=1_000))
        if not self.title:
            raise ValidationError("work title must not be empty")
        object.__setattr__(
            self,
            "authors",
            tuple(
                clean_text(author, limit=300)
                for author in self.authors
                if clean_text(author, limit=300)
            ),
        )
        object.__setattr__(self, "doi", normalize_doi(self.doi))
        object.__setattr__(self, "arxiv_id", normalize_arxiv(self.arxiv_id))
        object.__setattr__(self, "openalex_id", clean_text(self.openalex_id, limit=100) or None)
        object.__setattr__(self, "s2_id", clean_text(self.s2_id, limit=200) or None)
        object.__setattr__(self, "abstract", clean_text(self.abstract) or None)
        object.__setattr__(self, "venue", clean_text(self.venue, limit=500) or None)
        object.__setattr__(self, "url", safe_https_url(self.url))
        object.__setattr__(self, "pdf_url", safe_https_url(self.pdf_url))

    @property
    def title_norm(self) -> str:
        """Return the conservative normalized title used as a final dedup key."""

        return normalize_title(self.title)

    @property
    def identifier(self) -> str:
        """Return the strongest available public identifier."""

        for kind, value in (
            ("doi", self.doi),
            ("arxiv", self.arxiv_id),
            ("openalex", self.openalex_id),
            ("s2", self.s2_id),
        ):
            if value:
                return f"{kind}:{value}"
        return f"title:{self.title_norm}"

    @property
    def citekey(self) -> str:
        """Return a readable, collision-resistant BibTeX and PDF basename."""

        surname = "anon"
        if self.authors and self.authors[0].split():
            surname = re.sub(r"[^a-z0-9]+", "", self.authors[0].split()[-1].casefold()) or "anon"
        first_word = re.sub(r"[^a-z0-9]+", "", self.title.casefold().split()[0]) or "work"
        digest = sha1(self.identifier.encode("utf-8"), usedforsecurity=False).hexdigest()[:8]
        return f"{surname}_{self.year or 'nd'}_{first_word}_{digest}"

    def merge(self, other: "Work") -> "Work":
        """Merge a compatible provider record while preserving richer metadata."""

        if not works_match(self, other):
            raise ValidationError("cannot merge unrelated works")
        authors = self.authors if len(self.authors) >= len(other.authors) else other.authors
        abstract = (
            self.abstract
            if len(self.abstract or "") >= len(other.abstract or "")
            else other.abstract
        )
        return replace(
            self,
            title=self.title if len(self.title) >= len(other.title) else other.title,
            authors=authors,
            year=self.year or other.year,
            doi=self.doi or other.doi,
            arxiv_id=self.arxiv_id or other.arxiv_id,
            openalex_id=self.openalex_id or other.openalex_id,
            s2_id=self.s2_id or other.s2_id,
            abstract=abstract,
            venue=self.venue or other.venue,
            url=self.url or other.url,
            pdf_url=self.pdf_url or other.pdf_url,
        )

    def to_dict(self, *, include_abstract: bool = True) -> dict[str, object]:
        """Serialize stable public fields for JSON and JSONL output."""

        payload = asdict(self)
        payload["authors"] = list(self.authors)
        payload["id"] = self.identifier
        payload["citekey"] = self.citekey
        if not include_abstract:
            payload.pop("abstract", None)
        return payload


def works_match(left: Work, right: Work) -> bool:
    """Decide whether two records identify the same scholarly work."""

    for first, second in (
        (left.doi, right.doi),
        (left.arxiv_id, right.arxiv_id),
        (left.openalex_id, right.openalex_id),
        (left.s2_id, right.s2_id),
    ):
        if first and second:
            return first == second
    if left.title_norm != right.title_norm:
        return False
    if left.year and right.year and abs(left.year - right.year) > 1:
        return False
    return True


@dataclass(frozen=True)
class ProviderResult:
    """One provider-ranked record before cross-provider reconciliation."""

    source: str
    rank: int
    work: Work


def merge_results(records: list[ProviderResult], *, limit: int) -> list[Work]:
    """Reconcile provider records deterministically and enforce a global limit."""

    merged: list[tuple[int, Work]] = []
    for index, record in enumerate(records):
        for position, (first_seen, work) in enumerate(merged):
            if works_match(work, record.work):
                merged[position] = (first_seen, work.merge(record.work))
                break
        else:
            merged.append((index, record.work))
    return [work for _, work in sorted(merged, key=lambda item: item[0])[:limit]]
