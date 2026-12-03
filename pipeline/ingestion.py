"""
ingestion.py - The single ingestion pipeline: ``ingest_batch``.

``ingest_batch(list[str | dict])`` is the ONE entry point that creates,
enriches, and links reference nodes. A str item is a bare DOI; a dict is a full
record (title-only allowed). RIS import, backfill, and the CLI all funnel here;
nothing hand-rolls a second path.

Per-item work (run across the batch phases):
  1. parse_input            - normalize a str|dict item
  2. resolve_identity       - fill missing metadata from PubMed / S2 / Crossref
  3. find_existing_indexed  - dedup against the in-memory node index
  4. upsert_node            - create, or merge-update, the reference node
  5. store_citations        - read-merge-write outbound citations onto the node
  6. link_citations         - materialize edges for already-present targets
  7. verify_outcome         - confirm Trellis state post-run
  8. set_final_pipeline_status - queued/digesting -> digested | needs-review | failed

LLM-independent. No description field written. No stub nodes created.
"""

from __future__ import annotations

import concurrent.futures
import dataclasses
import json
import logging
import os
import threading
import time
import xml.etree.ElementTree as ET
from dataclasses import asdict, dataclass, field
from datetime import date
from typing import TYPE_CHECKING, Optional

import requests

from pipeline import trellis
from pipeline._http import CROSSREF_LIMITER, NCBI_LIMITER, S2_LIMITER, http_get
from pipeline._utils import (
    bare_doi,
    canonical_type_tag,
    extend_unique,
    pub_type_slug,
    slugify,
)
from pipeline.citation_types import CitationResult
from pipeline.citations import ambiguous_citation_keys, fetch_outbound_citations
from pipeline.providers import datacite, openalex
from pipeline.trellis import _doi_key, _norm_title

if TYPE_CHECKING:
    from pipeline.aggregator import BatchResolved

logger = logging.getLogger(__name__)


@dataclass
class PhaseMetrics:
    name: str
    wall_seconds: float
    per_item_seconds: float
    items: int


@dataclass
class BatchMetrics:
    phases: list[PhaseMetrics]
    total_seconds: float
    workers: int
    node_count_at_index: int


@dataclass
class BackfillResult:
    candidates: int
    resolvable: int
    processed: int
    skipped_no_doi: int
    skipped_already_tagged: int
    edges_linked: int = 0
    citations_stored: int = 0
    failed: int = 0
    needs_review: int = 0
    errors: list[str] = field(default_factory=list)


@dataclass
class ParseResult:
    title: Optional[str]
    doi: Optional[str]
    pmid: Optional[str]
    abstract: Optional[str]
    authors: list
    year: Optional[str]
    venue: Optional[str]
    # Source-side topical keywords (e.g. RIS KW). Used only as a fallback floor
    # when enrichment resolves no keywords of its own — see resolve_identity.
    keywords: list = field(default_factory=list)


@dataclass
class ResolveResult:
    title: str
    doi: Optional[str]
    pmid: Optional[str]
    s2_id: Optional[str]
    abstract: Optional[str]
    authors: list
    year: Optional[str]
    venue: Optional[str]
    alt_dois: list[str]
    source: str
    fields_of_study: list[str] = field(default_factory=list)
    publication_types: list[str] = field(default_factory=list)
    mesh_terms: list[str] = field(default_factory=list)
    keywords: list[str] = field(default_factory=list)
    mesh_major: list[str] = field(default_factory=list)
    mesh_qualifiers: list[str] = field(default_factory=list)


@dataclass
class DedupResult:
    existing_node: Optional[dict]
    match_reason: Optional[str]


@dataclass
class UpsertResult:
    slug: str
    created: bool


@dataclass
class CitationStoreResult:
    stored: int


@dataclass
class LinkResult:
    linked: int
    skipped: int


@dataclass
class VerifyResult:
    node_exists: bool
    has_citation_metadata: bool
    pipeline_status: Optional[str]
    edge_count: int


@dataclass
class IngestionOutcome:
    parse: Optional[ParseResult] = None
    resolve: Optional[ResolveResult] = None
    dedup: Optional[DedupResult] = None
    upsert: Optional[UpsertResult] = None
    citation_store: Optional[CitationStoreResult] = None
    link: Optional[LinkResult] = None
    verify: Optional[VerifyResult] = None
    errors: list[str] = field(default_factory=list)


def _has_pipeline_status(node: Optional[dict], status: str) -> bool:
    if not node:
        return False
    tag = f"pipeline:{status}"
    tags = node.get("tags") or []
    if isinstance(tags, str):
        tags = [part.strip() for part in tags.split(",")]
    return tag in tags


def _blank_to_none(value):
    if value is None:
        return None
    if isinstance(value, str):
        value = value.strip()
        return value or None
    return value


def _canonical_doi_uri(doi: Optional[str]) -> Optional[str]:
    return f"https://doi.org/{doi}" if doi else None


def _node_slug(node: dict) -> Optional[str]:
    return node.get("slug") or node.get("id") or node.get("uuid")


def _classify_failure(errors: list[str]) -> str:
    permanent_markers = (
        "could not resolve a title",
        "provide a doi",
        "404",
        "not found",
        "invalid doi",
        "malformed",
        "no doi",
        "locator",
        "citation enrichment incomplete",
    )
    for error in errors:
        text = str(error).lower()
        if any(marker in text for marker in permanent_markers):
            return "needs-review"
    return "failed"


def _merge_missing(existing: dict, incoming: dict) -> dict:
    merged = dict(existing or {})
    for key, value in incoming.items():
        if value in (None, "", []):
            continue
        if merged.get(key) in (None, "", []):
            merged[key] = value
    return merged


def _prefer_canonical_doi(fields: dict, candidate_doi: Optional[str]) -> None:
    # S2 normalizes to the registered/canonical DOI. When it differs from the
    # input DOI, promote the canonical one and retain the original as an alt so
    # dedup still matches records ingested under the older identifier. Unlike
    # _merge_missing this intentionally overwrites an already-populated DOI.
    canonical = bare_doi(candidate_doi)
    if not canonical or canonical == fields.get("doi"):
        return
    if fields.get("doi"):
        extend_unique(fields.setdefault("alt_dois", []), [fields["doi"]])
    fields["doi"] = canonical


def _make_tags(
    resolved: ResolveResult,
    existing_tags: Optional[list] = None,
    own_reference: Optional[dict] = None,
) -> list[str]:
    # Identity/status tags are always dropped and re-derived (they are cheap and
    # always available from the resolved record): pipeline:, s2id:, pmid:, year:.
    _ALWAYS_REDERIVE = ("pipeline:", "s2id:", "pmid:", "year:")
    # Topical tags (mesh:, kw:, field:, type:) are dropped-and-re-derived ONLY
    # when the freshly resolved record actually carries topical data. Re-deriving
    # from an enriched record clears any contaminated tags from a prior
    # cross-wired ingest. But when enrichment was skipped (e.g. a title-only
    # record with sufficient basic metadata resolves no mesh/fields), the
    # resolved record contributes nothing — preserving the existing topical tags
    # keeps a re-ingest idempotent instead of wiping a previously enriched node.
    _TOPICAL = ("mesh:", "mesh-major:", "mesh-q:", "kw:", "field:", "type:")
    resolved_has_topical = any(
        [
            resolved.fields_of_study,
            resolved.publication_types,
            resolved.mesh_terms,
            resolved.keywords,
            resolved.mesh_major,
            resolved.mesh_qualifiers,
        ]
    )
    drop_prefixes = _ALWAYS_REDERIVE + (_TOPICAL if resolved_has_topical else ())
    tags = [
        canonical_type_tag(t)
        for t in (existing_tags or [])
        if not str(t).startswith(drop_prefixes)
    ]
    own_reference = own_reference or {}
    own_s2_id = resolved.s2_id or _blank_to_none(own_reference.get("s2_id"))
    own_pmid = resolved.pmid or _blank_to_none(own_reference.get("pmid"))
    tags.append("pipeline:scaffolded")
    if own_s2_id:
        tags.append(f"s2id:{own_s2_id}")
    if own_pmid:
        tags.append(f"pmid:{own_pmid}")
    if resolved.year:
        tags.append(f"year:{resolved.year}")
    for value in resolved.fields_of_study:
        slug = slugify(value)
        if slug:
            tags.append(f"field:{slug}")
    for value in resolved.publication_types:
        slug = pub_type_slug(value)
        if slug:
            tags.append(f"type:{slug}")
    for value in resolved.mesh_terms:
        slug = slugify(value)
        if slug:
            tags.append(f"mesh:{slug}")
    for value in resolved.keywords:
        slug = slugify(value)
        if slug:
            tags.append(f"kw:{slug}")
    for value in resolved.mesh_major:
        slug = slugify(value)
        if slug:
            tags.append(f"mesh-major:{slug}")
    for value in resolved.mesh_qualifiers:
        slug = slugify(value)
        if slug:
            tags.append(f"mesh-q:{slug}")
    return list(dict.fromkeys(tags))


_NAME_PARTICLES = {
    "da",
    "de",
    "del",
    "della",
    "der",
    "di",
    "dos",
    "du",
    "la",
    "le",
    "st",
    "st.",
    "ten",
    "ter",
    "van",
    "von",
}
_NAME_SUFFIXES = {"jr", "jr.", "sr", "sr.", "ii", "iii", "iv"}


def _structured_author(name) -> Optional[dict]:
    """
    One author as Trellis reference-v1 wants it: {"family", "given"}.
    Trellis silently drops plain-string authors, so every name is converted.
    Accepts "Family, Given" or "Given [particles] Family [suffix]".
    """
    if isinstance(name, dict):
        return name if name.get("family") or name.get("given") else None
    text = " ".join(str(name or "").split())
    if not text:
        return None
    if "," in text:
        family, given = (part.strip() for part in text.split(",", 1))
        return {"family": family, "given": given} if family else None
    tokens = text.split(" ")
    if len(tokens) == 1:
        return {"family": tokens[0], "given": ""}
    end = len(tokens)
    if tokens[-1].lower() in _NAME_SUFFIXES and len(tokens) > 2:
        end -= 1
    start = end - 1
    while start > 1 and tokens[start - 1].lower() in _NAME_PARTICLES:
        start -= 1
    return {"family": " ".join(tokens[start:]), "given": " ".join(tokens[:start])}


def _reference_metadata(resolved: ResolveResult) -> dict:
    authors = [_structured_author(name) for name in resolved.authors or []]
    return {
        "schema": "reference-v1",
        "doi": resolved.doi,
        "pmid": resolved.pmid,
        "s2_id": resolved.s2_id,
        "year": resolved.year,
        "venue": resolved.venue,
        "authors": [author for author in authors if author],
        "alt_dois": resolved.alt_dois,
    }


def _citation_string(resolved: ResolveResult) -> str:
    authors = "; ".join(resolved.authors or [])
    parts = []
    # Omit the year segment entirely when the year is unknown rather than
    # emitting a placeholder like "(n.d.)".
    if resolved.year and authors:
        parts.append(f"{authors} ({resolved.year}).")
    elif resolved.year:
        parts.append(f"({resolved.year}).")
    elif authors:
        parts.append(f"{authors}.")
    parts.append(resolved.title)
    if resolved.venue:
        parts.append(resolved.venue)
    return " ".join(parts)


def parse_input(raw: dict) -> ParseResult:
    title = _blank_to_none(raw.get("title"))
    doi = bare_doi(raw.get("doi"))
    pmid = _blank_to_none(raw.get("pmid"))
    abstract = _blank_to_none(raw.get("abstract"))
    authors = raw.get("authors") or []
    year = _blank_to_none(raw.get("year"))
    venue = _blank_to_none(raw.get("venue"))
    keywords = raw.get("keywords") or []

    if isinstance(authors, str):
        authors = [a.strip() for a in authors.split(";") if a.strip()]
    if isinstance(keywords, str):
        keywords = [k.strip() for k in keywords.split(";") if k.strip()]

    if not doi and not pmid and not (title and len(title.strip()) >= 10):
        raise ValueError("Provide a DOI, PMID, or title of at least 10 characters")

    return ParseResult(
        title=title,
        doi=doi,
        pmid=pmid,
        abstract=abstract,
        authors=authors,
        year=str(year) if year is not None else None,
        venue=venue,
        keywords=keywords,
    )


def _pubmed_search(parsed: ParseResult) -> Optional[str]:
    term = parsed.doi or parsed.pmid or parsed.title
    if not term:
        return None
    params = {"db": "pubmed", "term": term, "retmode": "json", "retmax": 1}
    api_key = os.getenv("NCBI_API_KEY")
    if api_key:
        params["api_key"] = api_key
    response = http_get(
        "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esearch.fcgi",
        params=params,
        limiter=NCBI_LIMITER,
        timeout=30,
    )
    ids = response.json().get("esearchresult", {}).get("idlist", [])
    return ids[0] if ids else None


def _element_text(element: Optional[ET.Element]) -> Optional[str]:
    if element is None:
        return None
    text = " ".join("".join(element.itertext()).split())
    return text or None


def _pubmed_fetch(pmid: str) -> dict:
    params = {"db": "pubmed", "id": pmid, "rettype": "abstract", "retmode": "xml"}
    api_key = os.getenv("NCBI_API_KEY")
    if api_key:
        params["api_key"] = api_key
    response = http_get(
        "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/efetch.fcgi",
        params=params,
        limiter=NCBI_LIMITER,
        timeout=30,
    )
    root = ET.fromstring(response.text)

    abstract_parts = [
        text
        for text in (
            _element_text(element) for element in root.findall(".//AbstractText")
        )
        if text
    ]
    authors = []
    for author in root.findall(".//Author"):
        last_name = _element_text(author.find("LastName"))
        fore_name = _element_text(author.find("ForeName")) or _element_text(
            author.find("Initials")
        )
        if last_name and fore_name:
            authors.append(f"{last_name} {fore_name}")
        elif last_name:
            authors.append(last_name)

    year = _element_text(root.find(".//PubDate/Year"))
    if not year:
        medline_date = _element_text(root.find(".//PubDate/MedlineDate"))
        year = medline_date[:4] if medline_date else None
    if not (year and year.isdigit() and len(year) == 4):
        year = None

    doi = None
    for article_id in root.findall(".//ArticleId"):
        if (article_id.get("IdType") or "").lower() == "doi":
            doi = bare_doi(_element_text(article_id))
            break

    fetched_pmid = None
    for pmid_element in root.findall(".//PMID"):
        if pmid_element.get("Version") == "1":
            fetched_pmid = _element_text(pmid_element)
            break
    if not fetched_pmid:
        fetched_pmid = _element_text(root.find(".//PMID"))

    mesh = [
        text
        for text in (
            _element_text(element)
            for element in root.findall(".//MeshHeading/DescriptorName")
        )
        if text
    ]
    keywords = [
        text
        for text in (
            _element_text(element) for element in root.findall(".//KeywordList/Keyword")
        )
        if text
    ]
    mesh_major = []
    # PubMed marks major topics on either the descriptor itself or a qualifier
    # inside the same MeshHeading, so inspect each heading instead of only the
    # flat DescriptorName path used for the broader mesh axis.
    for heading in root.findall(".//MeshHeading"):
        descriptor = heading.find("DescriptorName")
        descriptor_text = _element_text(descriptor)
        descriptor_major = (
            descriptor is not None and descriptor.get("MajorTopicYN") == "Y"
        )
        qualifier_major = any(
            qualifier.get("MajorTopicYN") == "Y"
            for qualifier in heading.findall("QualifierName")
        )
        if descriptor_text and (descriptor_major or qualifier_major):
            mesh_major.append(descriptor_text)
    mesh_qualifiers = [
        text
        for text in (
            _element_text(element)
            for element in root.findall(".//MeshHeading/QualifierName")
        )
        if text
    ]
    publication_types = [
        text
        for text in (
            _element_text(element) for element in root.findall(".//PublicationType")
        )
        if text
    ]

    return {
        "title": _element_text(root.find(".//ArticleTitle")),
        "abstract": " ".join(abstract_parts) or None,
        "authors": authors,
        "year": year,
        "venue": _element_text(root.find(".//Journal/Title"))
        or _element_text(root.find(".//ISOAbbreviation")),
        "doi": doi,
        "pmid": fetched_pmid or pmid,
        "mesh": mesh,
        "keywords": keywords,
        "mesh_major": extend_unique([], mesh_major),
        "mesh_qualifiers": extend_unique([], mesh_qualifiers),
        "publication_types": extend_unique([], publication_types),
    }


def _fill_from_pubmed(parsed: ParseResult, fields: dict) -> str:
    try:
        searched = not parsed.pmid
        pmid = parsed.pmid or _pubmed_search(parsed)
        if not pmid:
            return fields["source"]
        fetched = _pubmed_fetch(pmid)
        # A hit from a DOI search must carry that DOI. PubMed esearch matches
        # DOIs it does not index (e.g. Zenodo/DataCite) fuzzily, and with no
        # known title the title check below cannot catch the unrelated paper.
        if (
            searched
            and parsed.doi
            and _doi_key(fetched.get("doi") or "") != _doi_key(parsed.doi)
        ):
            logger.warning(
                "_fill_from_pubmed: DOI mismatch for pmid=%s (searched %s, got %s)"
                " — skipping PubMed record",
                pmid,
                parsed.doi,
                fetched.get("doi"),
            )
            return fields["source"]
        # When the PMID came from a search (not supplied by the caller), verify
        # the fetched title matches the known title before accepting the record.
        # PubMed esearch does fuzzy text matching and can return an unrelated
        # paper when the DOI is unknown to PubMed (e.g. preprints, proceedings).
        if searched and fetched.get("title"):
            from rapidfuzz.fuzz import token_sort_ratio

            from pipeline.trellis import _norm_title

            known = _norm_title(fields.get("title") or parsed.title or "")
            candidate = _norm_title(fetched["title"])
            if known and token_sort_ratio(known, candidate) < 85:
                logger.warning(
                    "_fill_from_pubmed: title mismatch for pmid=%s "
                    "(score=%d) — skipping PubMed record",
                    pmid,
                    token_sort_ratio(known, candidate),
                )
                return fields["source"]
        fields.update(
            _merge_missing(
                fields,
                {
                    "title": fetched.get("title"),
                    "doi": fetched.get("doi"),
                    "pmid": fetched.get("pmid") or pmid,
                    "abstract": fetched.get("abstract"),
                    "authors": fetched.get("authors") or [],
                    "year": fetched.get("year"),
                    "venue": fetched.get("venue"),
                },
            )
        )
        extend_unique(fields.setdefault("mesh_terms", []), fetched.get("mesh") or [])
        extend_unique(fields.setdefault("keywords", []), fetched.get("keywords") or [])
        extend_unique(
            fields.setdefault("mesh_major", []), fetched.get("mesh_major") or []
        )
        extend_unique(
            fields.setdefault("mesh_qualifiers", []),
            fetched.get("mesh_qualifiers") or [],
        )
        extend_unique(
            fields.setdefault("publication_types", []),
            fetched.get("publication_types") or [],
        )
        return "pubmed"
    except (requests.RequestException, ET.ParseError) as exc:
        identifier = parsed.pmid or parsed.doi or parsed.title
        logger.warning("_fill_from_pubmed identifier=%r failed: %s", identifier, exc)
        return fields["source"]


def _fill_from_s2(fields: dict) -> str:
    doi = fields.get("doi")
    if not doi:
        return fields["source"]
    headers = {}
    api_key = os.getenv("S2_API_KEY")
    if api_key:
        headers["x-api-key"] = api_key
    try:
        response = http_get(
            f"https://api.semanticscholar.org/graph/v1/paper/DOI:{doi}",
            params={
                "fields": (
                    "paperId,title,abstract,authors,year,venue,externalIds,"
                    "fieldsOfStudy,s2FieldsOfStudy,publicationTypes"
                )
            },
            headers=headers,
            limiter=S2_LIMITER,
            timeout=30,
        )
        payload = response.json()
    except requests.RequestException:
        return fields["source"]
    except ValueError:
        return fields["source"]

    if not isinstance(payload, dict):
        return fields["source"]

    external_ids = payload.get("externalIds") or {}
    authors = [a.get("name") for a in payload.get("authors") or [] if a.get("name")]
    fields.update(
        _merge_missing(
            fields,
            {
                "title": payload.get("title"),
                "doi": bare_doi(external_ids.get("DOI")),
                "pmid": external_ids.get("PubMed"),
                "s2_id": payload.get("paperId"),
                "abstract": payload.get("abstract"),
                "authors": authors,
                "year": str(payload.get("year")) if payload.get("year") else None,
                "venue": payload.get("venue"),
            },
        )
    )
    _prefer_canonical_doi(fields, external_ids.get("DOI"))
    extend_unique(
        fields.setdefault("fields_of_study", []), payload.get("fieldsOfStudy") or []
    )
    extend_unique(
        fields.setdefault("fields_of_study", []),
        [
            item.get("category")
            for item in payload.get("s2FieldsOfStudy") or []
            if isinstance(item, dict)
        ],
    )
    extend_unique(
        fields.setdefault("publication_types", []),
        payload.get("publicationTypes") or [],
    )
    return "semantic-scholar" if fields["source"] == "input-only" else fields["source"]


def _crossref_year(msg: dict) -> Optional[str]:
    for key in ("published", "published-print", "published-online"):
        parts = (msg.get(key) or {}).get("date-parts") or [[]]
        if not parts or not parts[0]:
            continue
        year = parts[0][0]
        if isinstance(year, int) and 1000 <= year <= 9999:
            return str(year)
        if isinstance(year, str) and year.isdigit() and len(year) == 4:
            return year
    return None


def _fill_from_crossref(fields: dict) -> str:
    doi = fields.get("doi")
    if not doi:
        return fields["source"]
    email = os.getenv("CROSSREF_EMAIL")
    params = {"mailto": email} if email else {}
    try:
        resp = http_get(
            f"https://api.crossref.org/works/{doi}",
            params=params,
            limiter=CROSSREF_LIMITER,
            timeout=30,
        )
        msg = resp.json().get("message", {})
    except (requests.RequestException, ValueError) as exc:
        logger.warning("_fill_from_crossref doi=%r failed: %s", doi, exc)
        return fields["source"]

    titles = msg.get("title") or []
    venues = msg.get("container-title") or []
    authors = []
    for author in msg.get("author") or []:
        given = _blank_to_none(author.get("given"))
        family = _blank_to_none(author.get("family"))
        if given and family:
            authors.append(f"{given} {family}")
        elif family:
            authors.append(family)

    fields.update(
        _merge_missing(
            fields,
            {
                "title": titles[0] if titles else None,
                "doi": bare_doi(msg.get("DOI")),
                "authors": authors,
                "year": _crossref_year(msg),
                "venue": venues[0] if venues else None,
                "abstract": msg.get("abstract") or None,
            },
        )
    )
    extend_unique(fields.setdefault("keywords", []), msg.get("subject") or [])
    return "crossref" if fields["source"] == "input-only" else fields["source"]


# Title fallbacks after Crossref, tried in order until a title resolves. Each
# provider exposes metadata(doi) -> dict | None with resolve_identity field
# names, like citation providers expose retrieve(doi). DataCite registers the
# DOIs Crossref lacks (arXiv, Zenodo, theses); OpenAlex indexes both registries.
METADATA_FALLBACKS = (
    ("datacite", datacite.metadata),
    ("openalex", openalex.metadata),
)


def _fill_from_fallbacks(fields: dict) -> str:
    doi = fields.get("doi")
    if not doi:
        return fields["source"]
    for name, lookup in METADATA_FALLBACKS:
        if _blank_to_none(fields.get("title")):
            break
        try:
            found = lookup(doi)
        except Exception as exc:  # one provider failing must not stop the chain
            logger.warning("%s metadata doi=%r failed: %s", name, doi, exc)
            continue
        if not found:
            continue
        found = dict(found)
        found.pop("doi", None)  # keep the requested DOI as the identity
        fields.update(_merge_missing(fields, found))
        if _blank_to_none(fields.get("title")) and fields["source"] == "input-only":
            fields["source"] = name
    return fields["source"]


def resolve_identity(
    parsed: ParseResult, prefetched: "Optional[BatchResolved]" = None
) -> ResolveResult:
    fields = {
        "title": parsed.title,
        "doi": parsed.doi,
        "pmid": parsed.pmid,
        "s2_id": None,
        "abstract": parsed.abstract,
        "authors": parsed.authors,
        "year": parsed.year,
        "venue": parsed.venue,
        "alt_dois": [],
        "source": "input-only",
        "fields_of_study": [],
        "publication_types": [],
        "mesh_terms": [],
        "keywords": [],
        "mesh_major": [],
        "mesh_qualifiers": [],
    }

    if prefetched is not None:
        fields.update(
            _merge_missing(
                fields,
                {
                    "title": prefetched.title,
                    "doi": prefetched.doi,
                    "pmid": prefetched.pmid,
                    "s2_id": prefetched.s2_id,
                    "abstract": prefetched.abstract,
                    "authors": prefetched.authors,
                    "year": prefetched.year,
                    "venue": prefetched.venue,
                },
            )
        )
        _prefer_canonical_doi(fields, prefetched.doi)
        extend_unique(
            fields.setdefault("fields_of_study", []), prefetched.fields_of_study
        )
        extend_unique(
            fields.setdefault("publication_types", []), prefetched.publication_types
        )
        if any(
            [
                prefetched.title,
                prefetched.doi,
                prefetched.pmid,
                prefetched.s2_id,
                prefetched.abstract,
            ]
        ):
            fields["source"] = "s2-batch"

        pmid = prefetched.pmid or fields.get("pmid")
        if pmid:
            try:
                fetched = _pubmed_fetch(pmid)
                fields.update(
                    _merge_missing(
                        fields,
                        {
                            "abstract": fetched.get("abstract"),
                            "pmid": fetched.get("pmid") or pmid,
                        },
                    )
                )
                extend_unique(
                    fields.setdefault("mesh_terms", []), fetched.get("mesh") or []
                )
                extend_unique(
                    fields.setdefault("keywords", []), fetched.get("keywords") or []
                )
                extend_unique(
                    fields.setdefault("mesh_major", []), fetched.get("mesh_major") or []
                )
                extend_unique(
                    fields.setdefault("mesh_qualifiers", []),
                    fetched.get("mesh_qualifiers") or [],
                )
                extend_unique(
                    fields.setdefault("publication_types", []),
                    fetched.get("publication_types") or [],
                )
            except (requests.RequestException, ET.ParseError) as exc:
                logger.warning(
                    "resolve_identity prefetched pubmed pmid=%r failed: %s", pmid, exc
                )
                pass

    needs_enrichment = any(
        [
            not _blank_to_none(fields.get("s2_id")),
            not fields.get("authors"),
            not fields.get("year"),
            not _blank_to_none(fields.get("venue")),
            not _blank_to_none(fields.get("abstract")),
        ]
    )
    if (
        prefetched is None
        or not _blank_to_none(fields.get("title"))
        or needs_enrichment
    ):
        fields["source"] = _fill_from_pubmed(parsed, fields)
        fields["source"] = _fill_from_s2(fields)
        if not parsed.doi or not _blank_to_none(fields.get("title")):
            fields["source"] = _fill_from_crossref(fields)
        if not _blank_to_none(fields.get("title")):
            fields["source"] = _fill_from_fallbacks(fields)

    # Fallback floor: if enrichment resolved no keywords, keep the source-side
    # keywords (e.g. RIS KW) so a record enrichment cannot find is not left with
    # none. Enrichment-derived keywords always win when present, so this only
    # applies to the enrichment-miss case.
    if not fields.get("keywords") and parsed.keywords:
        fields["keywords"] = list(parsed.keywords)

    title = _blank_to_none(fields.get("title"))
    if not title:
        raise ValueError("Could not resolve a title for the reference")

    return ResolveResult(
        title=title,
        doi=bare_doi(fields.get("doi")),
        pmid=_blank_to_none(fields.get("pmid")),
        s2_id=_blank_to_none(fields.get("s2_id")),
        abstract=_blank_to_none(fields.get("abstract")),
        authors=fields.get("authors") or [],
        year=str(fields["year"]) if fields.get("year") is not None else None,
        venue=_blank_to_none(fields.get("venue")),
        alt_dois=fields.get("alt_dois") or [],
        source=fields["source"],
        fields_of_study=fields.get("fields_of_study") or [],
        publication_types=fields.get("publication_types") or [],
        mesh_terms=fields.get("mesh_terms") or [],
        keywords=fields.get("keywords") or [],
        mesh_major=fields.get("mesh_major") or [],
        mesh_qualifiers=fields.get("mesh_qualifiers") or [],
    )


def find_existing_indexed(resolved: ResolveResult, index: dict) -> DedupResult:
    if resolved.s2_id:
        node = trellis.dedup_check_indexed(index, s2id=resolved.s2_id)
        if node:
            return DedupResult(node, "s2_id")
    if resolved.doi:
        node = trellis.dedup_check_indexed(index, doi=resolved.doi)
        if node:
            return DedupResult(node, "doi")
    if resolved.pmid:
        node = trellis.dedup_check_indexed(index, pmid=resolved.pmid)
        if node:
            return DedupResult(node, "pmid")
    if resolved.title:
        node = trellis.dedup_check_indexed(index, title=resolved.title)
        if node:
            return DedupResult(node, "title")
    return DedupResult(None, None)


def _create_node(resolved: ResolveResult, metadata: dict, tags: list[str]) -> dict:
    """
    Create a new reference node in Trellis. Helper factored from upsert_node
    to support intra-batch dedup via live index.
    """
    node = trellis.add_reference(
        resolved.title,
        uri=_canonical_doi_uri(resolved.doi),
        abstract=resolved.abstract,
        citation=_citation_string(resolved),
        metadata=metadata,
        tags=tags,
    )
    return node


def _register_node_index(index: dict, resolved: ResolveResult, node: dict) -> None:
    """
    Register a newly-created node into the live in-memory index by s2_id,
    doi (including alt_dois), pmid, and normalized title (10+ chars).
    """
    if resolved.s2_id:
        index.setdefault("by_s2id", {})[resolved.s2_id] = node
    if resolved.doi:
        doi_key = _doi_key(resolved.doi)
        if doi_key:
            index.setdefault("by_doi", {})[doi_key] = node
    for alt_doi in resolved.alt_dois or []:
        doi_key = _doi_key(alt_doi)
        if doi_key:
            index.setdefault("by_doi", {})[doi_key] = node
    if resolved.pmid:
        index.setdefault("by_pmid", {})[str(resolved.pmid)] = node
    title = _norm_title(resolved.title)
    if title and len(title) >= 10:
        index.setdefault("by_title", {})[title] = node


def _merge_into_existing(
    resolved: ResolveResult,
    dedup: DedupResult,
    metadata: dict,
    citation: str,
    today: str,
) -> UpsertResult:
    """
    Merge a resolved record into an already-existing node (dedup match): fill
    missing reference metadata, re-derive tags (guard B preserves topical tags
    on sparse re-ingests), and annotate. Shared by the snapshot-dedup path and
    the in-lock recheck path so the two cannot drift.
    """
    slug_or_id = (
        dedup.existing_node.get("id")
        or dedup.existing_node.get("uuid")
        or dedup.existing_node.get("slug")
    )
    if not slug_or_id:
        raise RuntimeError("Existing Trellis node has no slug or UUID")
    node = dedup.existing_node
    if "tags" not in node:
        node = trellis.get_node(slug_or_id)
    current_meta = dict(node.get("metadata") or {})
    current_ref = dict(current_meta.get("reference") or {})
    current_meta["reference"] = _merge_missing(current_ref, metadata["reference"])
    tags = _make_tags(resolved, node.get("tags") or [], current_meta["reference"])
    trellis.update_node(
        slug_or_id,
        metadata=current_meta,
        tags=tags,
        citation=citation,
    )
    trellis.annotate_node(
        slug_or_id,
        (
            f"[{today}] Dedup match on {dedup.match_reason}; "
            f"merged metadata; source: {resolved.source}"
        ),
    )
    return UpsertResult(slug=slug_or_id, created=False)


def upsert_node(
    resolved: ResolveResult,
    dedup: DedupResult,
    index: Optional[dict] = None,
    node_lock: Optional[threading.Lock] = None,
) -> UpsertResult:
    metadata = {"reference": _reference_metadata(resolved)}
    tags = _make_tags(resolved)
    citation = _citation_string(resolved)
    today = date.today().isoformat()

    if dedup.existing_node is None:
        # When both index and lock are provided, re-check against the LIVE index
        # while holding the lock to close the race between find_existing_indexed
        # and node creation. This prevents duplicate nodes from identical records
        # in the same batch. Unlike the edge index (a set of keys reserved before
        # the write in link_nodes), a node's index entry is the node dict itself
        # (slug/tags/metadata) — a placeholder reservation would hand a waiter an
        # incomplete node, so we hold the lock across the create instead. The cost
        # is bounded: add_reference writes to local SQLite (which serializes writes
        # regardless), and the expensive network resolve already ran in parallel.
        if index is not None and node_lock is not None:
            with node_lock:
                dedup_recheck = find_existing_indexed(resolved, index)
                if dedup_recheck.existing_node is not None:
                    return _merge_into_existing(
                        resolved, dedup_recheck, metadata, citation, today
                    )
                # Still no match: create the node and register it before releasing.
                node = _create_node(resolved, metadata, tags)
                _register_node_index(index, resolved, node)
        else:
            node = _create_node(resolved, metadata, tags)

        slug = _node_slug(node)
        if not slug:
            raise RuntimeError("Trellis add did not return a slug")
        trellis.annotate_node(
            slug, f"[{today}] Created via ingestion pipeline; source: {resolved.source}"
        )
        return UpsertResult(slug=slug, created=True)

    return _merge_into_existing(resolved, dedup, metadata, citation, today)


def store_citations(slug: str, citations: CitationResult) -> CitationStoreResult:
    node = trellis.get_node(slug)
    current_meta = dict(node.get("metadata") or {})
    ref = dict(current_meta.get("reference") or {})
    existing_items = (ref.get("outbound_citations") or {}).get("items") or []
    # Idempotency guard: a re-ingest that fetched no citations (e.g. a title-only
    # record that never resolved a DOI) must not erase the citation set a prior
    # enriched run already stored. Only overwrite when we actually have citations.
    if not citations.items and existing_items:
        return CitationStoreResult(stored=len(existing_items))
    ref["outbound_citations"] = {
        "source": citations.source,
        "retrieved_at": citations.retrieved_at,
        "providers": citations.providers,
        "status": "available" if citations.items else "incomplete",
        "items": [asdict(i) for i in citations.items],
    }
    current_meta["reference"] = ref
    trellis.update_node(slug, metadata=current_meta)
    return CitationStoreResult(stored=len(citations.items))


def link_citations(
    slug: str,
    citations: CitationResult,
    index: dict = None,
    edge_index: set[tuple[str, str, str]] = None,
    edge_lock: threading.Lock = None,
) -> LinkResult:
    linked = 0
    skipped = 0
    source_uuid = slug if trellis._is_uuid(slug) else trellis._resolve_to_uuid(slug)
    source_ref = source_uuid or slug
    ambiguous = ambiguous_citation_keys(citations.items)

    def lookup(**identifiers):
        if index is not None:
            return trellis.dedup_check_indexed(index, **identifiers)
        return trellis.dedup_check(**identifiers)

    for item in citations.items:
        s2_id = item.s2_id
        pmid = item.pmid
        title = item.title
        if ("s2_id", s2_id) in ambiguous:
            s2_id = None
        if ("pmid", pmid) in ambiguous:
            pmid = None
        if ("title", " ".join(title.casefold().split())) in ambiguous:
            title = None
        target = lookup(
            s2id=s2_id if not item.doi else None,
            doi=item.doi,
            pmid=pmid,
            title=title,
        )
        if not target and item.doi and s2_id:
            target = lookup(s2id=s2_id)
        if target and item.doi:
            reference = trellis._reference_metadata(target)
            known_dois = {
                doi
                for value in (
                    target.get("uri"),
                    reference.get("uri"),
                    reference.get("doi"),
                    _doi_from_node(target),
                    *(reference.get("alt_dois") or []),
                )
                if (doi := bare_doi(value)) and doi.startswith("10.")
            }
            if known_dois and bare_doi(item.doi) not in known_dois:
                target = None
        if not target:
            skipped += 1
            continue
        # Prefer stable identifiers to avoid ambiguous-slug errors in trellis link
        target_slug = target.get("id") or target.get("uuid") or _node_slug(target)
        if not target_slug:
            skipped += 1
            continue
        target_uuid = None
        if source_uuid and trellis._is_uuid(source_uuid):
            target_uuid = (
                target_slug
                if trellis._is_uuid(target_slug)
                else trellis._resolve_to_uuid(target_slug)
            )
        # Never link a paper to itself. A reference item with no stable identifier
        # falls through to title matching and can resolve back to the source node
        # (e.g. an S2 reference list that echoes the paper's own title), producing
        # a spurious self-citation edge.
        if (
            (target_uuid and source_uuid == target_uuid)
            or target_slug == source_ref
            or _node_slug(target) == slug
        ):
            skipped += 1
            continue
        if edge_index is None:
            result = trellis.link_nodes(source_ref, target_slug, "references")
        else:
            result = trellis.link_nodes(
                source_ref,
                target_slug,
                "references",
                edge_index=edge_index,
                edge_lock=edge_lock,
            )
        if result.get("ok"):
            linked += 1
        else:
            skipped += 1
    return LinkResult(linked=linked, skipped=skipped)


def verify_outcome(slug: str, edge_count: int = 0) -> VerifyResult:
    try:
        node = trellis.get_node(slug)
        ref = (node.get("metadata") or {}).get("reference") or {}
        items = (ref.get("outbound_citations") or {}).get("items")
        pipeline_status = None
        for tag in node.get("tags") or []:
            if str(tag).startswith("pipeline:"):
                pipeline_status = str(tag).split(":", 1)[1]
                break
        return VerifyResult(
            node_exists=True,
            has_citation_metadata=isinstance(items, list) and bool(items),
            pipeline_status=pipeline_status,
            # Count of citation edges linked during this run, supplied from LinkResult.
            edge_count=edge_count,
        )
    except Exception as exc:
        logger.warning("verify_outcome slug=%r failed: %s", slug, exc)
        return VerifyResult(
            node_exists=False,
            has_citation_metadata=False,
            pipeline_status=None,
            edge_count=0,
        )


def format_metrics_table(metrics: BatchMetrics) -> str:
    lines = [
        "Batch metrics",
        (
            f"  total: {metrics.total_seconds:.2f}s | workers: {metrics.workers} | "
            f"nodes at index: {metrics.node_count_at_index}"
        ),
        "",
        f"  {'phase':<36} {'items':>7} {'wall':>10} {'per item':>10}",
        f"  {'-' * 36} {'-' * 7} {'-' * 10} {'-' * 10}",
    ]
    for phase in metrics.phases:
        lines.append(
            f"  {phase.name:<36} {phase.items:>7} "
            f"{phase.wall_seconds:>9.2f}s {phase.per_item_seconds:>9.2f}s"
        )
    return "\n".join(lines)


def _as_raw_input(item: "str | dict") -> dict:
    # A batch item is either a bare DOI string (the historical contract) or a
    # full record dict from a non-DOI source (e.g. an RIS entry with only a
    # title). Both funnel through parse_input so there is exactly one ingestion
    # path; a string is just the degenerate {"doi": ...} case.
    if isinstance(item, str):
        return {"doi": item}
    if isinstance(item, dict):
        return item
    raise TypeError(f"batch item must be str or dict, got {type(item).__name__}")


def _item_doi(item: "str | dict") -> Optional[str]:
    # Prefetch keys are DOIs; dict records without one fall back to per-paper
    # enrichment inside resolve_identity, so absence here is expected.
    if isinstance(item, str):
        return item
    if isinstance(item, dict):
        return item.get("doi")
    return None


def resolve_and_upsert(
    item: tuple[int, "str | dict"],
    outcomes: list[IngestionOutcome],
    prefetched_for_doi,
    resolve_timings: list[float],
    upsert_timings: list[float],
    timing_lock: threading.Lock,
    index: dict,
    node_lock: Optional[threading.Lock] = None,
) -> Optional[tuple[int, str, str]]:
    idx, raw_item = item
    outcome = outcomes[idx]
    try:
        outcome.parse = parse_input(_as_raw_input(raw_item))
        doi = _item_doi(raw_item)
        t0 = time.perf_counter()
        outcome.resolve = resolve_identity(
            outcome.parse, prefetched=prefetched_for_doi(doi) if doi else None
        )
        resolve_elapsed = time.perf_counter() - t0
        outcome.dedup = find_existing_indexed(outcome.resolve, index)
        t0 = time.perf_counter()
        outcome.upsert = upsert_node(
            outcome.resolve, outcome.dedup, index=index, node_lock=node_lock
        )
        upsert_elapsed = time.perf_counter() - t0
        with timing_lock:
            resolve_timings.append(resolve_elapsed)
            upsert_timings.append(upsert_elapsed)
        if not _has_pipeline_status(
            outcome.dedup.existing_node if outcome.dedup else None, "digested"
        ):
            try:
                # Mark the fetch/link span as recoverable in-flight per
                # AGENT-CONTRACT.md crash recovery. This marker is best-effort:
                # final status is assigned after verification, so marker
                # failures must not downgrade an otherwise successful paper.
                trellis.set_pipeline_status(outcome.upsert.slug, "digesting")
            except Exception as e:
                logger.warning(
                    "failed to mark slug=%r as pipeline:digesting: %s",
                    outcome.upsert.slug,
                    e,
                )
        citation_doi = outcome.resolve.doi or doi
        return idx, citation_doi, outcome.upsert.slug
    except Exception as e:
        outcome.errors.append(str(e))
        return None


def fetch_and_store(
    item: tuple[int, str, str],
    outcomes: list[IngestionOutcome],
    prefetched_for_doi,
    items: "list[str | dict]",
) -> Optional[tuple[int, str, CitationResult]]:
    idx, doi, slug = item
    outcome = outcomes[idx]
    try:
        item_doi = _item_doi(items[idx])
        prefetched = prefetched_for_doi(item_doi) if item_doi else None
        citations = fetch_outbound_citations(
            doi or "", prefetched=prefetched.citations if prefetched else None
        )
        outcome.citation_store = store_citations(slug, citations)
        return idx, slug, citations
    except Exception as e:
        outcome.errors.append(str(e))
        return None


def link_stored(
    item: tuple[int, str, CitationResult],
    outcomes: list[IngestionOutcome],
    index: dict,
    edge_index: set[tuple[str, str, str]] = None,
    edge_lock: threading.Lock = None,
) -> Optional[int]:
    idx, slug, citations = item
    outcome = outcomes[idx]
    try:
        if edge_index is None:
            outcome.link = link_citations(slug, citations, index=index)
        else:
            outcome.link = link_citations(
                slug,
                citations,
                index=index,
                edge_index=edge_index,
                edge_lock=edge_lock,
            )
        return idx
    except Exception as e:
        outcome.errors.append(str(e))
        return None


def reverse_materialize_upserted(
    item: tuple[int, str, str],
    outcomes: list[IngestionOutcome],
    index: dict,
) -> None:
    idx, citation_doi, slug = item
    outcome = outcomes[idx]
    try:
        resolved = outcome.resolve
        doi = (resolved.doi if resolved else None) or citation_doi
        trellis.reverse_materialize(slug, doi=doi, index=index)
    except Exception as e:
        outcome.errors.append(str(e))


def verify_upserted(
    item: tuple[int, str, str],
    outcomes: list[IngestionOutcome],
) -> None:
    idx, _doi, slug = item
    outcome = outcomes[idx]
    try:
        outcome.verify = verify_outcome(
            slug,
            edge_count=(outcome.link.linked if outcome.link else 0),
        )
    except Exception as e:
        outcome.errors.append(str(e))


def set_final_pipeline_status(
    item: tuple[int, str, str],
    outcomes: list[IngestionOutcome],
) -> None:
    idx, _doi, slug = item
    outcome = outcomes[idx]
    try:
        if not outcome.errors:
            if not outcome.verify or not outcome.verify.node_exists:
                outcome.errors.append("Node verification failed")
            elif not outcome.verify.has_citation_metadata:
                outcome.errors.append(
                    "Citation enrichment incomplete: no usable bibliography"
                )
        status = _classify_failure(outcome.errors) if outcome.errors else "digested"
        trellis.set_pipeline_status(slug, status)
        if outcome.errors:
            trellis.annotate_node(
                slug,
                f"[{date.today().isoformat()}] backfill {status}: {outcome.errors[0]}",
            )
    except Exception as e:
        outcome.errors.append(str(e))


_TOPICAL_TAG_PREFIXES = ("mesh:", "field:", "type:")


def _has_topical_backfill_tags(node: dict) -> bool:
    return any(
        str(tag).startswith(_TOPICAL_TAG_PREFIXES) for tag in node.get("tags") or []
    )


def _doi_from_node(node: dict) -> Optional[str]:
    doi = bare_doi(node.get("uri"))
    if doi:
        return doi
    reference = (node.get("metadata") or {}).get("reference", {})
    if isinstance(reference, dict):
        doi = bare_doi(reference.get("doi"))
        if doi:
            return doi
    for tag in node.get("tags") or []:
        tag = str(tag)
        if tag.startswith("doi:"):
            doi = bare_doi(tag)
            if doi:
                return doi
    return None


def _record_from_node(node: dict) -> dict:
    """
    Reconstruct a parse_input-shaped record from a stored node, so a DOI-less
    node (e.g. a legacy title-only scaffold stub) can be re-fed through
    ingest_batch's dict path instead of being dropped for lack of a DOI. Title
    and abstract live at the node top level; the rest is in metadata.reference.
    """
    reference = (node.get("metadata") or {}).get("reference") or {}
    if not isinstance(reference, dict):
        reference = {}
    return {
        "title": node.get("title"),
        "doi": _doi_from_node(node),
        "pmid": reference.get("pmid"),
        "abstract": node.get("abstract"),
        "authors": reference.get("authors") or [],
        "year": reference.get("year"),
        "venue": reference.get("venue"),
    }


def backfill_nodes(
    workers: int = 8,
    only_missing: bool = False,
    statuses: tuple[str, ...] = ("queued", "scaffolded", "failed"),
    chunk_size: int = 100,
) -> tuple[list[IngestionOutcome], BackfillResult]:
    """
    Full re-scan of existing entries through the SAME pipeline used for new
    instantiation. DOI-bearing nodes are re-fed as bare DOI strings; DOI-less
    nodes (e.g. legacy title-only scaffold stubs) are re-fed as dict records via
    ingest_batch's str|dict contract, so the pipeline can resolve a locator from
    the title instead of dropping them. Either way ingest_batch updates the node
    in place through upsert_node's dedup-merge path (existing -> update, missing
    -> insert; no duplicates) while building the citation tags AND edges that
    older scaffold runs never produced. A node is skipped only when it has no
    DOI, PMID, or title of at least 10 characters to resolve on.

    only_missing=True is an optional optimization that skips nodes already
    carrying topical tags; the default (False) reprocesses every entry, which is
    what actually backfills citation edges (a node can have tags but no edges).
    """
    candidates = []
    seen_candidates = set()
    for status in statuses:
        for node in trellis.get_by_pipeline_status(status):
            identities = {
                value
                for value in (node.get("id"), node.get("uuid"), node.get("slug"))
                if value
            }
            if not identities:
                identities = {id(node)}
            if identities & seen_candidates:
                continue
            seen_candidates.update(identities)
            candidates.append(node)

    result = BackfillResult(
        candidates=len(candidates),
        resolvable=0,
        processed=0,
        skipped_no_doi=0,
        skipped_already_tagged=0,
    )

    items: list["str | dict"] = []
    for node in candidates:
        if only_missing and _has_topical_backfill_tags(node):
            result.skipped_already_tagged += 1
            continue
        doi = _doi_from_node(node)
        if doi:
            # DOI-bearing: feed the bare DOI string so it joins the batch prefetch.
            items.append(doi)
            continue
        # No DOI: re-feed the stored record as a dict so ingest_batch's dict path
        # can resolve a locator from the title (S2/PubMed/Crossref) instead of
        # dropping the node. Skip only when there is nothing to resolve on.
        record = _record_from_node(node)
        try:
            parse_input(record)
        except ValueError:
            result.skipped_no_doi += 1
            continue
        items.append(record)

    result.resolvable = len(items)
    if not items:
        return [], result

    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")

    all_outcomes: list[IngestionOutcome] = []
    # Reuse the instantiation pipeline verbatim per chunk: resolve ->
    # dedup-merge upsert -> fetch citations -> link edges -> verify -> status.
    # Each chunk builds its own index inside ingest_batch so later chunks can see
    # nodes and edges created by earlier chunks.
    for start in range(0, len(items), chunk_size):
        chunk = items[start : start + chunk_size]
        outcomes, _metrics = ingest_batch(chunk, workers=workers)
        all_outcomes.extend(outcomes)
        for outcome in outcomes:
            if outcome.errors:
                status = _classify_failure(outcome.errors)
                if status == "needs-review":
                    result.needs_review += 1
                else:
                    result.failed += 1
                result.errors.extend(outcome.errors)
                continue
            result.processed += 1
            if outcome.link is not None:
                result.edges_linked += outcome.link.linked
            if outcome.citation_store is not None:
                result.citations_stored += outcome.citation_store.stored
    return all_outcomes, result


def ingest_batch(
    items: "list[str | dict]", workers: int = 8, ris_sink=None
) -> tuple[list[IngestionOutcome], BatchMetrics]:
    # items: a list whose elements are either bare DOI strings (historical
    # contract) or full record dicts (e.g. RIS entries, possibly DOI-less).
    # There is one ingestion path: every element is normalized by parse_input
    # inside resolve_and_upsert. DOI strings still drive the S2 batch prefetch;
    # dict records contribute their DOI to the prefetch when they have one and
    # otherwise fall back to per-paper enrichment in resolve_identity.
    # ris_sink: optional callable (e.g. RisSink().append) that receives every
    # resolved paper; None defers to RIS_SINK_PATH (see pipeline.ris_sink).
    batch_t0 = time.perf_counter()
    phases: list[PhaseMetrics] = []

    def add_phase(name: str, wall_seconds: float, count: int) -> None:
        per_item_seconds = wall_seconds / count if count else 0.0
        phases.append(
            PhaseMetrics(
                name=name,
                wall_seconds=wall_seconds,
                per_item_seconds=per_item_seconds,
                items=count,
            )
        )

    from pipeline.aggregator import batch_resolve

    t0 = time.perf_counter()
    prefetch_dois = [doi for doi in (_item_doi(item) for item in items) if doi]
    resolved_map = batch_resolve(prefetch_dois)
    elapsed = time.perf_counter() - t0
    add_phase("phase0 batch resolve", elapsed, len(items))

    def prefetched_for_doi(doi: str):
        key = bare_doi(doi)
        return resolved_map.get(key.lower()) if key else None

    t0 = time.perf_counter()
    index = trellis.build_node_index()
    elapsed = time.perf_counter() - t0
    node_count_at_index = len(index)
    add_phase("index build", elapsed, node_count_at_index)

    outcomes = [IngestionOutcome() for _ in items]
    resolve_timings: list[float] = []
    upsert_timings: list[float] = []
    timing_lock = threading.Lock()
    node_lock = threading.Lock()

    t0 = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as executor:
        phase1_results = list(
            executor.map(
                lambda item: resolve_and_upsert(
                    item,
                    outcomes,
                    prefetched_for_doi,
                    resolve_timings,
                    upsert_timings,
                    timing_lock,
                    index,
                    node_lock,
                ),
                enumerate(items),
            )
        )
    elapsed = time.perf_counter() - t0
    add_phase("phase1 resolve+upsert", elapsed, len(items))
    add_phase(
        "phase1 resolve_identity aggregate", sum(resolve_timings), len(resolve_timings)
    )
    add_phase("phase1 upsert_node aggregate", sum(upsert_timings), len(upsert_timings))

    upserted = [result for result in phase1_results if result is not None]
    t0 = time.perf_counter()
    index = trellis.build_node_index()
    elapsed = time.perf_counter() - t0
    add_phase("index rebuild", elapsed, len(index))

    t0 = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as executor:
        list(
            executor.map(
                lambda item: reverse_materialize_upserted(item, outcomes, index),
                upserted,
            )
        )
    elapsed = time.perf_counter() - t0
    add_phase("reverse materialize", elapsed, len(upserted))

    t0 = time.perf_counter()
    try:
        edge_index = trellis.build_edge_index()
    except Exception as exc:
        logger.warning(
            "edge index build failed; falling back to per-link fail-closed checks: %s",
            exc,
        )
        edge_index = None
    elapsed = time.perf_counter() - t0
    add_phase("edge index build", elapsed, len(edge_index) if edge_index else 0)
    edge_lock = threading.Lock()

    t0 = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as executor:
        phase2_results = list(
            executor.map(
                lambda item: fetch_and_store(item, outcomes, prefetched_for_doi, items),
                upserted,
            )
        )
    elapsed = time.perf_counter() - t0
    add_phase("phase2 fetch+store", elapsed, len(upserted))

    stored = [result for result in phase2_results if result is not None]

    t0 = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as executor:
        list(
            executor.map(
                lambda item: link_stored(item, outcomes, index, edge_index, edge_lock),
                stored,
            )
        )
    elapsed = time.perf_counter() - t0
    add_phase("phase3 link", elapsed, len(stored))

    t0 = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as executor:
        list(executor.map(lambda item: verify_upserted(item, outcomes), upserted))
    elapsed = time.perf_counter() - t0
    add_phase("phase4 verify", elapsed, len(upserted))

    t0 = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as executor:
        list(
            executor.map(
                lambda item: set_final_pipeline_status(item, outcomes), upserted
            )
        )
    elapsed = time.perf_counter() - t0
    add_phase("phase5 status", elapsed, len(upserted))

    # RIS sink: a side output of resolution, independent of Trellis. Runs on the
    # main thread after all phases; a sink failure is logged, never fatal.
    from pipeline.ris_sink import sink_from_env

    sink = ris_sink if ris_sink is not None else sink_from_env()
    if sink is not None:
        for outcome in outcomes:
            if outcome.resolve and outcome.resolve.title:
                try:
                    sink(outcome.resolve)
                except Exception as exc:
                    logger.warning(
                        "ris_sink failed for %r: %s", outcome.resolve.title, exc
                    )

    metrics = BatchMetrics(
        phases=phases,
        total_seconds=time.perf_counter() - batch_t0,
        workers=workers,
        node_count_at_index=node_count_at_index,
    )
    return outcomes, metrics


if __name__ == "__main__":
    import argparse

    from dotenv import load_dotenv

    load_dotenv()
    parser = argparse.ArgumentParser()
    parser.add_argument("--doi")
    parser.add_argument("--pmid")
    parser.add_argument("--title")
    parser.add_argument(
        "--batch-file", help="JSON file with list of DOIs to process in batch"
    )
    parser.add_argument("--workers", type=int, default=8)
    args = parser.parse_args()
    if args.batch_file:
        with open(args.batch_file, "r", encoding="utf-8") as f:
            dois = json.load(f)
        if not isinstance(dois, list) or not all(isinstance(doi, str) for doi in dois):
            parser.error("--batch-file must contain a JSON list of DOI strings")
        outcomes, metrics = ingest_batch(dois, workers=args.workers)
        summary = {
            "total": len(outcomes),
            "succeeded": sum(1 for outcome in outcomes if not outcome.errors),
            "failed": sum(1 for outcome in outcomes if outcome.errors),
            "created": sum(
                1 for outcome in outcomes if outcome.upsert and outcome.upsert.created
            ),
            "updated": sum(
                1
                for outcome in outcomes
                if outcome.upsert and not outcome.upsert.created
            ),
        }
        print(
            json.dumps(
                {
                    "summary": summary,
                    "metrics": dataclasses.asdict(metrics),
                    "outcomes": [dataclasses.asdict(outcome) for outcome in outcomes],
                },
                indent=2,
                default=str,
            )
        )
        print()
        print(format_metrics_table(metrics))
        raise SystemExit(0)
    raw = {
        k: v
        for k, v in {"doi": args.doi, "pmid": args.pmid, "title": args.title}.items()
        if v
    }
    if not raw:
        parser.error("Provide at least one of --doi, --pmid, --title")
    # A single reference is just a one-item batch through the one pipeline.
    outcomes, _metrics = ingest_batch([raw])
    print(json.dumps(dataclasses.asdict(outcomes[0]), indent=2, default=str))
