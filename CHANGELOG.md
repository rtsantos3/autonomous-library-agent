# Changelog

All notable changes to the autonomous-library-agent are recorded here. Format
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Fixed
- Provider requests verify TLS against the operating system's trust store
  (`truststore`) instead of only the bundled `certifi` list. Ingestion now works
  behind TLS-inspecting proxies such as Zscaler whose root certificate is
  installed in the system keychain; previously every citation provider except
  PubMed failed with `CERTIFICATE_VERIFY_FAILED`.
- A PubMed record found by searching a DOI is accepted only when it carries
  that DOI. A DOI that PubMed does not index (for example a Zenodo record) no
  longer resolves to an unrelated paper.

## [0.2.0] - 2026-12-01

### Added
- Codex plugin: `.codex-plugin/plugin.json`, `codex.mcp.json`, and a Codex
  marketplace catalog. Codex installs the plugin from the same repository with
  `codex plugin marketplace add` and `codex plugin add`, with a 10-minute first
  start and a 30-minute tool timeout.
- The plugin builds its own Python environment on first start from the
  hash-pinned, wheels-only `requirements.lock`. Claude Code, Codex, and OMP need
  only `python3` 3.10 or later and `trellis`; no Conda environment or `python`
  on `PATH`.
- Optional provider credentials: Claude Code prompts for them as sensitive
  plugin settings; Codex and OMP read `LIBRARY_AGENT_*` variables. Provider keys
  set for other tools are no longer forwarded to the MCP engine.
- Directory listing metadata (icon, support, privacy, and terms links),
  `PRIVACY.md`, and `scripts/release/build_deploy.sh`, which builds the
  Anthropic `deploy` branch and the OpenAI submission ZIP.

## [0.1.0] - 2026-11-06

### Added
- 2026-11-06: Add a self-hosted OMP/Claude Code marketplace catalog and release
  installation instructions. Update the ingestion PRD with the local MCP
  contract, verification evidence, and the boundary from the Eddy deployment.
- 2026-11-06: Adopt PolyForm Noncommercial License 1.0.0 for this project and
  declare its SPDX identifier in the plugin manifest. Dependency licenses remain
  separate.
- 2026-11-06: Local stdio MCP tools for OMP, Claude Code, and Codex. Each request
  names an existing Trellis workspace, explicit papers or RIS files, and an
  existing parent for ingestion. Preview is read-only. Input/source hashes and
  runtime receipts identify each invocation. The existing Hermes setup is unchanged.
- 2026-11-06: Reference creation accepts an explicit parent UUID as well as a slug,
  so local tools can select the parent without relying on an ambiguous name.
- 2026-10-24: Title fallbacks after Crossref (`METADATA_FALLBACKS`): DataCite,
  then OpenAlex, each exposing `metadata(doi)` like citation providers expose
  `retrieve(doi)`. Fixes "Could not resolve a title" for DataCite-registered
  DOIs (arXiv `10.48550/*`, Zenodo, theses) that PubMed, S2, and Crossref lack.
- 2026-10-24: RIS sink (`pipeline/ris_sink.py`). `RisSink(path).append(paper)`
  writes one deduped RIS record (DOI, else normalized title). `ingest_batch`
  takes `ris_sink=` and calls it for every resolved paper; with no argument the
  hook runs only when `RIS_SINK_PATH` is set. Default path:
  `~/git_repos/vault/references/library.ris`.
- 2026-10-24: Configurable parent project. `TRELLIS_PROJECT_SLUG` overrides
  `microbiome-research-library` so other workspaces can host new references.
- 2026-10-24: RIS importer drop-folder options: `--parent`, `--archive`,
  `--notes-dir` (stub notes bound as node files), `--ris-sink`, and an
  exact-title Crossref DOI lookup for DOI-less records (`--no-crossref` skips
  it). The sink's own output file is never read as input.
- 2026-10-23: Add Europe PMC, OpenAlex, and OpenCitations indexed references to
  the citation union. Isolate all five retrieval APIs behind the same citation
  record contract. Preserve index-only IDs, partial results, and provenance.
- 2026-10-22: Collect the union of Semantic Scholar and Crossref references, with
  identifier deduplication, per-reference sources, and provider availability.
- RIS-based ingestion: `ingest_batch` accepts `list[str | dict]`, so DOI-less
  records (e.g. title-only RIS entries) flow through the same pipeline as bare
  DOIs via `parse_input`.
- Intra-batch node dedup: identical records within one batch converge onto a
  single node under a live-index re-check (`node_lock`).
- README: ASCII pipeline map (entrypoints → phases 0–5 → single write layer).
- AGENT-CONTRACT: graph read/query surface (`grep`, `subgraph`, `path`) added to
  the CLI reference and to Mode 2, plus `ingest_batch` recipes and edge cases
  (single item, mixed batch, title-only, partial/PMID-only, failure isolation).

### Changed
- Single ingestion path: `ingest_batch` is the one entry point; single-paper
  requests are a one-item batch (`ingest_batch([record])[0]`).
- Backfill re-feeds DOI-less nodes as record dicts instead of dropping them.
- Title-only records with sufficient basic metadata still enrich (removed the
  `has_sufficient_title_only_metadata` short-circuit); Crossref runs when a DOI
  is absent or no title resolved.
- `_make_tags`: topical tags (`mesh:`/`kw:`/`field:`/`type:`) are re-derived only
  when the resolved record carries topical data, otherwise preserved, so a sparse
  re-ingest never wipes a previously enriched node.
- `_classify_failure`: `locator` errors route to `needs-review`.

### Removed
- Divergent `ingest_reference_pipeline` second path and the per-node
  `find_existing` subprocess dedup (superseded by the index-based
  `find_existing_indexed`).
- Legacy single-paper scaffolder scripts (`scaffold_from_endnote.py`,
  `bulk_scaffold.py`, `feed_csv.py`, `ingest.py`, `link_citations.py`) and the
  `test_pipeline_20` benchmark.
- Root-level dev/planning clutter: `SYSTEM_PROMPT.md` (superseded by
  `AGENT-CONTRACT.md`), `HANDOFF.md`, the `01`–`04` design docs, `plans/`,
  `docs/journal_log.md`, and `seed.py` (superseded by
  `scripts/import_ris_network.py`).

### Fixed
- 2026-10-23: Conflicting preprint/publication PMIDs no longer duplicate an exact
  DOI match. Preserve distinct DOIs and keep ambiguous secondary matches separate.
- 2026-10-23: Resolve direct and transitive citation ambiguity before merging.
  Preserve stable-ID anchors across generic titles and allow unambiguous title
  bridges. Reject DOI-conflicting or ambiguous graph targets without rejecting
  valid non-DOI URL locators.
- 2026-10-23: Retain PMID-only and S2-ID-only batch references. Europe PMC no
  longer lets an explicitly reference-less MED hit suppress an indexed PMC list.
- 2026-10-22: Empty or unavailable bibliographies no longer pass verification
  or reach `pipeline:digested`. They retain an incomplete citation status and
  finish as `pipeline:needs-review`. S2 publisher-withheld notices are preserved.
- RIS keywords are no longer dropped unconditionally. `parse_input` now accepts a
  `keywords` field and `resolve_identity` keeps source-side RIS `KW` as a
  fallback floor when enrichment resolves no keywords of its own — enrichment
  keywords still win when present, so only enrichment-miss records are affected
  (previously they were left with no `kw:` tags).
- AGENT-CONTRACT: `o.verify.pipeline_status` is a phase-4 (pre-final) snapshot,
  not the committed status; documented that final status is derived from
  `o.errors` (`digested`, else `_classify_failure`).

### Verified
- 2026-10-23: Full canonical suite, including network integration cases: 358 passed.
- 2026-10-23: Independent `gpt-6-sol` and `gpt-6-luna` source reviews identified
  retrieval and identity gaps. Accepted findings have regression coverage and
  focused closure reviews reported no remaining findings in scope. One claimed
  S2 parser crash was rejected by an executed reproduction.
- 2026-10-23: Five-provider intake passed for six microbiome RIS papers in an
  isolated Trellis workspace. Repeat intake preserved node and edge IDs.
  Retrieval without invoking Crossref returned 75 unique indexed references.
  Focused checks: 148 passed; suppressing ambiguity detection caused 11 expected
  assertion failures, then restoration passed all 148.
- All `ingest_batch` input shapes exercised against the live LAD_library graph
  (2958 nodes): single DOI string, single dict, mixed batch, title-only,
  PMID-only, failure isolation, and intra-batch duplicate. Net new nodes: 0 (all
  dedup-merged); cross-identifier dedup converged DOI/PMID/title onto one node;
  one malformed record errored in isolation without aborting its batch; repeated
  re-ingest added no duplicate edges (idempotent).
- Integration suite (`-m integration`, isolated `ephemeral_trellis` workspace)
  extended to cover: locator-less record → needs-review (no node created),
  per-item failure isolation in a mixed batch, RIS-keyword fallback on an
  enrichment miss, cross-identifier dedup convergence (DOI/PMID/title → one
  node), and the PMID-only input shape.
- Offline suite: 225 passed, 13 skipped (integration tests skipped by default).
