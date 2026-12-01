# Autonomous Library Agent

A literature ingestion pipeline for the [Trellis stack](https://github.com/rtsantos3/Trellis).
It resolves paper metadata, deduplicates records and references, and stores papers
and citation links in a selected Trellis graph.

Inputs are DOI strings, PMID-bearing records, title-bearing records, or RIS files.
The local MCP adapter exposes the same Python engine to OMP, Claude Code, and
Codex. Direct Python and CLI entrypoints are also available.

Each local invocation specifies an existing Trellis directory and explicit paper
inputs. Ingestion also requires an existing parent node. No library registration
or workspace-wide intake scan is required.

## Pipeline

1. Resolve bibliographic identity through PubMed, Semantic Scholar, Crossref,
   DataCite, and OpenAlex as available.
2. Enrich authors, abstracts, publication details, and topical metadata.
3. Collect and deduplicate indexed references from Semantic Scholar, Crossref,
   Europe PMC, OpenAlex, and OpenCitations.
4. Create or update reference nodes and link cited papers already in the graph.
5. Return input hashes, engine identity, and per-record results.

## Trellis dependency

Trellis is the separate graph application and storage layer. All graph mutations
go through its CLI.

Install Trellis from its npm package:

**[@rtsantos3/trellis-app](https://www.npmjs.com/package/@rtsantos3/trellis-app)**

The local integration was exercised with this version:

```bash
npm install -g @rtsantos3/trellis-app@0.17.0-beta.1
trellis --help
```

That is a **prerelease**, not a stable-version recommendation. Review the
[Trellis documentation and releases](https://github.com/rtsantos3/Trellis)
before changing versions. Pin your chosen version for repeatable runs.

The npm package provides the required `trellis` command. Trellis is not bundled
in this repository.

## Requirements

You need:

- Python 3.10 or later, available as `python3`.
- Node.js 18 or later and npm for Trellis.
- The `trellis` executable on `PATH`.
- An initialized Trellis directory and an existing parent node for references.
- Network access to bibliographic providers for ingestion, and to the Python
  Package Index on the plugin's first start.

The plugin is tested on macOS and Linux and uses POSIX process groups and file
locks. Windows users should use a compatible environment such as WSL.

## Installation

### 1. Trellis workspace

Use an existing initialized Trellis directory and an existing parent node for
references. No library registry is required.

To create a new graph explicitly:

```bash
mkdir -p "$HOME/trellis-papers"
cd "$HOME/trellis-papers"
trellis init
trellis add project papers
```

From the selected Trellis directory, verify the parent:

```bash
trellis get papers --json
```

The result includes the node's `id`. Use that UUID as `parent` in tool requests
when the slug is ambiguous.

The local tools never initialize a graph or invent a parent node for you.

### 2. Agent clients

Claude Code, Codex, and OMP install the plugin from this repository's
marketplace. All three run the same stdio MCP server; these are agent-callable
tools, not separate implementations of the ingestion pipeline. Restart the
client after installing, and keep `trellis` on the `PATH` it starts with.

#### Claude Code

```bash
claude plugin marketplace add rtsantos3/autonomous-library-agent
claude plugin install autonomous-library-agent@autonomous-library-agent
```

Claude Code prompts for the optional provider credentials described under
[Credentials and permissions](#credentials-and-permissions).

#### Codex

```bash
codex plugin marketplace add rtsantos3/autonomous-library-agent
codex plugin add autonomous-library-agent@autonomous-library-agent
```

The Codex manifest allows 10 minutes for the first start and 30 minutes per
tool call. Check the resolved server with `codex mcp get library --json`.

#### OMP

```bash
omp plugin marketplace add rtsantos3/autonomous-library-agent
omp plugin install autonomous-library-agent@autonomous-library-agent
```

#### From a source checkout

```bash
git clone https://github.com/rtsantos3/autonomous-library-agent.git
cd autonomous-library-agent
git checkout v0.2.0
export LIBRARY_AGENT_ROOT="$PWD"
```

Load the checkout for one session with `claude --plugin-dir "$LIBRARY_AGENT_ROOT"`
or `omp --plugin-dir "$LIBRARY_AGENT_ROOT"`, or add it to Codex with
`codex plugin marketplace add "$LIBRARY_AGENT_ROOT"`. Marketplace installs follow
the default branch; use a tagged checkout when you need a fixed revision. Do not
load both copies in the same session.

### 3. First start

The plugin starts [`scripts/launch_mcp.py`](scripts/launch_mcp.py) with
`python3`. On the first start it creates a private virtual environment and
installs the exact packages in [`requirements.lock`](requirements.lock): every
package is pinned with SHA-256 hashes and installed from prebuilt wheels only,
so no package build scripts run. It uses `uv` when available and `pip`
otherwise. Later starts reuse the environment until the lockfile or interpreter
changes.

| Client | Environment location |
|---|---|
| Claude Code | The plugin's data directory, removed on uninstall |
| Codex and OMP on macOS | `~/Library/Caches/autonomous-library-agent/venvs/` |
| Codex and OMP on Linux | `$XDG_CACHE_HOME/autonomous-library-agent/venvs/` (default `~/.cache`) |

Installer output goes to a `.log` file beside the environment. The first start
takes a few seconds with prebuilt wheels. If your client gives up before it
finishes, the installation continues and the next connection reuses it. To build
the environment ahead of time from a checkout, run
`python3 scripts/launch_mcp.py --setup`.

### Manual environment

Direct Python and CLI use, development, and the tests use the Conda environment
instead of the plugin launcher. For a **new** environment:

```bash
conda env create -f environment.yml
conda activate autonomous-library-agent
python -m pip install -r requirements-mcp.txt
```

If the environment already exists, do not recreate it; activate it and install
`requirements-mcp.txt`.

To register that environment with Codex directly instead of installing the
plugin, add this to `~/.codex/config.toml` or a trusted project's
`.codex/config.toml`, replacing the absolute paths:

```toml
[mcp_servers.library]
command = "/absolute/path/to/env/bin/python"
args = ["/absolute/path/to/autonomous-library-agent/scripts/agent_mcp.py"]
tool_timeout_sec = 1800

[mcp_servers.library.env]
LIBRARY_AGENT_PYTHON = "/absolute/path/to/engine-python"
```

The `env` table is only needed when the server and engine use different Python
interpreters; otherwise the server runs the engine with its own interpreter.

### Hermes

The Hermes integration lives in
[LAD-LAB/KB-agent](https://github.com/LAD-LAB/KB-agent), under
`workflows/ladlab.literature`.

It has its own setup, authenticated transport context, publication, and feedback
behavior. This local plugin does not recreate or bypass those shared-lab controls.

## Targeted ingestion

The MCP server exposes two tools. Clients may add their own prefixes to the names.

| Tool | What it does |
|---|---|
| `library_preview` | Validates exact inputs and inspects existing identity matches. No provider requests or graph writes. |
| `library_ingest` | Resolves, enriches, deduplicates, and links only the selected papers. Writes to the specified graph. |

Use the **same arguments** for preview and the explicitly requested ingestion.
Replace the example directory and parent with values from your graph:

```json
{
  "workspace": "/absolute/path/to/your-trellis-directory",
  "parent": "papers",
  "records": ["10.1038/s41575-025-01077-5"]
}
```

- `workspace`: an absolute path to an existing initialized Trellis directory.
- `parent`: an existing node slug or UUID; required for ingestion. Prefer a UUID
  when a slug is ambiguous.
- `records`: explicit DOI strings or pipeline record objects containing DOI,
  PMID, or a title of at least 10 characters.
- `ris_paths`: absolute paths to individual RIS files, instead of or alongside
  `records`. Directories are not accepted.

For PMID input, use a record object instead of a bare string:

```json
{
  "workspace": "/absolute/path/to/your-trellis-directory",
  "parent": "papers",
  "records": [{"pmid": "22699609"}]
}
```

For example, ask your agent:

> Preview this paper in my specified Trellis directory under `papers`. Do not
> ingest it yet. Show me the target and input receipt.

Then, after checking the target:

> Ingest exactly those inputs into the same directory and parent. Report the
> committed node status and any errors.

Preview uses supplied identifiers and titles. Provider resolution during ingestion
can discover a different canonical identity, so preview is not a guaranteed final
match. Ingestion may also materialize citation relationships with existing papers.

## Scope and citation completeness

The local tools do **not** extract PDF text, generate scientific findings, scan
for more papers, process unrelated queued records, archive uploads, publish Git
changes, or send Slack messages. They also disable an inherited `RIS_SINK_PATH`
so a local request does not append to some other vault's bibliography.

In this pipeline, `digested` means bibliographic ingestion and citation processing
succeeded. It does **not** mean full-text extraction or scientific review is done.

An empty **stored** bibliography finishes as `pipeline:needs-review`, not
`pipeline:digested`. Zero citation links can still be valid if none of the cited
papers is already in your graph. A non-empty bibliography does not prove that
every published reference was recovered.

Reference collection is a **union, not a fallback chain**. Each item retains its
sources. Provider outcomes include `available`, `empty`, `unavailable`,
`withheld`, `partial`, and `failed`. A `withheld` notice indicates that the
publisher did not make references available. A failed provider does not discard
usable references from another provider, and an empty fetch does not erase a
previously stored non-empty bibliography.

The pipeline does not create a paper node for every cited reference. Expanding a
bibliography into hundreds of new papers is a different decision, not a side
effect of this tool.

## Reproducibility

Every successful local invocation returns a receipt with:

- The canonical target directory, selected parent, and explicit records.
- RIS paths and SHA-256 hashes of the input bytes.
- A hash of the complete input selection.
- The Python-source hash and the engine Git revision when Git metadata is available.
- Python interpreter and dependency versions.

Ingestion also reports node identities, committed pipeline status, provider
outcomes, and a hash of the stored citation records. `links_processed` includes
already-existing links; it is not a count of newly created edges.

Identical preview and ingestion arguments produce the same input hash. Each
request runs in a separate worker process and overrides inherited workspace
settings, so one request cannot switch another request's target environment.
Repeated ingestion reuses matched nodes and guards existing reference edges;
metadata, status, and annotations can still be refreshed.

Live providers and graph contents change. Receipts identify a run; they do not
archive provider responses or provide byte-identical offline replay. Pin the
source revision and runtime versions when comparing runs.

## Credentials and permissions

Provider credentials are optional; without them, requests use each provider's
public rate limits. They come from plugin settings, never from tool arguments.

In Claude Code, enter them in the plugin's configuration dialog. Each field is
marked sensitive and defaults to empty. In Codex and OMP, which have no plugin
settings dialog, export the variables below before starting the client:

| Variable | Sent only to |
|---|---|
| `LIBRARY_AGENT_NCBI_API_KEY` | `eutils.ncbi.nlm.nih.gov` |
| `LIBRARY_AGENT_S2_API_KEY` | `api.semanticscholar.org` |
| `LIBRARY_AGENT_OPENALEX_API_KEY` | `api.openalex.org` |
| `LIBRARY_AGENT_OPENCITATIONS_ACCESS_TOKEN` | `api.opencitations.net` |
| `LIBRARY_AGENT_CROSSREF_EMAIL` | `api.crossref.org` |

A value entered in Claude Code takes precedence over the variable. The MCP
adapter never forwards provider keys set for other tools (such as an ambient
`NCBI_API_KEY`) and does not load a target directory's `.env` file. Direct
Python/CLI ingestion keeps the conventional settings in
[`templates/.env.example`](templates/.env.example).

Provider requests carry the selected identifiers and titles, not file paths,
graph contents, or local files. See [PRIVACY.md](PRIVACY.md) for every network
destination, including the package download on first start.

The server runs with the local user's permissions. The workspace argument routes
the operation; it is **not a filesystem sandbox**. Enable the plugin only in
trusted clients and retain their write-approval policy.

Cancellation can leave partial graph writes. Inspect the affected node status
before retrying.

## Python and CLI usage

The canonical entrypoint is `pipeline.ingestion.ingest_batch`. Direct Python and
legacy CLI use environment/config bindings instead of per-call MCP arguments:

```bash
cd "$LIBRARY_AGENT_ROOT"
export TRELLIS_WORKSPACE=/absolute/path/to/your-trellis-directory
export TRELLIS_PROJECT_SLUG=papers
```

```python
from pipeline.ingestion import ingest_batch

outcomes, metrics = ingest_batch([
    "10.1038/s41575-025-01077-5"
])

for outcome in outcomes:
    print(outcome.upsert, outcome.errors)
```

Direct engine workspace resolution is `TRELLIS_WORKSPACE`, then `config.yml`
`workspace:`, then the parent of the source checkout. The MCP adapter overrides
that implicit selection with the explicit request target. Direct callers default
to parent `microbiome-research-library` unless `TRELLIS_PROJECT_SLUG` is set.

The legacy scripts provide broader operations. Check their `--help` output before
using directory import or backfill:

```bash
python scripts/import_ris_network.py /absolute/path/to/papers.ris
python scripts/backfill.py --help
./scripts/export_graph.sh
```

The RIS importer also supports explicit parent selection, archival, stub notes,
and a deduplicated RIS sink. Those are CLI options, not hidden MCP side effects.
The sink API is `pipeline.ris_sink.RisSink(path).append(paper)`; ingestion also
accepts `ris_sink=`. Monitor target selection uses `TRELLIS_WORKSPACE` rather than
`config.yml`.

For the older managed-library setup, `./setup.sh` prepares the named Conda
environment and local configuration, verifies prerequisites, can hydrate a graph
from an existing export, and runs offline checks. It is not required to register
a target for the local MCP tools.

## Architecture

- [`scripts/launch_mcp.py`](scripts/launch_mcp.py): plugin entry point; builds
  the locked Python environment and starts the server.
- [`scripts/agent_mcp.py`](scripts/agent_mcp.py): shared local MCP server.
- [`pipeline/local_agent.py`](pipeline/local_agent.py): one explicit request per
  worker process, with receipts and selected-target binding.
- [`pipeline/ingestion.py`](pipeline/ingestion.py): parse, resolve, deduplicate,
  store, link, verify, and assign status.
- [`pipeline/citations.py`](pipeline/citations.py) and
  [`pipeline/providers/`](pipeline/providers/): indexed reference collection and
  union/deduplication.
- [`pipeline/trellis.py`](pipeline/trellis.py): the graph-write boundary.
- [`scripts/migrations/`](scripts/migrations/): explicit data-repair utilities;
  inspect each script's options before applying a migration.

The same ingestion engine serves local tools, RIS import, and backfill. It
reuses non-empty S2 batch references, paginates S2 and Europe PMC retrieval, and
hydrates OpenAlex targets in bounded batches. DOI conflicts remain distinct;
ambiguous secondary identifiers cannot select a citation target.

See [`AGENT-CONTRACT.md`](https://github.com/rtsantos3/autonomous-library-agent/blob/master/AGENT-CONTRACT.md)
for the runtime contract and
[`docs/citation_provider_prd.md`](https://github.com/rtsantos3/autonomous-library-agent/blob/master/docs/citation_provider_prd.md)
for provider
identity rules and acceptance criteria. Full-text extraction is a separate stage
from this bibliographic pipeline.

## Distribution

One repository serves every client:

| Client | Manifest | MCP configuration |
|---|---|---|
| Claude Code, OMP | [`.claude-plugin/plugin.json`](.claude-plugin/plugin.json) | Inline in the manifest |
| Codex | [`.codex-plugin/plugin.json`](.codex-plugin/plugin.json) | [`codex.mcp.json`](codex.mcp.json) |

Claude Code and OMP read the catalog in
[`.claude-plugin/marketplace.json`](.claude-plugin/marketplace.json); Codex reads
[`.agents/plugins/marketplace.json`](.agents/plugins/marketplace.json). Keep the
`version` fields of both manifests equal. Each release is a `vX.Y.Z` tag with a
[GitHub release](https://github.com/rtsantos3/autonomous-library-agent/releases).
This plugin has no separate npm package. Trellis has its own npm distribution.

These self-hosted marketplaces are not listings in a curated directory. For
directory submissions, `scripts/release/build_deploy.sh [ref]` builds two
artifacts from a release tag, both without tests and development documents:

- The `deploy` branch: the source for
  [Anthropic's plugin directory](https://claude.com/docs/plugins/submit). Push it,
  then submit the repository with branch `deploy` and the repository root as
  plugin path at [claude.ai/directory/manage](https://claude.ai/directory/manage).
- `dist/autonomous-library-agent-<version>.zip`: the upload for
  [OpenAI's plugin directory](https://developers.openai.com/plugins/deploy/desktop-only).
  Plugins with a local MCP server are listed as desktop-only and require the
  submitting organization to be allowlisted by OpenAI first.

OMP has no curated directory; users install it from the marketplace above.

## Testing

Run the offline suite in the ingestion environment:

```bash
python -m pytest tests/ -q -m "not integration"
```

Exercise the local target-boundary checks with real isolated Trellis workspaces:

```bash
python -m pytest tests/test_local_agent.py -q -m integration
```

Other integration tests can require network access. Do not point tests at a
personal or shared library unless you explicitly intend to modify it.

## License

This project is source-available under the
[PolyForm Noncommercial License 1.0.0](LICENSE)
(`PolyForm-Noncommercial-1.0.0`). It is not an unrestricted MIT or OSI-approved
open-source release.

The license permits noncommercial purposes and the research, personal, and
organizational uses specified in its terms. Commercial uses outside those grants
require separate permission from the applicable copyright holders.

Trellis and other dependencies retain their own licenses.
