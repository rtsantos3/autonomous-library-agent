# Privacy

Autonomous Library Agent runs entirely on your computer. Its authors operate no
server, collect no telemetry, and receive none of your data.

## What leaves your computer

`library_preview` makes no network requests.

`library_ingest` sends the paper identifiers and titles you selected (DOI, PMID,
or title) to these public bibliographic services, which return metadata and
reference lists:

| Service | Host | Optional credential sent |
|---|---|---|
| PubMed (NCBI E-utilities) | `eutils.ncbi.nlm.nih.gov` | NCBI API key |
| Semantic Scholar | `api.semanticscholar.org` | Semantic Scholar API key |
| Crossref | `api.crossref.org` | Contact email |
| DataCite | `api.datacite.org` | None |
| OpenAlex | `api.openalex.org` | OpenAlex API key |
| Europe PMC | `www.ebi.ac.uk` | None |
| OpenCitations | `api.opencitations.net` | OpenCitations access token |

Each credential goes only to its own service. The plugin does not send file
paths, the contents of your Trellis graph, RIS files, or other local files to
any service. Each service handles requests under its own privacy policy.

On first start, the plugin downloads its pinned Python dependencies from the
Python Package Index (`pypi.org` and `files.pythonhosted.org`). The download
contains no personal data.

## What is stored

Paper metadata and citation links are written to the Trellis directory you name
in each request. The Python environment is stored in the plugin's data directory
(Claude Code) or in `~/Library/Caches/autonomous-library-agent` (macOS) or
`~/.cache/autonomous-library-agent` (Linux). Credentials are stored by your
agent client, not by this plugin.

## Contact

Report privacy questions at
<https://github.com/rtsantos3/autonomous-library-agent/issues>.
