# LDBC SNB SF1 dataset

This directory must contain the **LDBC SNB Interactive v1, Scale Factor 1 (SF1)**
dataset that Graphonauts benchmarks. At load time the CSVs are bind-mounted read-only
into each database container. The dataset payloads are **not** tracked in git (only this
README is) — download and extract them here before running `graphonauts load`.

## What to download

Two archive variants are required. Both ship ISO-8601 dates (the `StringDateFormatter`)
and carry identical graph data; they differ only in how foreign keys and multi-valued
properties (`email`, `language`) are laid out:

| Variant directory (after extraction)                          | Loaded by |
|---------------------------------------------------------------|-----------|
| `social_network-sf1-CsvMergeForeign-StringDateFormatter/`     | postgres, dgraph |
| `social_network-sf1-CsvCompositeMergeForeign-StringDateFormatter/` | neo4j, memgraph, arangodb, orientdb, nebulagraph, gremlin |

See [`docs/dataset.md`](../../../docs/dataset.md) for the full schema, exact SF1
cardinalities, and the per-engine variant mapping.

## Where to get it

Download the SF1 archives from the official LDBC SNB datasets page:

<https://ldbcouncil.org/benchmarks/snb/datasets/>

## How to extract

Place each downloaded `.tar.zst` archive in this directory and extract it here, so the
`social_network-sf1-…` folders land directly under `data/raw/sf1/`:

```bash
cd data/raw/sf1/
tar --zstd -xvf social_network-sf1-CsvMergeForeign-StringDateFormatter.tar.zst
tar --zstd -xvf social_network-sf1-CsvCompositeMergeForeign-StringDateFormatter.tar.zst
```

(The archive filenames may differ depending on the download; what matters is that
extraction produces the two `social_network-sf1-…` directories named above.)

The resulting layout should be:

```
data/raw/sf1/
├── README.md   (this file)
├── social_network-sf1-CsvMergeForeign-StringDateFormatter/
│   ├── static/    (organisation, place, tag, tagclass)
│   └── dynamic/   (person, forum, post, comment, edge & junction CSVs)
└── social_network-sf1-CsvCompositeMergeForeign-StringDateFormatter/
    ├── static/
    └── dynamic/
```

`graphonauts load <db>` fails fast with a clear message if the variant its adapter needs
is missing.
