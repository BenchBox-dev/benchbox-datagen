# TPC-DI dictionaries

The files under `dicts/` are copied unchanged from the `PDGF/dicts/` directory of the TPC-DI
tools distribution `TPC-DI_Tools_v1.1.0.zip` (DIGen 1.1.0 with PDGF v2.5), by
`tools/gen_tpcdi_schema.py`. They are embedded into the library so that generating TPC-DI data
needs no Java and no download. Only the dictionaries the generated tables use are copied.

The distribution's `tpc-e/` dictionaries come from the Transaction Processing Performance
Council's TPC-E data; the others (`Family-Names.dict`, `Given-Names.dict`) are shipped with PDGF,
Copyright (c) bankmark UG (haftungsbeschraenkt). Embedding them is an owner decision (2026-12-02).
The library contains no PDGF or DIGen code.
