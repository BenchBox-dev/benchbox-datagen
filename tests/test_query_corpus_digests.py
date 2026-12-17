import gzip
import hashlib
import json
import os
from pathlib import Path

import pytest

CHECKOUT = os.environ.get("BENCHBOX_CHECKOUT")
COMMITTED = json.loads((Path(__file__).parent / "data" / "query_corpus_sha256.json").read_text(encoding="utf-8"))


def test_query_corpus_digests_match_the_pinned_corpus():
    if CHECKOUT is None:
        if os.environ.get("CI"):
            pytest.fail("BENCHBOX_CHECKOUT is required in CI for the query corpus digests")
        pytest.skip("BENCHBOX_CHECKOUT is not set")
    corpus = Path(CHECKOUT) / "tests/fixtures/tpc_query_corpus"
    for family, shards in COMMITTED.items():
        assert sorted(path.name for path in corpus.glob(f"{family}_*.jsonl.gz")) == sorted(shards)
        for name, digest in shards.items():
            with gzip.open(corpus / name, "rb") as handle:
                assert hashlib.sha256(handle.read()).hexdigest() == digest, name
