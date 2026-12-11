"""Генератор, mapper и reducer без Hadoop: тот же конвейер, что в Streaming."""

import io
import json

import gen_events
import mapper
import pytest
import reducer

GOOD = "1,42,purchase,2026-10-03T11:22:33Z,54.20"


@pytest.mark.parametrize(
    ("line", "expected"),
    [
        (GOOD, ("purchase", 5420)),
        ("2,7,view,2026-09-01T00:00:00Z,0.00", ("view", 0)),
        ("3,7,refund,2026-11-30T23:59:59Z,5", ("refund", 500)),
        ("1,42,purchase,2026-10-03T11:22:33Z", "fields"),
        (GOOD + ",extra", "fields"),
        ("", "fields"),
        ("-1,42,purchase,2026-10-03T11:22:33Z,1.00", "event_id"),
        ("1,0,purchase,2026-10-03T11:22:33Z,1.00", "user_id"),
        ("1,user42,purchase,2026-10-03T11:22:33Z,1.00", "user_id"),
        ("1,42,VIEW,2026-10-03T11:22:33Z,1.00", "type"),
        ("1,42,add to cart,2026-10-03T11:22:33Z,1.00", "type"),
        ("1,42,view,2026-13-01T00:00:00Z,1.00", "produced_at"),
        ("1,42,view,2026-10-03,1.00", "produced_at"),
        ("1,42,view,2026-10-03T11:22:33Z,N/A", "amount"),
        ("1,42,view,2026-10-03T11:22:33Z,-5.00", "amount"),
        ("1,42,view,2026-10-03T11:22:33Z,12.345", "amount"),
        ("1,42,view,2026-10-03T11:22:33Z,NaN", "amount"),
        ("1,42,view,2026-10-03T11:22:33Z,1e3", "amount"),
        ("1,42,view,2026-10-03T11:22:33Z,1_000", "amount"),
        ("1,42,view,2026-10-03T11:22:33Z, 5", "amount"),
        ("1,42,view,2026-10-03T11:22:33Z,5.", "amount"),
        ("1,42,view,2026-10-03T11:22:33Z,99999999999", "amount"),
        ("1,42,purchase,2026-10-03T11:22:33Z,7.5", ("purchase", 750)),
    ],
)
def test_parse(line, expected):
    assert mapper.parse(line) == expected


def test_mapper_counters():
    out, err = io.StringIO(), io.StringIO()
    src = io.StringIO(f"{mapper.HEADER}\n{GOOD}\nbroken\n1,0,view,2026-10-03T11:22:33Z,0\n")
    mapper.run(src, out, err)
    assert out.getvalue() == "purchase\t1\t5420\n"
    counters = err.getvalue().splitlines()
    assert "reporter:counter:HW3,BAD_LINES,2" in counters
    assert "reporter:counter:HW3,BAD_FIELDS,1" in counters
    assert "reporter:counter:HW3,BAD_USER_ID,1" in counters


def test_reducer_combiner_and_final():
    lines = ["click\t1\t0\n", "purchase\t1\t150\n", "purchase\t2\t1999\n"]
    comb, final = io.StringIO(), io.StringIO()
    reducer.run(lines, comb, final=False)
    assert comb.getvalue() == "click\t1\t0\npurchase\t3\t2149\n"
    reducer.run(io.StringIO(comb.getvalue()), final, final=True)
    assert final.getvalue() == "click\t1\t0.00\npurchase\t3\t21.49\n"


def test_generator_deterministic(tmp_path):
    a, b = io.BytesIO(), io.BytesIO()
    ma = gen_events.generate(a, 0.5, 7)
    mb = gen_events.generate(b, 0.5, 7)
    assert a.getvalue() == b.getvalue() and ma == mb
    assert ma["bytes"] == len(a.getvalue()) >= 512 * 1024
    assert a.getvalue().startswith(gen_events.HEADER.encode() + b"\n")


def test_pipeline_matches_manifest():
    """generate -> map (по «сплитам») -> combiner -> sort -> reduce == манифест."""
    buf = io.BytesIO()
    manifest = gen_events.generate(buf, 3, 42)
    lines = buf.getvalue().decode().splitlines(keepends=True)
    assert manifest["bad_total"] > 0
    assert len(lines) == manifest["map_input_records"]

    combined, bad = [], {}
    for split in (lines[: len(lines) // 2], lines[len(lines) // 2 :]):
        out, err = io.StringIO(), io.StringIO()
        for k, v in mapper.run(split, out, err).items():
            bad[k] = bad.get(k, 0) + v
        comb = io.StringIO()
        reducer.run(sorted(out.getvalue().splitlines(keepends=True)), comb, final=False)
        combined += comb.getvalue().splitlines(keepends=True)
    final = io.StringIO()
    reducer.run(sorted(combined), final, final=True)

    got = {}
    for line in final.getvalue().splitlines():
        kind, count, amount = line.split("\t")
        got[kind] = {"count": int(count), "amount_cents": round(float(amount) * 100)}
    assert got == manifest["by_type"]
    assert {k: v for k, v in manifest["bad"].items() if v} == bad
    json.dumps(manifest)
