import report

LOG = """\
2026-12-01 10:00:00,000 INFO mapreduce.Job: Counters: 56
\tFile System Counters
\t\tFILE: Number of bytes read=123
\tMap-Reduce Framework
\t\tMap input records=1001
\t\tMap output records=998
\t\tCombine input records=998
\t\tCombine output records=10
\t\tReduce input records=10
\tHW3
\t\tBAD_LINES=3
\t\tBAD_FIELDS=3
elapsed_s=42
"""


def test_counters(tmp_path):
    p = tmp_path / "job.log"
    p.write_text(LOG)
    c = report.counters(str(p))
    assert c["Map input records"] == 1001
    assert c["Reduce input records"] == 10
    assert c["BAD_LINES"] == 3
    assert c["FILE: Number of bytes read"] == 123
    assert c["elapsed_s"] == 42


def test_fsck_block_line():
    line = (
        "0. BP-1-172.18.0.2-1:blk_1073741825_1001 len=33554432 Live_repl=3  "
        "[DatanodeInfoWithStorage[172.18.0.5:9866,DS-a,DISK], "
        "DatanodeInfoWithStorage[172.18.0.6:9866,DS-b,DISK]]"
    )
    m = report.BLOCK_RE.match(line)
    assert m and m.group(3) == "33554432" and m.group(4) == "3"
    assert report.NODE_RE.findall(m.group(5)) == ["172.18.0.5", "172.18.0.6"]


def job_log(tmp_path, name, combine_in, reduce_in):
    p = tmp_path / name
    p.write_text(
        "INFO mapreduce.Job: Counters: 56\n"
        "\tMap-Reduce Framework\n"
        "\t\tMap output records=998\n"
        f"\t\tCombine input records={combine_in}\n"
        f"\t\tReduce input records={reduce_in}\n"
        "\t\tReduce output records=5\n"
    )
    return str(p)


def test_compare_combiner_reduces_input(tmp_path, capsys):
    a = job_log(tmp_path, "a.log", 0, 998)
    assert report.compare(a, job_log(tmp_path, "b.log", 998, 10)) == 0
    assert "OK" in capsys.readouterr().out
    # combiner не подключился: вход reduce тот же
    assert report.compare(a, job_log(tmp_path, "c.log", 0, 998)) == 1
