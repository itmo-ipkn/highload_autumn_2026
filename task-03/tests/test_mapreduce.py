import importlib.util
import io
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def module(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / "hadoop" / f"{name}.py")
    loaded = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(loaded)

    return loaded


mapper = module("mapper")
reducer = module("reducer")


class MapReduceTest(unittest.TestCase):
    def test_bad_rows_are_skipped_and_counted(self):
        source = io.StringIO(
            "1,2,purchase,2026-10-01T00:00:00Z,10.05\n"
            "broken,row\n"
            "2,3,purchase,2026-02-30T00:00:00Z,10.05\n"
            "3,3,purchase,2026-10-01T00:00:00Z,1.005\n"
        )
        output = io.StringIO()
        errors = io.StringIO()

        mapper.main(source, output, errors)

        self.assertEqual(output.getvalue(), "purchase\t1\t1005\n")
        self.assertEqual(errors.getvalue().count("reporter:counter:Events,BadRows,1"), 3)

    def test_combiner_can_run_repeatedly_without_changing_result(self):
        records = "purchase\t1\t1005\npurchase\t1\t-5\nrefund\t1\t-33\n"
        combined = io.StringIO()

        reducer.aggregate(io.StringIO(records), combined)

        twice = io.StringIO()

        reducer.aggregate(io.StringIO(combined.getvalue()), twice)

        self.assertEqual(twice.getvalue(), "purchase\t2\t1000\nrefund\t1\t-33\n")

    def test_quoted_fields_and_negative_cents(self):
        self.assertEqual(
            mapper.parse('1,2,"refund",2026-10-01T00:00:00Z,-0.01'), ("refund", -1)
        )


if __name__ == "__main__":
    unittest.main()
