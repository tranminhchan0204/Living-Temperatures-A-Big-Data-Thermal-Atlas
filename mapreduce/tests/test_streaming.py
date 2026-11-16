"""Independent calendar-window oracle for the actual streaming entry points."""
import csv
import datetime as dt
import io
from pathlib import Path
import subprocess
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]


def pipeline(rows):
    data = io.StringIO()
    csv.writer(data).writerows(rows)
    mapped = subprocess.run([sys.executable, str(ROOT/'mapper.py')], input=data.getvalue(), text=True, capture_output=True, check=True)
    shuffled = '\n'.join(sorted(mapped.stdout.splitlines())) + '\n'
    return subprocess.run([sys.executable, str(ROOT/'reducer.py')], input=shuffled, text=True, capture_output=True)


class StreamingTest(unittest.TestCase):
    def test_calendar_windows_nulls_leap_year_and_scale(self):
        # Gaps, both window boundaries, year boundary, leap day, zero, negatives,
        # leading-zero IDs, and a gauge with only null observations.
        original = [('001', '2023-12-31', -2), ('001', '2024-01-06', 0),
                    ('001', '2024-01-07', 7), ('001', '2024-01-29', 20),
                    ('001', '2024-01-30', ''), ('001', '2024-02-29', 30),
                    ('002', '2024-02-29', '')]
        for scale in (1, 10):
            rows = [(site if scale == 1 else f'{site}_c{i}', day, value)
                    for i in range(scale) for site, day, value in original]
            result = pipeline(list(reversed(rows)))
            self.assertEqual(result.returncode, 0, result.stderr)
            actual = {(r[0], r[1]): r[2:] for r in csv.reader(io.StringIO(result.stdout))}
            self.assertEqual(len(actual), len(rows))
            for site, day, _ in rows:
                expected = []
                for days in (7, 30):
                    values = [float(v) for s, d, v in rows if s == site and v != '' and
                              0 <= (dt.date.fromisoformat(day)-dt.date.fromisoformat(d)).days < days]
                    expected += [f'{sum(values)/len(values):.4f}' if values else '', str(len(values))]
                self.assertEqual(actual[site, day], expected)

    def test_duplicates_fail(self):
        result = pipeline([('001', '2024-01-01', 1)] * 2)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('Duplicate gauge-day', result.stderr)

    def test_invalid_temperature_fails(self):
        for value in ('nan', 'inf', 'oops'):
            with self.assertRaises(subprocess.CalledProcessError):
                pipeline([('001', '2024-01-01', value)])


if __name__ == '__main__':
    unittest.main()
