"""Exercise the installed-style CLI with saved telemetry documents."""

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

TOOL = Path(__file__).with_name('diff-telemetry.py')
PHASE = {'kind': 'compiler_phase', 'phase': 'semantic'}
SEAL = {'kind': 'file_seal', 'path': '/test/main.jai'}


def point(name, cpu, work):
    return {
        'name': name,
        'owners': {
            'header_pass': {'self_cpu_ns': cpu, 'self_wall_ns': cpu * 2, 'calls': 1}
        },
        'work': work,
    }


def report(milestones, totals):
    return {
        'schema': 'jai.compiler.telemetry.v1',
        'instrumented': True,
        'milestones': milestones,
        'owner_summary': totals,
    }


class TelemetryDiff(unittest.TestCase):
    def run_tool(self, left, right, *args):
        with tempfile.TemporaryDirectory() as root:
            baseline = Path(root) / 'base.json'
            candidate = Path(root) / 'candidate.json'
            baseline.write_text(json.dumps(left), encoding='utf-8')
            candidate.write_text(json.dumps(right), encoding='utf-8')
            return subprocess.run(
                [sys.executable, TOOL, baseline, candidate, *args],
                check=True,
                capture_output=True,
                text=True,
            ).stdout

    def test_compares_last_common_milestone_separately_from_exit(self):
        baseline = report(
            [point(PHASE, 2, {}), point(SEAL, 4, {'a': 9, 'removed': 6})],
            point(None, 10, {'a': 12}),
        )
        candidate = report(
            [point(PHASE, 3, {}), point(SEAL, 7, {'a': 12}), point(PHASE, 9, {})],
            point(None, 40, {'a': 18}),
        )
        output = self.run_tool(baseline, candidate)
        cut, end = output.split('Command end')
        self.assertIn('"path": "/test/main.jai"', cut)
        self.assertIn('baseline #2, candidate #2', cut)
        self.assertRegex(cut, r'header_pass\s+4 ->\s+7\s+\+3;')
        self.assertLess(cut.index('work.removed'), cut.index('work.a'))
        self.assertRegex(end, r'header_pass\s+10 ->\s+40\s+\+30;')

    def test_matches_repeated_names_by_occurrence(self):
        baseline = report([point(PHASE, 2, {}), point(PHASE, 4, {})], {})
        candidate = report(
            [point(PHASE, 5, {}), point(PHASE, 6, {}), point(PHASE, 8, {})], {}
        )
        output = self.run_tool(baseline, candidate, '--top', '1')
        self.assertIn('occurrence 2; baseline #2, candidate #2', output)
        self.assertRegex(output, r'header_pass\s+4 ->\s+6\s+\+2;')

    def test_legacy_report_and_missing_cpu_use_end_self_wall(self):
        totals = point(None, 5, {})
        totals['owners']['header_pass']['self_cpu_ns'] = None
        baseline = report([], totals)
        del baseline['milestones']
        output = self.run_tool(baseline, report([], point(None, 7, {})))
        self.assertIn('No common milestone', output)
        self.assertIn('Owners by self_wall_ns delta', output)
        self.assertRegex(output, r'header_pass\s+10 ->\s+14\s+\+4;')


if __name__ == '__main__':
    unittest.main()
