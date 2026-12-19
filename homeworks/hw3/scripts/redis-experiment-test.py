#!/usr/bin/env python3
"""Live regression test; never inherit the caller's Compose project or evidence path."""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class RedisExperimentTest(unittest.TestCase):
    def test_isolation_and_thresholds(self):
        project = 'hw3-redis-test-' + uuid.uuid4().hex
        env = {**os.environ, 'COMPOSE_PROJECT_NAME': project, 'COMPOSE_REMOVE_ORPHANS': '1',
               'REDIS_USERS': '10', 'REDIS_VUS': '2', 'REDIS_ITERATIONS': '20'}
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in ('compose.redis.yaml', 'deploy/redis/redis.conf', 'scripts/redis-load.js',
                         'scripts/redis-experiment.py'):
                (root / name).parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(ROOT / name, root / name)
            siblings = ['namenode', 'datanode1', 'datanode2', 'datanode3', 'clickhouse']
            (root / 'siblings.json').write_text(json.dumps({'services': {
                name: {'image': 'redis:7.4.2-alpine', 'command': ['sleep', '600']} for name in siblings}}))

            def compose(*args):
                return subprocess.check_output(['docker', 'compose', '-p', project, '-f', 'compose.redis.yaml',
                                                '-f', 'siblings.json', *args], cwd=root, env=env, text=True).strip()

            def sibling_state():
                ids = compose('ps', '-q', *siblings).splitlines()
                self.assertEqual(len(ids), len(siblings))
                return sorted(subprocess.check_output(['docker', 'inspect', '--format',
                              '{{.Id}} {{.State.Status}} {{.State.StartedAt}}', *ids], text=True).splitlines())

            def experiment(code):
                run = subprocess.run([sys.executable, 'scripts/redis-experiment.py'], cwd=root, env=env,
                                     capture_output=True, text=True, timeout=120)
                self.assertEqual(run.returncode, code, run.stdout + run.stderr)
                return Path(run.stdout.splitlines()[0]), run.stdout

            try:
                compose('up', '-d', '--wait', 'redis', *siblings)
                initial = sibling_state()
                redis_id = compose('ps', '-q', 'redis')
                reports, _ = experiment(0)
                self.assertIn('After recreate (no seed)', (reports / '03-persistence.txt').read_text())
                self.assertNotEqual(redis_id, compose('ps', '-q', 'redis'))
                self.assertEqual(initial, sibling_state())

                # Partial first round; then a partial third round with more VUs than members.
                for vus, iterations, top in [(1, 1, '1:11 10:10'), (12, 23, '3:33 2:32 1:31 10:30')]:
                    with self.subTest(vus=vus, iterations=iterations):
                        env.update(REDIS_VUS=str(vus), REDIS_ITERATIONS=str(iterations))
                        reports, _ = experiment(0)
                        persistence = (reports / '03-persistence.txt').read_text()
                        self.assertEqual(persistence.count('actual  : ' + top), 2)
                        self.assertEqual(persistence.count('Full ranking matched: 10'), 2)
                env.update(REDIS_VUS='2', REDIS_ITERATIONS='20')

                js = root / 'scripts/redis-load.js'
                original = js.read_text()
                for iterations, report in [(20, '02-load.txt'), (1, 'smoke.txt')]:
                    with self.subTest(report=report):
                        js.write_text(original + f"\nif (iterations === {iterations}) thresholds.zadd_ops = ['count<0'];\n")
                        reports, stdout = experiment(99)
                        for output in (stdout, (reports / report).read_text()):
                            self.assertIn('p95(ms)', output)  # handleSummary stdout
                            self.assertIn('thresholds on metrics', output)  # k6 stderr
                        self.assertFalse((reports / '03-persistence.txt').exists())
                        if iterations == 1:
                            self.assertFalse((reports / '02-load.txt').exists())
                        self.assertEqual(initial, sibling_state())
            finally:
                compose('down', '-v')


if __name__ == '__main__':
    unittest.main()
