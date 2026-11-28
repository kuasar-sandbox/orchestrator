"""Observe selected helper commands without compiling SDKs or fetching databases."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[3]
NAMES = {row['name'] for row in json.loads((ROOT/'release/helper-inputs.json').read_text())['helpers']}
FDB = {'fdbserver-test', 'fdbcli-test'}


class SelectedHelpers(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix='orchestrator-helpers-')
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        scripts = self.root/'scripts'; scripts.mkdir()
        for name in ('build-e2e-helpers.sh', 'ci-e2e-build.sh'):
            shutil.copy2(ROOT/'scripts'/name, scripts/name)
        self.log = self.root/'commands.jsonl'
        compiler = self.root/'go'
        compiler.write_text("#!/usr/bin/env python3\nimport json,os,pathlib,sys\n"
            "args=sys.argv[1:]; name=pathlib.Path(args[args.index('-o')+1])\n"
            "with open(os.environ['BUILD_LOG'],'a') as log: log.write(json.dumps([name.name,args,os.environ['GOARCH']])+'\\n')\n"
            "if os.environ.get('FAIL_COMPILER'): sys.exit(42)\n"
            "name.write_text('fixture'); name.chmod(0o755)\n")
        compiler.chmod(0o755)
        (scripts/'test_fdb_assets.py').write_text("import argparse,json,os,pathlib\n"
            "p=argparse.ArgumentParser(); p.add_argument('--arch'); p.add_argument('--output'); a=p.parse_args()\n"
            "with open(os.environ['BUILD_LOG'],'a') as log: log.write(json.dumps(['fdb-pair',[],a.arch])+'\\n')\n"
            "for name in ('fdbserver-test','fdbcli-test'): (pathlib.Path(a.output)/name).write_text('fixture')\n")
        self.env = {k:v for k,v in os.environ.items() if k not in ('BASH_ENV','ENV')}
        self.env.update(KUASAR_E2E_GO=str(compiler), BUILD_LOG=str(self.log))

    def recipe(self, names, arch='x86_64', fail=False):
        output = self.root/'output'
        if output.exists(): shutil.rmtree(output)
        output.mkdir()
        self.log.unlink(missing_ok=True)
        result = subprocess.run(['bash', str(self.root/'scripts/build-e2e-helpers.sh'), arch, str(output), *names],
                                env=self.env | {'FAIL_COMPILER':'1' if fail else ''},
                                text=True, capture_output=True, timeout=10)
        events = [json.loads(line) for line in self.log.read_text().splitlines()] if self.log.exists() else []
        return result, {p.name for p in output.iterdir()}, events

    def test_every_helper_can_be_selected_without_unrelated_go_builds(self):
        for arch, goarch in (('x86_64','amd64'),('aarch64','arm64')):
            for name in sorted(NAMES):
                with self.subTest(arch=arch, helper=name):
                    result, files, events = self.recipe([name], arch)
                    self.assertEqual(result.returncode, 0, result.stdout+result.stderr)
                    self.assertEqual(files, {name})
                    self.assertEqual([row[0] for row in events], ['fdb-pair' if name in FDB else name])
                    self.assertEqual(events[0][2], arch if name in FDB else goarch)

    def test_complete_entry_builds_each_go_helper_and_downloads_the_pair_once(self):
        result, files, events = self.recipe([])
        self.assertEqual(result.returncode, 0, result.stdout+result.stderr)
        self.assertEqual(files, NAMES)
        self.assertCountEqual([row[0] for row in events], (NAMES-FDB)|{'fdb-pair'})
        commands = {row[0]: row[1] for row in events}
        for name, identity in (('proxy-lifecycle-target','-X main.buildIdentity=target'),
                               ('node-ctl-inplace-target','-buildid=orchestrator-node-ctl-inplace-target'),
                               ('custom-proxy-inplace-target','-buildid=orchestrator-inplace-target')):
            self.assertIn(identity, commands[name])
        self.assertIn('-c', commands['node-ctl-runner-test'])

    def test_unrelated_proxy_work_does_not_prepare_database_assets(self):
        selected = ['custom-proxy','telemetry-grpc-probe','node-ctl-runner-test']
        result, files, events = self.recipe(selected)
        self.assertEqual(result.returncode, 0, result.stdout+result.stderr)
        self.assertEqual(files, set(selected))
        self.assertEqual([row[0] for row in events], selected)

    def test_invalid_requests_fail_before_building(self):
        for names, arch in ((['unknown'],'x86_64'), (['custom-proxy']*2,'x86_64'),([], 'invalid')):
            result, files, events = self.recipe(names, arch)
            self.assertEqual(result.returncode, 2)
            self.assertEqual((files,events), (set(),[]))

    def test_failure_does_not_run_later_builds_or_downloads(self):
        result, files, events = self.recipe(['custom-proxy','telemetry-grpc-probe','fdbserver-test'], fail=True)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(files, set())
        self.assertEqual([row[0] for row in events], ['custom-proxy'])


if __name__ == '__main__': unittest.main()
