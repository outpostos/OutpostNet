"""Exercise Go's private pseudo-version fetch against a local Git server."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


class PrivateGoFetchTest(unittest.TestCase):
    def test_filter_omits_old_blobs_and_preserves_module_checksums(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            origin = root / 'origin'
            origin.mkdir()
            env = dict(os.environ, GIT_CONFIG_GLOBAL=str(root / 'gitconfig'),
                       GIT_CONFIG_NOSYSTEM='1', GIT_AUTHOR_NAME='Codex', GIT_COMMITTER_NAME='Codex',
                       GIT_AUTHOR_EMAIL='noreply@openai.com', GIT_COMMITTER_EMAIL='noreply@openai.com',
                       GIT_AUTHOR_DATE='2025-01-01T00:00:00Z', GIT_COMMITTER_DATE='2025-01-01T00:00:00Z',
                       GOPROXY='direct', GOPRIVATE='github.com/outpostos', GOSUMDB='off', GOTOOLCHAIN='local')
            # Avoid inherited Git command-level configuration or credentials.
            for key in list(env):
                if key.startswith('GIT_CONFIG_KEY_') or key.startswith('GIT_CONFIG_VALUE_') or key == 'GIT_CONFIG_COUNT':
                    del env[key]

            def run(*args):
                return subprocess.check_output(args, env=env, cwd=root, text=True, stderr=subprocess.PIPE).strip()

            run('git', 'init', '-b', 'main', str(origin))
            (origin / 'go.mod').write_text('module github.com/outpostos/Fixture\n\ngo 1.23.0\n')
            (origin / 'fixture.go').write_text('package fixture\nconst Version = 1\n')
            (origin / 'old.bin').write_bytes(os.urandom(1024 * 1024))

            def commit(message):
                run('git', '-C', str(origin), 'add', '-A')
                run('git', '-C', str(origin), 'commit', '-m', message)

            commit('old evidence')
            (origin / 'old.bin').unlink()
            commit('pinned module')
            sha = run('git', '-C', str(origin), 'rev-parse', 'HEAD')
            (origin / 'fixture.go').write_text('package fixture\nconst Version = 2\n')
            commit('later head')
            run('git', '-C', str(origin), 'config', 'uploadpack.allowFilter', 'true')
            run('git', 'config', '--global', f'url.file://{origin}.insteadOf', 'https://github.com/outpostos/Fixture')
            module = 'github.com/outpostos/Fixture@v0.0.0-20250101000000-' + sha[:12]

            def download(name):
                cache = root / name
                env['GOMODCACHE'] = str(cache)
                result = json.loads(run('go', 'mod', 'download', '-json', module))
                self.assertNotIn('Error', result)
                size = sum(p.stat().st_size for p in cache.glob('cache/vcs/*/objects/**/*') if p.is_file())
                return result, size

            baseline, baseline_size = download('baseline')
            run('sh', str(Path(__file__).with_name('ci-private-go.sh').resolve()), str(root / 'ssh' / 'config'))
            filtered, filtered_size = download('filtered')
            self.assertGreater(baseline_size, 1_000_000)
            self.assertLess(filtered_size, 100_000)
            self.assertEqual((baseline['Sum'], baseline['GoModSum']), (filtered['Sum'], filtered['GoModSum']))
            print(f'Private Go fetch objects: {baseline_size} -> {filtered_size} bytes; module checksums match')


if __name__ == '__main__':
    unittest.main()
