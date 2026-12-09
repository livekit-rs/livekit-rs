"""Deterministic regressions for the oracle entry's own leg grading. No cargo, no Go.

Each mutant below is a real log shape this entry has to reject; the assertion names the
guard that rejects it, so a future relaxation of parse_leg/verify_leg fails here instead
of turning the coordinator green.
"""
import importlib.util
import os
import re
import sys
import tempfile
import unittest
from pathlib import Path

SPEC = importlib.util.spec_from_file_location('native_whip_run', Path(__file__).with_name('run.py'))
run = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(run)

WHIP_ALL = run.WHIP_IGNORED_TESTS
HTTP_ID = run.HTTP_ENVELOPE_TEST


def cargo_log(ids, running=None, extra_binaries=1):
    """Reproduces the shape `cargo test -p` really writes: the matching binary's banner
    and lines, then `extra_binaries` unmatched targets each announcing 0 tests."""
    count = len(ids) if running is None else running
    lines = ['running %d tests' % count if count != 1 else 'running 1 test']
    lines += ['test %s ... ok' % i for i in ids]
    lines.append('test result: ok. %d passed; 0 failed; 0 measured' % len(ids))
    for _ in range(extra_binaries):
        lines += ['', 'running 0 tests', 'test result: ok. 0 passed; 0 failed; 0 measured']
    return '\n'.join(lines) + '\n'


class ParseLegTest(unittest.TestCase):
    def test_aggregates_banners_instead_of_trusting_the_last_one(self):
        payload = run.parse_leg(cargo_log(WHIP_ALL))
        self.assertEqual(payload['running'], len(WHIP_ALL))
        self.assertEqual(payload['binaries'], 2)
        self.assertEqual(sorted(payload['passed']), sorted(WHIP_ALL))
        self.assertEqual(payload['failed'], [])

    def test_a_green_leg_survives_the_zero_test_targets_after_it(self):
        # This is the shape the lk-compat leg really writes; reading only the final
        # banner would grade six actual passes as zero tests.
        payload = run.parse_leg(cargo_log(WHIP_ALL, extra_binaries=9))
        self.assertEqual(payload['running'], len(WHIP_ALL))

    def test_singular_banner_is_counted(self):
        payload = run.parse_leg(cargo_log([run.RECEIVER_BYTES_TEST]))
        self.assertEqual(payload['running'], 1)


class VerifyLegTest(unittest.TestCase):
    def test_green_leg_publishes_its_own_figures(self):
        leg = run.verify_leg('lk-compat', run.parse_leg(cargo_log(WHIP_ALL)), WHIP_ALL, 0)
        self.assertEqual(leg, {'name': 'lk-compat', 'status': 'PASS', 'binaries': 2,
                               'running': len(WHIP_ALL), 'tests': sorted(WHIP_ALL)})

    def test_zero_test_filter_cannot_pass_vacuously(self):
        # `cargo test <filter>` exits 0 when the filter selects nothing.
        with self.assertRaisesRegex(RuntimeError, 'running=0'):
            run.verify_leg('rtc-media', run.parse_leg(cargo_log([], extra_binaries=0)),
                           [run.RECEIVER_BYTES_TEST], 0)

    def test_renamed_or_dropped_test_is_a_missing_sighting_not_a_pass(self):
        drifted = [i if i != HTTP_ID else 'whip::http_envelope_oracle_tests::renamed_rows'
                   for i in WHIP_ALL]
        with self.assertRaisesRegex(RuntimeError, HTTP_ID):
            run.verify_leg('lk-compat', run.parse_leg(cargo_log(drifted)), WHIP_ALL, 0)

    def test_count_overstatement_is_rejected(self):
        # A wider batch than the entry claims to grade: extra tests must not be invisible.
        with self.assertRaisesRegex(RuntimeError, 'running=8'):
            run.verify_leg('lk-compat',
                           run.parse_leg(cargo_log(WHIP_ALL + ['whip::extra'], running=8,
                                                   extra_binaries=0)),
                           WHIP_ALL, 0)

    def test_failed_id_fails_even_with_a_zero_exit_code(self):
        mutant = cargo_log([i for i in WHIP_ALL if i != HTTP_ID], extra_binaries=0) + \
            'test %s ... FAILED\n' % HTTP_ID
        with self.assertRaisesRegex(RuntimeError, r"failed=\['whip::http_envelope"):
            run.verify_leg('lk-compat', run.parse_leg(mutant), WHIP_ALL, 0)


class RunLegTest(unittest.TestCase):
    """The leg runner is exercised with a real child process, never a mock, so the
    grading path covers spawn failure and log reading as the coordinator sees them."""

    def leg(self, script, expected, name='lk-compat'):
        tmp = Path(self.tmp.name) / (name + '.log')
        command = [sys.executable, '-c', script]
        return run.run_leg(name, command, Path(__file__).resolve().parent, dict(os.environ),
                           tmp, expected), tmp

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.tmp.cleanup()

    def test_green_process_log_is_graded(self):
        script = 'print("""running 2 tests\ntest a::b ... ok\ntest c::d ... ok""")'
        leg, _ = self.leg(script, ['a::b', 'c::d'])
        self.assertEqual(leg['status'], 'PASS')
        self.assertEqual(leg['running'], 2)

    def test_missing_toolchain_fails_this_leg_without_raising(self):
        log = Path(self.tmp.name) / 'rtc-media.log'
        leg = run.run_leg('rtc-media', [str(Path(self.tmp.name) / 'no-such-cargo')],
                          Path.cwd(), dict(os.environ), log, [run.RECEIVER_BYTES_TEST])
        self.assertEqual(leg['status'], 'FAIL')
        self.assertEqual(leg['name'], 'rtc-media')
        self.assertIn('no-such-cargo', leg['spawn_error'])
        self.assertEqual(log.stat().st_size, 0)
        self.assertIn('running=0', leg['reason'])

    def test_nonzero_exit_with_green_log_still_fails(self):
        script = 'print("running 1 tests\\ntest a::b ... ok");raise SystemExit(101)'
        leg, _ = self.leg(script, ['a::b'])
        self.assertEqual(leg['status'], 'FAIL')
        self.assertIn('exit=101', leg['reason'])


class ConstantsTest(unittest.TestCase):
    def test_ids_are_unique_libtest_paths(self):
        self.assertEqual(len(set(WHIP_ALL)), len(WHIP_ALL))
        for test_id in WHIP_ALL + [run.RECEIVER_BYTES_TEST]:
            self.assertRegex(test_id, r'^[a-z_]+(::[a-z_0-9]+)+$')

    def test_expected_tests_exist_in_the_pinned_sources(self):
        """A leg may only claim tests that are present and #[ignore]d in this tree."""
        server = Path(__file__).resolve().parents[3]
        crate = server / 'crates' / 'lk-compat' / 'src' / 'whip'
        media = server / 'crates' / 'rtc-media' / 'src' / 'ingress_metrics.rs'
        for test_id in WHIP_ALL:
            body = (crate / (test_id.split('::')[1] + '.rs')).read_text()
            name = test_id.split('::')[-1]
            match = re.search(r'fn\s+' + re.escape(name) + r'\s*\(', body)
            self.assertIsNotNone(match, test_id + ' is not in the crate')
            self.assertIn('#[ignore', body[max(0, match.start() - 400):match.start()],
                          test_id + ' is no longer coordinator-gated')
        self.assertRegex(media.read_text(), r'fn\s+' + run.RECEIVER_BYTES_TEST.split('::')[-1])


if __name__ == '__main__':
    unittest.main()
