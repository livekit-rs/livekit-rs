#!/usr/bin/env python3
"""Coordinator-only real fixed-Go oracles and explicit production comparisons."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess

HTTP_ENVELOPE_TEST = 'whip::http_envelope_oracle_tests::whip_http_envelope_rows_match_pinned_go'
WHIP_IGNORED_TESTS = [
    'whip::oracle_tests::all_29_actual_go_fragment_rows_match',
    'whip::track_oracle_tests::fourteen_actual_go_synthesized_track_rows_match_full_neutral_projection',
    'whip::client_info::tests::actual_go_client_header_decoder_rows',
    'whip::sdp_syntax_oracle_tests::all_45_actual_go_sdp_grammar_rows_match_before_rtc_semantics',
    'whip::sdp_syntax_oracle_tests::all_13_actual_go_sdp_optional_field_rows_match',
    'whip::video_oracle_tests::all_nine_actual_go_track_video_size_mutations_match',
    HTTP_ENVELOPE_TEST,
]
RECEIVER_BYTES_TEST = 'ingress_metrics::tests::actual_go_receiver_bytes'


def parse_leg(text):
    """`cargo test -p <pkg>` runs one banner per test binary (the lib, then every
    integration target), and the targets that the filter does not match report
    `running 0 tests`. The leg is therefore graded on the aggregate: no single banner
    may hide, fake, or reset what another one ran."""
    banners = [int(n) for n in re.findall(r'^running (\d+) tests?$', text, re.MULTILINE)]
    return {
        'binaries': len(banners),
        'running': sum(banners),
        'passed': re.findall(r'^test (\S+) \.\.\. ok$', text, re.MULTILINE),
        'failed': re.findall(r'^test (\S+) \.\.\. FAILED$', text, re.MULTILINE),
    }


def verify_leg(name, payload, expected, exit_code):
    missing = sorted(set(expected) - set(payload['passed']))
    if exit_code != 0 or payload['running'] != len(expected) or missing or payload['failed']:
        raise RuntimeError('%s leg is not green: exit=%s binaries=%s running=%s '
                           'expected=%s failed=%s missing_ok=%s' % (name, exit_code,
                           payload['binaries'], payload['running'], len(expected),
                           payload['failed'], missing))
    return {'name': name, 'status': 'PASS', 'binaries': payload['binaries'],
            'running': payload['running'], 'tests': sorted(expected)}


def run_leg(name, command, cwd, env, log_path, expected):
    """Launches one comparison leg and grades it from its own log. A launch failure is
    this leg's result, never a reason for the leg after it to go unexecuted."""
    with log_path.open('xb') as handle:
        try:
            completed = subprocess.run(command, cwd=cwd, env=env, check=False,
                                       stdout=handle, stderr=subprocess.STDOUT)
            code, spawn = completed.returncode, None
        except OSError as error:
            # A cargo-less shell must read as this leg's failure, never as an
            # empty log the next leg never gets to contradict.
            code, spawn = 127, str(error)
    try:
        return verify_leg(name, parse_leg(log_path.read_text()), expected, code)
    except RuntimeError as error:
        return {'name': name, 'status': 'FAIL', 'reason': str(error), 'spawn_error': spawn}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True, help='New private output directory')
    parser.add_argument('--go-toolchain', default='go1.26.3')
    parser.add_argument('--go-http-rows',
                        help='Actual pinned-Go WHIP HTTP envelope rows (JSONL) captured by the '
                             'coordinator from the fixed Go server; without them that single '
                             'comparison is reported BLOCKED_INPUT instead of panicking')
    args = parser.parse_args()
    here = Path(__file__).resolve().parent
    server = here.parents[2]
    out = Path(args.output).resolve()
    out.mkdir(mode=0o700, parents=True, exist_ok=False)
    env = dict(os.environ, GOTOOLCHAIN=args.go_toolchain)
    report = {'scope': 'Actual fixed-Go methods plus explicit Rust comparisons; not HTTP/media acceptance',
              'status': 'RUNNING', 'rows': []}
    cases = [('fragment', 'cases.json', 'WHIP_FRAGMENT', True, 29),
             ('track', 'cases.json', 'WHIP_TRACK', True, 14),
             ('client', 'cases.json', 'WHIP_CLIENT', False, 33),
             ('syntax', 'cases.json', 'WHIP_SDP', False, 45),
             ('syntax', 'optional-field-cases.json', 'WHIP_SDP_OPTIONAL', False, 13),
             ('video', 'cases.json', 'WHIP_VIDEO', False, 9),
             ('metrics', 'cases.tsv', 'WHIP_METRICS', False, 6)]
    try:
        for name, filename, prefix, positional, expected in cases:
            case_file = here / name / filename
            result = out / (prefix.lower() + '.out')
            log = out / (prefix.lower() + '.stderr')
            command = ['go', 'run', '-mod=readonly', '.']
            if positional:
                command.append(str(case_file))
            with result.open('xb') as stdout, log.open('xb') as stderr, case_file.open('rb') as stdin:
                subprocess.run(command, cwd=here / name, env=env, check=True,
                               stdin=None if positional else stdin, stdout=stdout, stderr=stderr)
            rows = result.read_bytes().splitlines()
            if len(rows) != expected:
                raise RuntimeError('Actual Go row count differs: ' + prefix)
            env[prefix + '_GO_CASES'] = str(case_file)
            env[prefix + '_GO_RESULTS'] = str(result)
            report['rows'].append({'name': prefix, 'actual_rows': len(rows),
                                   'case_sha256': hashlib.sha256(case_file.read_bytes()).hexdigest(),
                                   'result_sha256': hashlib.sha256(result.read_bytes()).hexdigest()})
        # Each leg is launched even when an earlier one is red, and each is graded on
        # the tests its own log reports: the whip:: batch must not end the run before
        # the metrics-backed receiver comparison is executed at all.
        legs = []
        http_rows = None
        if args.go_http_rows:
            http_rows = Path(args.go_http_rows).resolve()
            if not http_rows.is_file() or not http_rows.read_text().strip():
                raise RuntimeError('WHIP HTTP envelope rows are empty or missing: ' + str(http_rows))
            env['WHIP_HTTP_GO_ROWS'] = str(http_rows)
            whip_expected = WHIP_IGNORED_TESTS
        else:
            legs.append({'name': HTTP_ENVELOPE_TEST, 'status': 'BLOCKED_INPUT',
                         'reason': 'no --go-http-rows capture; these rows need a live '
                                   'fixed-Go server, which this directory cannot start'})
            whip_expected = [t for t in WHIP_IGNORED_TESTS if t != HTTP_ENVELOPE_TEST]
        for package, selection, expected, skip in [
            ('lk-compat', 'whip::', whip_expected, [] if http_rows else [HTTP_ENVELOPE_TEST]),
            ('rtc-media', 'actual_go_receiver_bytes', [RECEIVER_BYTES_TEST], []),
        ]:
            command = ['cargo', 'test', '--release', '--locked', '-p', package, selection,
                       '--', '--ignored'] + [flag for test in skip for flag in ('--skip', test)]
            legs.append(run_leg(package, command, server, env, out / (package + '.log'),
                                expected))
        report['legs'] = legs
        red = [leg['name'] for leg in legs if leg['status'] == 'FAIL']
        if red:
            raise RuntimeError('Rust comparison legs are not green: ' + ', '.join(red))
        report['status'] = 'PASS'
    except BaseException:
        report['status'] = 'FAIL'
        raise
    finally:
        (out / 'report.json').write_text(json.dumps(report, indent=2) + '\n')


if __name__ == '__main__':
    main()
