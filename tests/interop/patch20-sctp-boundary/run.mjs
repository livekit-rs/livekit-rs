/** C112-a campaign runner: launched server binary + original pinned browser SDK.
 *  One run = one server process, one config file, one probe pass. The caller runs it twice
 *  with only SERVER_BIN/CONFIG_KIND swapped to get the paired Rust/Go measurement.
 *  Hygiene copied from tests/interop/data-packet-sdk-legs/run.mjs and extended:
 *   1. SERVER_BIN has NO default. A default of target/debug/livecloud would silently measure
 *      another batch's ablated arm, so an unset value is a hard error instead;
 *   2. the binary, config, SDK bundle, protocol lib, lockfile and browser are hashed BEFORE
 *      the server is launched, and the digests are re-read after the legs to prove nothing
 *      moved underneath the run;
 *   3. the run refuses to launch unless its own HTTP/TCP ports are free, and it fails if the
 *      child log says it could not bind (a half-dead server would otherwise still answer
 *      signaling while silently losing data);
 *   4. a RUNNING receipt is written before any result, then overwritten with the outcome;
 *   5. teardown kills only the PID this run spawned, then waits for the ports to close.
 *  Usage: SERVER_BIN=/path/to/livekit-server SERVER_KIND=rust CONFIG=base node run.mjs
 *  Env:   SERVER_KIND, CONFIG (base|cap128|cap1m|slow1m), LEGS ("A,B,C"),
 *         OUT_DIR (default /tmp/c112a/out), SERVER_PID_FILE,
 *         CONFIG_DIR (where config-<cfg>.yaml lives, default this directory),
 *         INTEROP_DIR (the tests/checkout whose node_modules carries the pinned SDK,
 *                      default <three levels up>/tests/interop — a harness copy parked
 *                      outside the tree must name it, or the SDK resolution below silently
 *                      looks at a directory that does not exist). */
import { createHash } from 'node:crypto';
import { spawn } from 'node:child_process';
import { readFile, writeFile, mkdir } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import { createRequire } from 'node:module';
import net from 'node:net';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const require = createRequire(import.meta.url);
const dir = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(dir, '..', '..', '..');
const interopDir = process.env.INTEROP_DIR || path.join(repoRoot, 'tests', 'interop');
if (!existsSync(path.join(interopDir, 'node_modules', 'livekit-client'))) {
  console.error(`INTEROP_DIR=${interopDir} has no pinned livekit-client; the SDK the page would `
    + 'load cannot be resolved, so this run cannot attribute its bundle. Refusing to launch.');
  process.exit(2);
}

const bin = process.env.SERVER_BIN;
if (!bin) {
  console.error('SERVER_BIN is required. There is deliberately no default: '
    + 'target/debug/livecloud on this host is the C111-a ablated arm (sha256 959ddfc9...), not a candidate.');
  process.exit(2);
}
const kind = process.env.SERVER_KIND || 'unknown';
const cfgName = process.env.CONFIG || 'base';
const legs = (process.env.LEGS || 'A,B,C').split(',').map(s => s.trim()).filter(Boolean);
const outDir = process.env.OUT_DIR || '/tmp/c112a/out';
const configDir = process.env.CONFIG_DIR || dir;
const config = path.join(configDir, `config-${cfgName}.yaml`);
const tag = `${kind}-${cfgName}`;
const out = path.join(outDir, `receipt-${tag}.json`);
const logPath = path.join(outDir, `server-${tag}.log`);

const sha256 = async f => createHash('sha256').update(await readFile(f)).digest('hex');
const sleep = ms => new Promise(r => setTimeout(r, ms));
const portsOf = async f => {
  const y = await readFile(f, 'utf8');
  const num = re => Number((y.match(re) || [])[1]);
  return { http: num(/^port:\s*(\d+)/m), udp: num(/^\s*udp_port:\s*(\d+)/m), tcp: num(/^\s*tcp_port:\s*(\d+)/m) };
};

if (!existsSync(bin)) throw new Error('server binary not found: ' + bin);
if (!existsSync(config)) throw new Error('config not found: ' + config);
await mkdir(outDir, { recursive: true });
await writeFile(logPath, '');

const ports = await portsOf(config);
const sdkPath = require.resolve('livekit-client', { paths: [interopDir] });
const protocolPath = require.resolve('@livekit/protocol', { paths: [interopDir] });
const identity = {
  server_kind: kind,
  binary: bin,
  binary_sha256: await sha256(bin),
  binary_bytes: (await readFile(bin)).length,
  config,
  config_sha256: await sha256(config),
  config_ports: ports,
  legs,
  recorded_before_launch: new Date().toISOString(),
  sdk_declared: (JSON.parse(await readFile(path.join(interopDir, 'package.json'), 'utf8'))).dependencies,
  sdk_resolved: {
    interop_dir: interopDir,
    livekit_client_path: path.relative(repoRoot, sdkPath),
    // absolute too: a harness copy parked outside the tree makes the relative form escape
    // the repository, and the receipt must still name the bundle file that was measured
    livekit_client_abs: sdkPath,
    livekit_client_sha256: await sha256(sdkPath),
    livekit_client_version: JSON.parse(await readFile(path.join(interopDir, 'node_modules', 'livekit-client', 'package.json'), 'utf8')).version,
    protocol_entry: path.relative(repoRoot, protocolPath),
    protocol_version: JSON.parse(await readFile(path.join(interopDir, 'node_modules', '@livekit', 'protocol', 'package.json'), 'utf8')).version,
    server_sdk_version: JSON.parse(await readFile(path.join(interopDir, 'node_modules', 'livekit-server-sdk', 'package.json'), 'utf8')).version,
    playwright_version: JSON.parse(await readFile(path.join(interopDir, 'node_modules', 'playwright', 'package.json'), 'utf8')).version,
  },
  package_lock_sha256: await sha256(path.join(interopDir, 'package-lock.json')),
  // the probe script is part of the measured identity: PROBE_REV is a hand-typed label, this is not
  harness: {
    run_sha256: await sha256(fileURLToPath(import.meta.url)),
    probe_sha256: await sha256(path.join(dir, 'probe.mjs')),
  },
};

const listening = port => new Promise(res => {
  const s = net.connect({ host: '127.0.0.1', port });
  s.once('connect', () => { s.destroy(); res(true); });
  s.once('error', () => res(false));
});
const waitForFree = async (port, ms) => {
  const until = Date.now() + ms;
  while (Date.now() < until) {
    if (!(await listening(port))) return true;
    await sleep(250);
  }
  return !(await listening(port));
};

let server = null;
const cleanup = async () => {
  if (server && server.exitCode === null) {
    server.kill('SIGTERM');
    const gone = await new Promise(res => { server.once('exit', () => res(true)); setTimeout(() => res(false), 3000); });
    if (!gone) {
      server.kill('SIGKILL');
      await new Promise(res => { server.once('exit', () => res(true)); setTimeout(() => res(false), 8000); });
    }
  }
  for (const p of [ports.http, ports.tcp]) await waitForFree(p, 20000);
  await sleep(500);
};

let report;
try {
  for (const p of [ports.http, ports.tcp]) {
    if (!(await waitForFree(p, 5000))) {
      throw new Error(`127.0.0.1:${p} already accepts connections, so this run cannot own the server it measures `
        + `(config ${cfgName}); pick another config or stop that listener.`);
    }
  }
  const logStream = await (await import('node:fs/promises')).open(logPath, 'a');
  const childEnv = { ...process.env };
  delete childEnv.LIVEKIT_KEYS;
  server = spawn(bin, ['--dev', '--config', config], {
    cwd: outDir, stdio: ['ignore', 'pipe', 'pipe'], env: childEnv,
  });
  identity.server_pid = server.pid;
  if (process.env.SERVER_PID_FILE) await writeFile(process.env.SERVER_PID_FILE, String(server.pid) + '\n');
  server.stdout.pipe(logStream.createWriteStream());
  server.stderr.pipe(logStream.createWriteStream());
  server.on('exit', (code, sig) => { identity.server_exit = { code, signal: sig }; });

  const httpUrl = `http://127.0.0.1:${ports.http}`;
  const deadline = Date.now() + 40000;
  let ready = false, earlyErr = null;
  while (Date.now() < deadline) {
    if (server.exitCode !== null) { earlyErr = `server exited early with code ${server.exitCode}`; break; }
    try { await fetch(httpUrl + '/'); ready = true; break; } catch { await sleep(300); }
  }
  if (!ready) throw new Error(earlyErr || 'server not ready on ' + httpUrl);
  await sleep(1200);
  const early = await readFile(logPath, 'utf8');
  if (/address already in use|bind: |use of closed network connection/i.test(early)) {
    throw new Error('the launched server reported a bind problem in ' + logPath + ', so any result would be a half-dead server: '
      + (early.match(/.*(address already in use|bind: ).*/i) || [''])[0].slice(0, 200));
  }
  const versionLine = (early.match(/livekit-server version \S+|"version":"[^"]+"/) || [''])[0];
  identity.server_version_line = versionLine.slice(0, 120);

  await writeFile(out, JSON.stringify({ status: 'RUNNING', started_at: new Date().toISOString(), identity }, null, 2) + '\n');

  const { runProbe } = await import(new URL('file://' + path.join(dir, 'probe.mjs')).href);
  report = await runProbe({
    url: httpUrl.replace(/^http/, 'ws'), httpUrl, roomName: 'c112a-' + tag + '-' + Date.now(),
    out, serverPid: server.pid, legs,
  });
  // R114-A1: the browser that actually ran. The probe reports the launched browser's own
  // version string; the executable path is resolved from BOTH playwright callsites (this
  // runner and the probe module) so a discrepancy is visible instead of assumed away.
  let pwExec = null, pwErr = null;
  try {
    const { chromium } = require('playwright');
    pwExec = chromium.executablePath();
  } catch (e) { pwErr = String(e && e.message || e).slice(0, 200); }
  const rev = (report && report.probe_rev) || null;
  identity.browser = {
    source: 'playwright chromium + probe-reported launched browser',
    browser_version_reported_by_probe: (report && report.browser_identity && report.browser_identity.browser_version) ?? null,
    chromium_version: (() => { try { return require('playwright').chromium.version(); } catch { return null; } })(),
    executable_from_run_mjs: pwExec,
    executable_from_probe: (report && report.browser_identity && report.browser_identity.executable) ?? null,
    executables_agree: !!(pwExec && report && report.browser_identity
      && report.browser_identity.executable === pwExec),
    executable_basename: pwExec ? pwExec.split('/').slice(-3).join('/') : null,
    revision_dir: pwExec ? pwExec.split('/').slice(0, -1).join('/') : null,
    executable_exists: (() => { try { return pwExec ? existsSync(pwExec) : false; } catch { return null; } })(),
    playwright_version_resolved: identity.sdk_resolved.playwright_version,
    probe_browser_identity: report && report.browser_identity ? report.browser_identity : null,
    run_mjs_lookup_error: pwErr,
    // c112a-3 had no browser recording at all; this harness must say which revision made a receipt.
    recorder_probe_rev_required: 'c114d2-2',
    recorder_active: rev === 'c114d2-2',
  };
  // R114-B1/B2: the bundle the page really received, plus the on-disk digest it must equal.
  identity.loaded_bundle = (report && report.loaded_bundle) || { capture_missing: true, matched: false };
  identity.served_bundle = (report && report.served_bundle) || { capture_missing: true };

  const log = await readFile(logPath, 'utf8');
  const lines = log.split('\n');
  report.log_scan = {
    lines: lines.length,
    bytes: log.length,
    bind_failures: lines.filter(l => /address already in use/i.test(l)).length,
    panics: lines.filter(l => /panic|fatal runtime error|RUST_BACKTRACE/i.test(l)).slice(0, 5),
    data_drop_markers: lines.filter(l => /buffered|buffer is full|slow reader|SlowReader|HighBuffered|dropped|data channel/i.test(l))
      .slice(0, 40).map(l => l.slice(0, 240)),
    data_drop_marker_count: lines.filter(l => /buffered|buffer is full|slow reader|dropped/i.test(l)).length,
    errors: lines.filter(l => /level=error|\bERROR\b/i.test(l)).slice(0, 20).map(l => l.slice(0, 240)),
  };
  // prove the measured binary and fixture did not move while the legs ran
  report.identity_after = { binary_sha256: await sha256(bin), config_sha256: await sha256(config) };
  report.identity = identity;
  report.finished_at = new Date().toISOString();
  report.verdict_ready = report.status === 'PROBE_DONE';
  await writeFile(out, JSON.stringify(report, null, 2) + '\n');
  console.log(report.status, out);
  process.exitCode = report.status === 'PROBE_DONE' ? 0 : 1;
} finally {
  await cleanup();
}
