#!/usr/bin/env python3
"""Stateful store-backed differential: SIP + Ingress CRUD against the pinned Go oracle.

Round C368-n. sweep-public-api.py proved the whole 64-method public twirp surface answers
identically when every request body is empty, but an empty body stops at the first
validation check, so the store-backed branches (trunk/rule persistence, ingress record
lifecycle, transcoding defaulting, deprecated-list merging) never executed. This launcher
runs an ORDERED script of real bodies against one launched Go MAIN and one launched Rust
MAIN, sequentially, on IDENTICAL config bytes / argv / ENV / reserved ports and an owned
loopback Redis, so each side builds its own state and every later step (get / list /
update / delete of an id minted by an earlier step) exercises the persisted record.

Baseline expectations come from the locked sources (v1.13.10, e5655ac2):
  pkg/service/sip.go:123-186 (create inbound/outbound, "trunk ID must be empty"),
  :283-330 (get, "trunk ID is required", not-found wrapping), :330-345 (deprecated
  ListSIPTrunk merge), :411-585 (delete trunk, dispatch-rule CRUD).
  pkg/service/ingress.go:87-220 (input-type dispatch, URL scheme sanitization,
  guid stream key, ValidateForSerialization ordering), :231-247 (updateEnableTranscoding),
  :249-285 + errors.go:28 (non-reusable update).
  references/protocol-stable/ingress/validation.go:25-140 (message wording).

Identities, opaque tokens and timestamps are masked to ordered reference tokens, and any
masked literal is also scrubbed out of composite strings (a stream key embedded in a URL),
so the comparison still shows whether two steps returned the same record.

Known nondeterminism, recorded rather than hidden: rule-update-replace rejects the update on
both sides with the same sentence, but which of the two equal-priority conflicting rules it
names moves with Redis iteration order. The masked references allocate identically in all five
filed runs (<ID:3> = the rule-individual rule, <ID:4> = the rule-callee rule), and over those
runs the baseline named them callee, individual, callee, individual, individual while Rust named
them callee, callee, individual, individual, callee. Both engines answer with both records, so
this step is a message-shape check, not an identity check.

Usage:
  python3 run-store-backed.py --official /abs/livekit-server --rust /abs/livecloud \
      --output DIR
"""
from __future__ import annotations

import argparse
import http.client
import importlib.util
import json
import signal
import socket
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
_spec = importlib.util.spec_from_file_location("sweep_base", HERE / "sweep-public-api.py")
sp = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(sp)
base = sp.base

# generated / opaque values: masked to first-seen reference tokens
ID_KEYS = {
    "sip_trunk_id", "sipTrunkId", "sip_dispatch_rule_id", "sipDispatchRuleId",
    "ingress_id", "ingressId", "stream_key", "streamKey", "dispatch_id", "dispatchId",
    "egress_id", "egressId", "room_id", "roomId", "sid", "id",
    "participant_sid", "participantSid", "next_page_token", "nextPageToken",
    "page_token", "pageToken", "turn_password", "turnPassword", "req_id", "reqId",
}
# time-like values: shape preserved (second vs sub-second precision), literal dropped
TS_KEYS = {
    "created_at", "createdAt", "updated_at", "updatedAt", "start_time", "startTime",
    "end_time", "endTime", "first_time", "firstTime", "last_time", "lastTime",
    "creation_time", "creationTime", "creation_time_ms", "creationTimeMs",
    "first_participant_time", "firstParticipantTime",
}


def rpc(port: int, service: str, method: str, body: dict, room: str = "*") -> dict:
    raw = json.dumps(body)
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=sp.CALL_TIMEOUT_S)
    try:
        conn.request("POST", f"/twirp/livekit.{service}/{method}", body=raw, headers={
            "Content-Type": "application/json", "Content-Length": str(len(raw)),
            "Authorization": "Bearer " + base.token(room),
        })
        res = conn.getresponse()
        payload = res.read()
    except OSError as error:
        return {"transport": f"{type(error).__name__}: {error}"}
    finally:
        conn.close()
    try:
        return {"status": res.status, "body": json.loads(payload.decode())}
    except (ValueError, UnicodeDecodeError):
        return {"status": res.status, "body": {"_raw": payload[:300].decode("utf-8", "replace")}}


def normalise(value, refs: dict):
    if isinstance(value, list):
        return [normalise(v, refs) for v in value]
    if not isinstance(value, dict):
        return value
    out = {}
    for k, v in value.items():
        if k in ID_KEYS and isinstance(v, str) and v:
            if v not in refs:
                refs[v] = f"<ID:{len(refs)}>"
            out[k] = refs[v]
        elif k in ID_KEYS:
            out[k] = v
        elif k in TS_KEYS and v not in ("", None, {}, []):
            out[k] = "<TS:frac>" if isinstance(v, str) and "." in v else "<TS>"
        else:
            out[k] = normalise(v, refs)
    return out


# Collection keys whose upstream contract has no ordering guarantee: both servers read them
# out of a Redis set, so the sequence is iteration order rather than behaviour. This includes
# the dispatch_rule_ids/trunk_ids filters, whose proto comment promises request order plus a nil
# item for a missing id, but which the pinned Go baseline itself answers unordered and short
# (rule-list-ids: request [id-a, "SD_missing", id-c] -> response [id-c, id-a]), so the documented
# order is not an observable contract on either side.
LIST_KEYS = ("items", "rooms", "agent_dispatches", "trunks", "inbound_trunks",
             "outbound_trunks", "dispatch_rules")


def relax(body):
    """Sort unguaranteed collections so iteration order cannot mask a content difference."""
    if not isinstance(body, dict):
        return body
    out = dict(body)
    for key in LIST_KEYS:
        if isinstance(out.get(key), list):
            out[key] = sorted(out[key], key=lambda v: json.dumps(v, sort_keys=True))
    return out


def scrub(value, refs: dict):
    """Remove masked literals that appear inside composite strings (url, error text)."""
    if not refs:
        return value
    order = sorted(refs, key=len, reverse=True)
    if isinstance(value, list):
        return [scrub(v, refs) for v in value]
    if isinstance(value, dict):
        return {k: scrub(v, refs) for k, v in value.items()}
    if isinstance(value, str):
        for raw in order:
            if raw in value:
                value = value.replace(raw, refs[raw])
        return value
    return value


def fill(body, ctx: dict):
    if isinstance(body, list):
        return [fill(v, ctx) for v in body]
    if isinstance(body, dict):
        return {k: fill(v, ctx) for k, v in body.items()}
    if isinstance(body, str) and body.startswith("{{") and body.endswith("}}"):
        key = body[2:-2]
        if key in ctx:
            return ctx[key]
        if key == "$loop":
            return body
        return f"<MISSING:{key}>"
    return body


def pick(payload, path: str):
    cur = payload
    for part in path.split("."):
        if not isinstance(cur, dict) or part not in cur:
            return None
        cur = cur[part]
    return cur if isinstance(cur, str) and cur else None


def reserve() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def run_side(side: str, binary: Path, ports: dict, outdir: Path, redis: str) -> dict:
    obs = {"side": side, "binary_sha256": base.sha(binary), "steps": [], "failure": None}
    child = None
    try:
        child, log, elog, _ = sp.boot(side, binary, ports, outdir, redis)
        refs: dict = {}
        ctx: dict = {}
        for name, service, method, body, room, grab in STEPS:
            filled = fill(body, ctx)
            rec = rpc(ports["http"], service, method, filled, claim(room, filled))
            plain = rec.get("body")
            if isinstance(plain, dict):
                for ctx_key, path in (grab or {}).items():
                    found = pick(plain, path) or pick(plain, camel(path))
                    if found:
                        ctx[ctx_key] = found
            # Mask the response first: the request interpolates ids the response issued,
            # and each side mints different random values for them.
            rec["body"] = scrub(relax(normalise(plain if isinstance(plain, dict) else {}, refs)),
                                refs)
            rec["request"] = scrub(normalise(filled, refs), refs)
            rec["step"] = name
            obs["steps"].append(rec)
        child.send_signal(signal.SIGINT)
        try:
            child.wait(timeout=15)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()
        log.close()
        elog.close()
    except Exception as error:
        obs["failure"] = f"{type(error).__name__}: {error}"
    obs["exit_code"] = child.returncode if child else None
    return obs


def claim(room: str, filled) -> str:
    """Room the access token must name: EnsureAdminPermission rejects a wildcard claim."""
    if room:
        return room
    if isinstance(filled, dict):
        return filled.get("room") or filled.get("room_name") or "*"
    return "*"


def camel(key: str) -> str:
    parts = key.split("_")
    return parts[0] + "".join(p[:1].upper() + p[1:] for p in parts[1:])


def S(name, service, method, body, grab=None, room=""):
    return (name, service, method, body, room, grab or {})


TRUNK_IN = {
    "name": "in-a", "numbers": ["+15551234567"], "allowed_addresses": ["10.0.0.0/8", "1.2.3.4"],
    "allowed_numbers": ["+15550001111"], "auth_username": "astar", "auth_password": "secret-pw",
    "metadata": "md", "headers": {"X-A": "1"}, "headers_to_attributes": {"X-B": "attrB"},
    "attributes_to_headers": {"attrC": "X-C"},
}
STEPS = [
    # ---- SIP inbound trunk lifecycle (store-backed create -> get -> list -> update -> delete)
    S("in-create", "SIP", "CreateSIPInboundTrunk", {"trunk": TRUNK_IN}, {"in_id": "sip_trunk_id"}),
    S("in-get", "SIP", "GetSIPInboundTrunk", {"sip_trunk_id": "{{in_id}}"}),
    S("in-list", "SIP", "ListSIPInboundTrunk", {}),
    S("in-list-ids", "SIP", "ListSIPInboundTrunk", {"trunk_ids": ["{{in_id}}", "ST_missing"]}),
    S("in-list-number", "SIP", "ListSIPInboundTrunk", {"numbers": ["+15551234567"]}),
    S("in-list-number-miss", "SIP", "ListSIPInboundTrunk", {"numbers": ["+19999999999"]}),
    S("in-list-unknown-field", "SIP", "ListSIPInboundTrunk", {"allowed_addresses": ["1.2.3.4"]}),
    S("in-update-replace", "SIP", "UpdateSIPInboundTrunk",
      {"sip_trunk_id": "{{in_id}}", "replace": {"name": "in-b", "numbers": ["+15551234567"],
                                                "allowed_addresses": ["10.0.0.0/8"]}}),
    S("in-update-partial", "SIP", "UpdateSIPInboundTrunk",
      {"sip_trunk_id": "{{in_id}}", "update": {"name": "in-c", "numbers": {"set": ["+15550000000"]},
                                               "auth_username": ""}}),
    S("in-update-listop", "SIP", "UpdateSIPInboundTrunk",
      {"sip_trunk_id": "{{in_id}}", "update": {"allowed_numbers": {"add": ["+15557777777"]}}}),
    S("in-get-after", "SIP", "GetSIPInboundTrunk", {"sip_trunk_id": "{{in_id}}"}),
    # ---- SIP outbound trunk lifecycle
    S("out-create", "SIP", "CreateSIPOutboundTrunk",
      {"trunk": {"name": "out-a", "address": "sip.example.com", "transport": 1,
                 "numbers": ["+15559998888", "+15559997777"], "auth_username": "oub",
                 "auth_password": "out-pw", "from_host": "origin.example",
                 "destination_country": "US"}}, {"out_id": "sip_trunk_id"}),
    S("out-get", "SIP", "GetSIPOutboundTrunk", {"sip_trunk_id": "{{out_id}}"}),
    S("out-update-partial", "SIP", "UpdateSIPOutboundTrunk",
      {"sip_trunk_id": "{{out_id}}", "update": {"address": "sip2.example.com", "transport": 2,
                                                "numbers": {"remove": ["+15559997777"]}}}),
    S("out-update-replace", "SIP", "UpdateSIPOutboundTrunk",
      {"sip_trunk_id": "{{out_id}}", "replace": {"name": "out-b", "address": "sip3.example.com"}}),
    S("out-list", "SIP", "ListSIPOutboundTrunk", {}),
    S("legacy-list", "SIP", "ListSIPTrunk", {}),
    # ---- SIP dispatch rules
    S("rule-direct", "SIP", "CreateSIPDispatchRule",
      {"dispatch_rule": {"rule": {"dispatch_rule_direct": {"room_name": "sip-direct", "pin": "1234"}},
                         "trunk_ids": ["{{in_id}}"], "name": "rd", "metadata": "rmd",
                         "inbound_numbers": ["+15550001111"], "hide_phone_number": True}},
      {"rd_id": "sip_dispatch_rule_id"}),
    S("rule-individual", "SIP", "CreateSIPDispatchRule",
      {"dispatch_rule": {"rule": {"dispatch_rule_individual": {"room_prefix": "call-", "pin": "9"}}}},
      {"ri_id": "sip_dispatch_rule_id"}),
    S("rule-callee", "SIP", "CreateSIPDispatchRule",
      {"dispatch_rule": {"rule": {"dispatch_rule_callee": {"room_prefix": "cc-", "randomize": True}}}},
      {"rc_id": "sip_dispatch_rule_id"}),
    S("rule-list", "SIP", "ListSIPDispatchRule", {}),
    S("rule-list-ids", "SIP", "ListSIPDispatchRule",
      {"dispatch_rule_ids": ["{{rd_id}}", "SD_missing", "{{rc_id}}"]}),
    S("rule-list-trunk", "SIP", "ListSIPDispatchRule", {"trunk_ids": ["{{in_id}}"]}),
    S("rule-update-partial", "SIP", "UpdateSIPDispatchRule",
      {"sip_dispatch_rule_id": "{{rd_id}}", "update": {"name": "rd2",
                                                       "trunk_ids": {"add": ["{{out_id}}"]}}}),
    S("rule-update-replace", "SIP", "UpdateSIPDispatchRule",
      {"sip_dispatch_rule_id": "{{ri_id}}",
       "replace": {"rule": {"dispatch_rule_direct": {"room_name": "swapped"}}}}),
    S("rule-delete", "SIP", "DeleteSIPDispatchRule", {"sip_dispatch_rule_id": "{{rc_id}}"}),
    S("rule-delete-again", "SIP", "DeleteSIPDispatchRule", {"sip_dispatch_rule_id": "{{rc_id}}"}),
    S("rule-list-after", "SIP", "ListSIPDispatchRule", {}),
    # ---- SIP request-validation wording (no worker needed)
    S("v-in-with-id", "SIP", "CreateSIPInboundTrunk", {"trunk": dict(TRUNK_IN, sip_trunk_id="ST_x")}),
    S("v-in-empty", "SIP", "CreateSIPInboundTrunk", {}),
    S("v-in-no-trunk", "SIP", "CreateSIPInboundTrunk", {"trunk": {}}),
    S("v-in-bad-cidr", "SIP", "CreateSIPInboundTrunk",
      {"trunk": {"name": "bad", "allowed_addresses": ["not-an-ip"], "numbers": ["+15550000001"]}}),
    S("v-in-pw-only", "SIP", "CreateSIPInboundTrunk",
      {"trunk": {"name": "pw", "auth_password": "only-pw", "numbers": ["+15550000002"]}}),
    S("v-in-bad-number", "SIP", "CreateSIPInboundTrunk",
      {"trunk": {"name": "num", "numbers": ["abc"], "allowed_numbers": ["+"]}}),
    S("v-out-no-address", "SIP", "CreateSIPOutboundTrunk", {"trunk": {"name": "noaddr"}}),
    S("v-out-bad-transport", "SIP", "CreateSIPOutboundTrunk",
      {"trunk": {"address": "sip.example.com", "transport": 99}}),
    S("v-out-bad-country", "SIP", "CreateSIPOutboundTrunk",
      {"trunk": {"address": "sip.example.com", "destination_country": "us"}}),
    S("v-out-address-url", "SIP", "CreateSIPOutboundTrunk",
      {"trunk": {"address": "sip://sip.example.com"}}),
    S("v-get-bad-id", "SIP", "GetSIPInboundTrunk", {"sip_trunk_id": "ST_deadbeef"}),
    S("v-update-missing", "SIP", "UpdateSIPInboundTrunk", {"sip_trunk_id": "ST_deadbeef",
                                                           "replace": {"name": "x"}}),
    S("v-update-no-action", "SIP", "UpdateSIPInboundTrunk", {"sip_trunk_id": "{{in_id}}"}),
    S("v-update-bad-listop", "SIP", "UpdateSIPInboundTrunk",
      {"sip_trunk_id": "{{in_id}}", "update": {"numbers": {"set": ["a"], "add": ["b"]}}}),
    S("v-rule-no-rule", "SIP", "CreateSIPDispatchRule", {"dispatch_rule": {"name": "empty"}}),
    S("v-rule-bad-pin", "SIP", "CreateSIPDispatchRule",
      {"dispatch_rule": {"rule": {"dispatch_rule_direct": {"room_name": "r", "pin": "ab"}}}}),
    S("v-rule-no-room", "SIP", "CreateSIPDispatchRule",
      {"dispatch_rule": {"rule": {"dispatch_rule_direct": {"pin": "1234"}}}}),
    S("v-rule-unknown-trunk", "SIP", "CreateSIPDispatchRule",
      {"dispatch_rule": {"rule": {"dispatch_rule_direct": {"room_name": "r2"}},
                         "trunk_ids": ["SD_not_real"]}}),
    S("v-rule-id-required", "SIP", "DeleteSIPDispatchRule", {}),
    S("v-trunk-delete", "SIP", "DeleteSIPTrunk", {"sip_trunk_id": "{{out_id}}"}),
    S("v-trunk-delete-again", "SIP", "DeleteSIPTrunk", {"sip_trunk_id": "{{out_id}}"}),
    S("v-participant-empty", "SIP", "CreateSIPParticipant", {}),
    S("v-transfer-empty", "SIP", "TransferSIPParticipant", {}),
    S("v-transfer-rooms", "SIP", "TransferSIPParticipant",
      {"room_name": "sip-direct", "participant_identity": "pi", "transfer_to_number": "1555"}),
    # ---- Ingress create matrix: validation order + transcoding defaulting
    S("ig-rtmp", "Ingress", "CreateIngress",
      {"input_type": 0, "name": "i-rtmp", "room_name": "r-ing", "participant_identity": "pi",
       "participant_name": "pn", "participant_metadata": "pm"}, {"ig_id": "ingress_id"}),
    S("ig-rtmp-get", "Ingress", "ListIngress", {"ingress_id": "{{ig_id}}"}),
    S("ig-whip", "Ingress", "CreateIngress",
      {"input_type": 1, "name": "i-whip", "room_name": "r-ing", "participant_identity": "whip"},
      {"whip_id": "ingress_id"}),
    S("ig-whip-transcode", "Ingress", "CreateIngress",
      {"input_type": 1, "name": "i-whip-tc", "room_name": "r-ing", "participant_identity": "whiptc",
       "enable_transcoding": True}),
    S("ig-whip-notc-opts", "Ingress", "CreateIngress",
      {"input_type": 1, "name": "i-whip-bad", "room_name": "r-ing", "participant_identity": "whipbad",
       "enable_transcoding": False, "video": {"preset": 1}}),
    S("ig-rtmp-notc", "Ingress", "CreateIngress",
      {"input_type": 0, "name": "i-rtmp-bad", "room_name": "r-ing", "participant_identity": "rtmpbad",
       "enable_transcoding": False}),
    S("ig-rtmp-bypass", "Ingress", "CreateIngress",
      {"input_type": 0, "name": "i-bypass", "room_name": "r-ing", "participant_identity": "bypass",
       "bypass_transcoding": True}),
    S("ig-whip-bypass-opts", "Ingress", "CreateIngress",
      {"input_type": 1, "name": "i-wb", "room_name": "r-ing", "participant_identity": "wb",
       "bypass_transcoding": True, "audio": {"preset": 1}}),
    S("ig-rtmp-no-room", "Ingress", "CreateIngress",
      {"input_type": 0, "name": "i-noroom", "participant_identity": "noroom"}),
    S("ig-rtmp-no-identity", "Ingress", "CreateIngress",
      {"input_type": 0, "name": "i-noid", "room_name": "r-ing"}),
    S("ig-url", "Ingress", "CreateIngress",
      {"input_type": 2, "name": "i-url", "url": "http://example.com/a.mp4", "room_name": "r-url",
       "participant_identity": "urlp"}),
    S("ig-url-scheme", "Ingress", "CreateIngress",
      {"input_type": 2, "url": "ftp://example.com/a.mp4", "room_name": "r-url",
       "participant_identity": "urlftp"}),
    S("ig-url-empty", "Ingress", "CreateIngress", {"input_type": 2, "room_name": "r-url"}),
    S("ig-url-disabled", "Ingress", "CreateIngress",
      {"input_type": 2, "url": "http://example.com/a.mp4", "room_name": "r-url", "enabled": False}),
    S("ig-url-sanitize", "Ingress", "CreateIngress",
      {"input_type": 2, "url": "http://example.com:80/../a%2Fb.mp4?x=1&y=2#frag",
       "room_name": "r-url", "participant_identity": "urlsan"}),
    S("ig-type-bogus", "Ingress", "CreateIngress",
      {"input_type": 7, "room_name": "r-ing", "participant_identity": "bogus"}),
    S("ig-video-preset-bad", "Ingress", "CreateIngress",
      {"input_type": 0, "room_name": "r-ing", "participant_identity": "vpb",
       "video": {"preset": 99}}),
    S("ig-video-layers", "Ingress", "CreateIngress",
      {"input_type": 0, "room_name": "r-ing", "participant_identity": "vl",
       "video": {"options": {"frame_rate": 30, "video_codec": 1, "layers": [
           {"quality": 1, "width": 640, "height": 360, "bitrate": 100},
           {"quality": 0, "width": 320, "height": 240, "bitrate": 50}]}}}),
    S("ig-video-odd", "Ingress", "CreateIngress",
      {"input_type": 0, "room_name": "r-ing", "participant_identity": "vo",
       "video": {"options": {"layers": [{"quality": 0, "width": 321, "height": 240}]}}}),
    S("ig-video-dup", "Ingress", "CreateIngress",
      {"input_type": 0, "room_name": "r-ing", "participant_identity": "vd",
       "video": {"options": {"layers": [
           {"quality": 0, "width": 320, "height": 240},
           {"quality": 0, "width": 640, "height": 480}]}}}),
    S("ig-video-codec", "Ingress", "CreateIngress",
      {"input_type": 0, "room_name": "r-ing", "participant_identity": "vc",
       "video": {"options": {"video_codec": 2, "layers": [
           {"quality": 0, "width": 320, "height": 240}]}}}),
    S("ig-video-frate", "Ingress", "CreateIngress",
      {"input_type": 0, "room_name": "r-ing", "participant_identity": "vf",
       "video": {"options": {"frame_rate": -1, "layers": [
           {"quality": 0, "width": 320, "height": 240}]}}}),
    S("ig-video-source", "Ingress", "CreateIngress",
      {"input_type": 0, "room_name": "r-ing", "participant_identity": "vs",
       "video": {"source": 2, "options": {"layers": [{"quality": 0, "width": 320,
                                                     "height": 240}]}}}),
    S("ig-audio-channels", "Ingress", "CreateIngress",
      {"input_type": 0, "room_name": "r-ing", "participant_identity": "ac",
       "audio": {"options": {"audio_codec": 1, "channels": 3}}}),
    S("ig-audio-source", "Ingress", "CreateIngress",
      {"input_type": 0, "room_name": "r-ing", "participant_identity": "aus",
       "audio": {"source": 1, "options": {"channels": 1}}}),
    S("ig-audio-preset-bad", "Ingress", "CreateIngress",
      {"input_type": 0, "room_name": "r-ing", "participant_identity": "apb",
       "audio": {"preset": 99}}),
    S("ig-audio-codec", "Ingress", "CreateIngress",
      {"input_type": 0, "room_name": "r-ing", "participant_identity": "acodec",
       "audio": {"options": {"audio_codec": 5, "channels": 1}}}),
    S("ig-both-preset-and-opts", "Ingress", "CreateIngress",
      {"input_type": 0, "room_name": "r-ing", "participant_identity": "bp",
       "video": {"preset": 1, "options": {"layers": [{"quality": 0, "width": 320,
                                                     "height": 240}]}}}),
    # ---- Ingress lifecycle over the persisted record
    S("ig-list-room", "Ingress", "ListIngress", {"room_name": "r-ing"}),
    S("ig-list-all", "Ingress", "ListIngress", {}),
    S("ig-update", "Ingress", "UpdateIngress",
      {"ingress_id": "{{ig_id}}", "name": "i-rtmp-2", "participant_name": "pn2"}),
    S("ig-update-enable", "Ingress", "UpdateIngress",
      {"ingress_id": "{{ig_id}}", "enabled": False}),
    S("ig-update-transcode-off", "Ingress", "UpdateIngress",
      {"ingress_id": "{{ig_id}}", "enable_transcoding": False}),
    S("ig-update-missing", "Ingress", "UpdateIngress", {"ingress_id": "IN_missing", "name": "x"}),
    S("ig-update-whip", "Ingress", "UpdateIngress",
      {"ingress_id": "{{whip_id}}", "enable_transcoding": True, "video": {"preset": 1}}),
    S("ig-get-missing", "Ingress", "ListIngress", {"ingress_id": "IN_missing"}),
    S("ig-delete", "Ingress", "DeleteIngress", {"ingress_id": "{{whip_id}}"}),
    S("ig-delete-again", "Ingress", "DeleteIngress", {"ingress_id": "{{whip_id}}"}),
    S("ig-list-after-delete", "Ingress", "ListIngress", {"room_name": "r-ing"}),
    # ---- Egress listing over the (empty) store, plus stop/list wording
    S("eg-list", "Egress", "ListEgress", {}),
    S("eg-list-active", "Egress", "ListEgress", {"active": True}),
    S("eg-list-room", "Egress", "ListEgress", {"room_name": "r-ing"}),
    S("eg-get-missing", "Egress", "ListEgress", {"egress_id": "EG_missing"}),
    # ---- Room-side egress configuration carried into the stored room record
    S("room-egress", "RoomService", "CreateRoom",
      {"name": "r-egcfg", "egress": {"room": {"file_outputs": [{"filepath": "a.ogg",
                                                                "file_type": 1}],
                                              "encoder": 1}}, "metadata": "m"},
      room="r-egcfg"),
    S("room-egress-read", "RoomService", "ListRooms", {"names": ["r-egcfg"]}),
    # ---- Catalog round-trip: what a stored room record looks like when read back
    S("rc-plain", "RoomService", "CreateRoom", {"name": "rc-1"}),
    S("rc-plain-list", "RoomService", "ListRooms", {"names": ["rc-1"]}),
    S("rc-meta", "RoomService", "UpdateRoomMetadata", {"room": "rc-1", "metadata": "m1"}),
    S("rc-meta-list", "RoomService", "ListRooms", {"names": ["rc-1"]}),
    S("rc-mp", "RoomService", "CreateRoom",
      {"name": "rc-2", "max_participants": 5, "tags": {"tier": "gold"}}),
    S("rc-mp-list", "RoomService", "ListRooms", {"names": ["rc-2"]}),
    S("rc-list-all", "RoomService", "ListRooms", {}),
    S("room-agent", "AgentDispatchService", "CreateDispatch",
      {"agent_name": "a1", "room": "r-egcfg", "metadata": "d"}, room="r-egcfg"),
    S("room-agent-list", "AgentDispatchService", "ListDispatch", {"room": "r-egcfg"},
      room="r-egcfg"),
]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("official", "rust", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--broker", type=Path, default=Path("/opt/homebrew/opt/redis/bin/redis-server"))
    parser.add_argument("--redis-cli", type=Path, default=Path("/opt/homebrew/opt/redis/bin/redis-cli"))
    args = parser.parse_args()
    args.output.mkdir(mode=0o700, parents=True, exist_ok=True)
    if base.sha(args.official) != base.GO_ORACLE_SHA256:
        raise RuntimeError("pinned Go oracle identity mismatch")

    ports = {"http": reserve(), "tcp": reserve(), "udp": reserve(),
             "debug": reserve(), "redis": reserve()}
    redis = f"127.0.0.1:{ports['redis']}"
    broker, broker_out = sp.start_broker(args.broker, ports["redis"], args.output)

    def flush():
        subprocess.run([str(args.redis_cli), "-h", "127.0.0.1", "-p", str(ports["redis"]),
                        "FLUSHALL"], capture_output=True, timeout=10)

    flush()
    go = run_side("go", args.official, ports, args.output, redis)
    flush()
    rust = run_side("rust", args.rust, ports, args.output, redis)
    flush()
    broker.send_signal(signal.SIGTERM)
    try:
        broker.wait(timeout=10)
    except subprocess.TimeoutExpired:
        broker.kill()
        broker.wait()
    broker_out.close()

    names = [s[0] for s in STEPS]
    gt = {s["step"]: s for s in go["steps"]}
    rt = {s["step"]: s for s in rust["steps"]}
    diffs = [{"step": n, "go": gt.get(n), "rust": rt.get(n)} for n in names if gt.get(n) != rt.get(n)]
    report = {"go": go, "rust": rust, "steps": names, "step_count": len(names),
              "profile": {"redis": redis, "ports": ports}, "diff_count": len(diffs),
              "diffs": diffs, "fixed_go_source": "e5655ac20267fa5005dccaf3f0e3bfc3ea688c07",
              "go_binary_sha256": go["binary_sha256"], "rust_binary_sha256": rust["binary_sha256"]}
    (args.output / "BATCH.json").write_text(json.dumps(report, indent=2) + "\n")
    print(f"steps={len(names)} go={len(go['steps'])} rust={len(rust['steps'])} diffs={len(diffs)}")
    for side, obs in (("go", go), ("rust", rust)):
        if obs["failure"]:
            print(f"  {side} failure: {obs['failure']}")
    for d in diffs:
        print(f"  DIFF {d['step']}\n    go  : {json.dumps(d['go'], sort_keys=True)[:300]}"
              f"\n    rust: {json.dumps(d['rust'], sort_keys=True)[:300]}")
    return 0 if not diffs else 1


if __name__ == "__main__":
    raise SystemExit(main())
