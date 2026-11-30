// One address-redaction policy for every interop artifact this harness writes.
//
// Why it is shared: the leg recorder and the step-18 attribution collector both embed host
// addresses in committed evidence, and they had each grown their own copy of the rule. Both copies
// covered RFC 1918 only, which is not the whole leak - a browser leg also records the
// STUN-derived server-reflexive ICE candidate and the peer's resolved `ip`, and on a host whose NIC
// has a public address those values are publicly routable, so they passed through untouched and
// were published (measured in the C114-e VP8 A/B slot: 148 occurrences across 20 legs). A mechanism
// that generic belongs in one file, so the second class is added here rather than twice more.
//
// Two placeholders, deliberately different: RFC 5737 TEST-NET-2 (198.51.100.<last octet>) marks a
// private address and TEST-NET-1 (192.0.2.<last octet>) marks a routable one, so a reader can still
// tell which rule turned a value into a placeholder. Both keep the last octet, which is how the
// committed evidence distinguishes interfaces within one class.
//
// Left alone on purpose: loopback, the unspecified and broadcast literals, link-local, the
// multicast band, the RFC 5737 documentation ranges themselves (so the rule is idempotent), and the
// RFC 2544 benchmarking band 198.18.0.0/15 - that one is this fixture family's advertised host
// address, and whether already-filed slots should be rewritten is an open owner decision, so this
// module neither redacts it nor claims it is safe.

// Exactly four octets, with no digit or dot on either side: a 5-part run like 1.2.3.4.5 is not an
// address, and the unguarded pattern would happily redact its first four octets and leave ".5".
export const IPV4 = /(?<![\d.])\d{1,3}(?:\.\d{1,3}){3}(?![\d.])/g;
export const PRIVATE = /^(10\.|192\.168\.|172\.(1[6-9]|2\d|3[01])\.)/;
export const KEEP_PREFIX = /^(127\.|0\.0\.0\.0$|255\.255\.255\.255$|169\.254\.|224\.|239\.|192\.0\.2\.|198\.51\.100\.|203\.0\.113\.|198\.18\.|198\.19\.)/;
export const PRIVATE_PLACEHOLDER = '198.51.100.';
export const PUBLIC_PLACEHOLDER = '192.0.2.';

// `text` -> every host address in it replaced by its placeholder. A digit run that is not exactly
// four valid octets (5 parts, or an octet above 255) is left as it was found: rewriting it would
// corrupt an identifier without protecting anything. A run that is exactly four valid octets is
// rewritten even when it was meant as a version - "Chrome/120.0.0.0" in a browser leg's user agent
// becomes 192.0.2.0. That collision is accepted deliberately: the rule cannot tell the two apart,
// the conservative direction is to redact, the last octet survives so equality relations between
// arms do not change, and both arms of every differential pass through this same function.
// Same rule applied to every string in a record, for a writer that serializes a whole receipt
// rather than individual fields. Keys are left untouched and non-string leaves pass through, so the
// shape of the artifact does not change.
export function redactAddressesDeep(value) {
  if (typeof value === 'string') return redactAddresses(value);
  if (Array.isArray(value)) return value.map(redactAddressesDeep);
  if (value && typeof value === 'object') {
    return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, redactAddressesDeep(v)]));
  }
  return value;
}

export function redactAddresses(text) {
  return String(text).replace(IPV4, (match) => {
    if (KEEP_PREFIX.test(match)) return match;
    const octets = match.split('.');
    if (octets.some((o) => Number(o) > 255)) return match;
    const last = octets[octets.length - 1];
    return (PRIVATE.test(match) ? PRIVATE_PLACEHOLDER : PUBLIC_PLACEHOLDER) + last;
  });
}
