use regex_syntax::hir::{Class, Hir, HirKind};
fn keys(h: &Hir) -> Vec<Vec<u8>> {
    match h.kind() {
        HirKind::Literal(l) => vec![l.0.to_vec()],
        HirKind::Capture(c) => keys(&c.sub),
        HirKind::Repetition(r) if r.min > 0 => keys(&r.sub),
        HirKind::Concat(parts) => {
            let mut best = Vec::new();
            let mut run = Vec::new();
            for p in parts {
                let mut k = keys(p);
                if let HirKind::Class(Class::Unicode(c)) = p.kind() {
                    let mut it = c.iter();
                    if let (Some(a), Some(b), None) = (it.next(), it.next(), it.next())
                        && a.start() == a.end()
                        && b.start() == b.end()
                        && a.start().is_ascii_uppercase()
                        && a.start().to_ascii_lowercase() == b.start()
                    {
                        k = vec![vec![a.start() as u8]];
                    }
                }
                if k.len() == 1 && matches!(p.kind(), HirKind::Literal(_) | HirKind::Class(_)) {
                    run.extend_from_slice(&k[0]);
                    k = vec![run.clone()];
                } else {
                    run.clear();
                }
                if score(&k) > score(&best) {
                    best = k;
                }
            }
            best
        }
        HirKind::Alternation(parts) => {
            let mut all = Vec::new();
            for p in parts {
                let k = keys(p);
                if k.is_empty() {
                    return vec![];
                }
                all.extend(k);
            }
            all
        }
        _ => vec![],
    }
}
// Common UA boilerplate (e.g. AppleWebKit) is a poor discriminator
// even if longer than the device or browser name. This is a ranking only.
fn score(keys: &[Vec<u8>]) -> (bool, usize) {
    keys.iter()
        .map(|key| {
            let common = super::WARM_CLIENTS.iter().any(|ua| {
                !key.is_empty()
                    && ua
                        .as_bytes()
                        .windows(key.len())
                        .any(|w| w.eq_ignore_ascii_case(key))
            });
            (!common, key.len())
        })
        .min()
        .unwrap_or_default()
}

pub(super) fn required(pattern: &str) -> Vec<Vec<u8>> {
    keys(&regex_syntax::parse(pattern).expect("UA syntax"))
}
