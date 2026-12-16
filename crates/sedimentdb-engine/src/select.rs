//! Which segments to compact (SELECT_COMPACTION, tag 26).
//!
//! Segments are listed oldest first. A merge always takes a *window*: neighbours in that list whose commit ranges
//! touch (`next.min == prev.max + 1`), so the output covers one unbroken commit range and replaces its inputs in place.
//! A window is acceptable when it holds 2 to `MAX_WINDOW` segments, its input is at most `MAX_INPUT_BYTES`, and its
//! estimated output (input bytes × live documents / stored documents, when the engine knows the segments) is at
//! most `MAX_OUTPUT_BYTES`. Among acceptable windows:
//!
//! 1. **Tier merge** (reason 1): at least `MIN_TIER` segments of similar size (largest ≤ `SIZE_RATIO` × smallest,
//!    sizes below `SIZE_FLOOR` count as the floor), or any window whose estimate drops at least half its input (dead
//!    versions to reclaim). Merging similar sizes keeps write amplification logarithmic: a byte is rewritten about
//!    once per size tier. The window that reclaims the most bytes wins, then the one rewriting fewer bytes, then the
//!    one removing more segments, then the older one.
//! 2. **Segment limit** (reason 2): with more than `SEGMENT_LIMIT` segments and no tier merge, the window with the
//!    smallest estimated output per segment it removes, so the count comes down at the lowest rewrite cost.
//!
//! A healthy set (fewer than `MIN_TIER` similar neighbours, little dead data, under the limit) selects nothing.

use sedimentdb_core::error::{Error, Result};
use sedimentdb_core::wire::{Cursor, Writer};

const MIB: u64 = 1 << 20;
/// Fewest similar neighbours a tier merge takes.
pub const MIN_TIER: usize = 4;
/// Most segments one merge takes.
pub const MAX_WINDOW: usize = 10;
/// Neighbours are similar when the largest is at most this many times the smallest.
pub const SIZE_RATIO: u64 = 3;
/// Segments smaller than this are treated as this big when comparing sizes: tiny segments always merge together.
pub const SIZE_FLOOR: u64 = MIB;
pub const MAX_INPUT_BYTES: u64 = 512 * MIB;
pub const MAX_OUTPUT_BYTES: u64 = 64 * MIB;
/// Past this many segments a merge is forced.
pub const SEGMENT_LIMIT: usize = 16;
/// Segment ids stay exact in a JS number.
const MAX_SEGMENT_ID: u64 = (1 << 53) - 1;

/// A segment as the request names it, with what the engine knows of it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Seg {
    pub id: u64,
    pub bytes: u64,
    pub min: u64,
    pub max: u64,
    /// (stored documents, documents no newer write hides); None when the engine does not hold this exact segment.
    pub docs: Option<(u64, u64)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason { Tier = 1, SegmentLimit = 2 }

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Selection {
    pub reason: Reason,
    pub start: usize,
    pub count: usize,
    pub input_bytes: u64,
    pub estimated_output_bytes: u64,
    pub output_id: u64,
    pub output_min: u64,
    pub output_max: u64,
}

/// `u32 n, n × (u64 id, u64 bytes, u64 minCommitSeq, u64 maxCommitSeq)`.
pub fn decode_request(c: &mut Cursor) -> Result<Vec<Seg>> {
    let n = c.u32()? as usize;
    let segs = (0..c.counted(n, 32)?).map(|_| Ok(Seg { id: c.u64()?, bytes: c.u64()?, min: c.u64()?, max: c.u64()?, docs: None })).collect::<Result<Vec<_>>>()?;
    c.finish()?;
    Ok(segs)
}

/// `u8 0`, or `u8 1, u8 reason, u32 start, u32 count, u64 inputBytes, u64 estimatedOutputBytes, u64 outputId,
/// u64 outputMinCommitSeq, u64 outputMaxCommitSeq, bytes32 (u32 n, n × bytes32 mask)`.
pub fn encode_response(sel: Option<&Selection>, masks: &[Vec<u8>]) -> Vec<u8> {
    let mut w = Writer::new();
    let Some(s) = sel else { w.u8(0); return w.finish() };
    w.u8(1).u8(s.reason as u8).u32(s.start as u32).u32(s.count as u32);
    for v in [s.input_bytes, s.estimated_output_bytes, s.output_id, s.output_min, s.output_max] { w.u64(v); }
    let mut blob = Writer::new();
    blob.u32(masks.len() as u32);
    for m in masks { blob.bytes32(m); }
    w.bytes32(&blob.finish());
    w.finish()
}

/// The policy, then the output's id (one past the largest id) and commit range.
pub fn select(segs: &[Seg]) -> Result<Option<Selection>> {
    let Some((reason, start, count, input, est)) = choose(segs) else { return Ok(None) };
    let max_id = segs.iter().map(|s| s.id).max().unwrap_or(0);
    if max_id >= MAX_SEGMENT_ID { return Err(Error::corruption(format!("segment ids are exhausted (largest is {max_id})"))); }
    Ok(Some(Selection {
        reason, start, count, input_bytes: input, estimated_output_bytes: est,
        output_id: max_id + 1, output_min: segs[start].min, output_max: segs[start + count - 1].max,
    }))
}

/// (input bytes, estimated output bytes) of an acceptable window.
fn window(w: &[Seg]) -> Option<(u64, u64)> {
    if w.len() < 2 || w.len() > MAX_WINDOW { return None; }
    if !w.windows(2).all(|p| p[0].max.checked_add(1) == Some(p[1].min)) { return None; }
    let input = w.iter().try_fold(0u64, |a, s| a.checked_add(s.bytes)).filter(|&b| b <= MAX_INPUT_BYTES)?;
    let (docs, live) = w.iter().filter_map(|s| s.docs).fold((0u128, 0u128), |a, (d, l)| (a.0 + d as u128, a.1 + l.min(d) as u128));
    // Unknown segments count as all live, so they never make a window look emptier than it is.
    let unknown: u128 = w.iter().filter(|s| s.docs.is_none()).map(|s| s.bytes as u128).sum();
    let known = input as u128 - unknown;
    let est = unknown + if docs == 0 { known } else { (known * live).div_ceil(docs) };
    let est = est as u64; // ≤ input
    (est <= MAX_OUTPUT_BYTES).then_some((input, est))
}

fn similar(w: &[Seg]) -> bool {
    let size = |s: &Seg| s.bytes.max(SIZE_FLOOR) as u128;
    let lo = w.iter().map(size).min().unwrap_or(0);
    w.iter().map(size).max().unwrap_or(0) <= lo * SIZE_RATIO as u128
}

/// (reason, start, count, input, estimate).
fn choose(segs: &[Seg]) -> Option<(Reason, usize, usize, u64, u64)> {
    let candidates: Vec<(usize, usize, u64, u64)> = (0..segs.len())
        .flat_map(|s| (2..=MAX_WINDOW.min(segs.len() - s)).map(move |c| (s, c)))
        .filter_map(|(s, c)| window(&segs[s..s + c]).map(|(i, e)| (s, c, i, e)))
        .collect();
    let reclaims_half = |&(_, _, i, e): &(usize, usize, u64, u64)| i > 0 && 2 * (i - e) as u128 >= i as u128;
    let tier = candidates.iter().filter(|w| (w.1 >= MIN_TIER && similar(&segs[w.0..w.0 + w.1])) || reclaims_half(w)).max_by(|a, b| {
        (a.2 - a.3).cmp(&(b.2 - b.3)).then(b.2.cmp(&a.2)).then(a.1.cmp(&b.1)).then(b.0.cmp(&a.0))
    });
    if let Some(&(s, c, i, e)) = tier { return Some((Reason::Tier, s, c, i, e)); }
    if segs.len() <= SEGMENT_LIMIT { return None; }
    // Cheapest output per removed segment: est_a / (count_a − 1) < est_b / (count_b − 1), then the older window.
    candidates.iter().min_by(|a, b| ((a.3 as u128) * (b.1 as u128 - 1)).cmp(&((b.3 as u128) * (a.1 as u128 - 1))).then(a.0.cmp(&b.0)))
        .map(|&(s, c, i, e)| (Reason::SegmentLimit, s, c, i, e))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Segments with these sizes and one commit each, ids 1.., all live (unknown to the engine).
    fn sized(bytes: &[u64]) -> Vec<Seg> {
        bytes.iter().enumerate().map(|(i, &b)| Seg { id: i as u64 + 1, bytes: b, min: i as u64 + 1, max: i as u64 + 1, docs: None }).collect()
    }
    fn pick(s: &[Seg]) -> Option<(Reason, usize, usize)> { select(s).unwrap().map(|x| (x.reason, x.start, x.count)) }

    /// Every selection is an in-bounds run of touching neighbours within the caps.
    fn check(segs: &[Seg]) {
        let Some(x) = select(segs).unwrap() else { return };
        assert!(x.count >= 2 && x.count <= MAX_WINDOW && x.start + x.count <= segs.len());
        let w = &segs[x.start..x.start + x.count];
        assert!(w.windows(2).all(|p| p[1].min == p[0].max + 1), "not adjacent: {w:?}");
        assert_eq!(x.input_bytes, w.iter().map(|s| s.bytes).sum::<u64>());
        assert!(x.input_bytes <= MAX_INPUT_BYTES && x.estimated_output_bytes <= MAX_OUTPUT_BYTES && x.estimated_output_bytes <= x.input_bytes);
        assert_eq!((x.output_min, x.output_max), (w[0].min, w[w.len() - 1].max));
        assert_eq!(x.output_id, segs.iter().map(|s| s.id).max().unwrap() + 1);
    }

    #[test]
    fn healthy_sets_select_nothing() {
        assert_eq!(pick(&sized(&[])), None);
        assert_eq!(pick(&sized(&[100])), None);
        assert_eq!(pick(&sized(&[100, 100, 100])), None);
        // Each segment several times the next: one per tier.
        assert_eq!(pick(&sized(&[256 * MIB, 64 * MIB, 16 * MIB, 4 * MIB, MIB])), None);
    }

    #[test]
    fn similar_neighbours_merge() {
        assert_eq!(pick(&sized(&[100; 4])), Some((Reason::Tier, 0, 4)));
        // Equal benefit: the smallest rewrite, MIN_TIER segments at a time.
        assert_eq!(pick(&sized(&[100; 12])), Some((Reason::Tier, 0, 4)));
        // The big old segment stays out; the four small ones after it merge.
        assert_eq!(pick(&sized(&[40 * MIB, 2 * MIB, 2 * MIB, 3 * MIB, 2 * MIB])), Some((Reason::Tier, 1, 4)));
        // Not similar enough: 2 MiB vs 7 MiB.
        assert_eq!(pick(&sized(&[2 * MIB, 2 * MIB, 2 * MIB, 7 * MIB])), None);
    }

    #[test]
    fn never_spans_a_gap_in_commits() {
        let mut s = sized(&[100; 6]);
        for x in &mut s[3..] { x.min += 1; x.max += 1; }
        // Two runs of three: neither reaches the tier width.
        assert_eq!(pick(&s), None);
        let mut s = sized(&[100; 8]);
        for x in &mut s[4..] { x.min += 5; x.max += 5; }
        assert_eq!(pick(&s), Some((Reason::Tier, 0, 4)));
        // Overlapping ranges are not neighbours either.
        let mut s = sized(&[100; 4]);
        s[2].min -= 1;
        assert_eq!(pick(&s), None);
    }

    #[test]
    fn dead_versions_are_reclaimed_first() {
        let mut s = sized(&[10 * MIB, 10 * MIB, 10 * MIB, 10 * MIB, 30 * MIB, 30 * MIB]);
        for x in &mut s { x.docs = Some((100, 100)); }
        assert_eq!(pick(&s), Some((Reason::Tier, 0, 4)));
        // The two big ones lost 80 % of their documents: reclaiming them beats the tier, and taking more neighbours
        // along would reclaim nothing more while rewriting more.
        s[4].docs = Some((100, 20));
        s[5].docs = Some((100, 20));
        let x = select(&s).unwrap().unwrap();
        assert_eq!((x.reason, x.start, x.count), (Reason::Tier, 4, 2));
        assert_eq!(x.estimated_output_bytes, 12 * MIB);
        // Fully dead pair of dissimilar sizes.
        let mut s = sized(&[MIB, 20 * MIB]);
        s[0].docs = Some((5, 0));
        s[1].docs = Some((9, 0));
        assert_eq!(pick(&s), Some((Reason::Tier, 0, 2)));
    }

    #[test]
    fn respects_byte_caps() {
        // Similar, but four would pass MAX_OUTPUT_BYTES and three are below the tier width.
        assert_eq!(pick(&sized(&[20 * MIB; 4])), None);
        // Dead enough to fit the output cap, but the input cap still holds.
        let mut s = sized(&[200 * MIB; 3]);
        for x in &mut s { x.docs = Some((10, 1)); }
        let x = select(&s).unwrap().unwrap();
        assert_eq!((x.start, x.count), (0, 2));
        assert!(x.input_bytes <= MAX_INPUT_BYTES);
        for x in &mut s { x.bytes = 300 * MIB; }
        assert_eq!(pick(&s), None);
    }

    #[test]
    fn forces_a_merge_past_the_segment_limit() {
        // Growing sizes never form a tier, but 17 segments are too many: the cheapest pair goes.
        let s = sized(&(0..17).map(|i| MIB << (i % 6)).collect::<Vec<_>>());
        assert_eq!(pick(&s[..16]), None);
        let x = select(&s).unwrap().unwrap();
        assert_eq!(x.reason, Reason::SegmentLimit);
        assert!(x.estimated_output_bytes <= 3 * MIB, "{x:?}");
        // Under pressure the caps still hold: nothing fits, nothing is chosen.
        let huge = sized(&[600 * MIB; 17]);
        assert_eq!(pick(&huge), None);
    }

    #[test]
    fn properties_hold_on_generated_sets() {
        let mut seed = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = move || { seed ^= seed << 13; seed ^= seed >> 7; seed ^= seed << 17; seed };
        for _ in 0..2000 {
            let n = (next() % 24) as usize;
            let mut seq = 1;
            let segs: Vec<Seg> = (0..n).map(|i| {
                seq += (next() % 5 == 0) as u64; // occasional gap
                let len = 1 + next() % 3;
                let bytes = [100, MIB, 5 * MIB, 40 * MIB, 300 * MIB][(next() % 5) as usize] + next() % 1000;
                let docs = (next() % 3 != 0).then(|| { let d = next() % 50; (d, if d == 0 { 0 } else { next() % (d + 1) }) });
                let s = Seg { id: i as u64 * 3 + 1, bytes, min: seq, max: seq + len - 1, docs };
                seq += len;
                s
            }).collect();
            check(&segs);
        }
    }

    #[test]
    fn id_space_and_wire() {
        let mut s = sized(&[100; 4]);
        s[3].id = MAX_SEGMENT_ID - 1;
        assert_eq!(select(&s).unwrap().unwrap().output_id, MAX_SEGMENT_ID);
        s[3].id = MAX_SEGMENT_ID;
        assert_eq!(select(&s).unwrap_err().status, 4);
        let x = select(&sized(&[100; 4])).unwrap();
        let out = encode_response(x.as_ref(), &[vec![7], vec![], vec![], vec![]]);
        assert_eq!(&out[..10], &[1, 1, 0, 0, 0, 0, 4, 0, 0, 0]);
        assert_eq!(out.len(), 10 + 40 + 4 + 4 + 4 * 4 + 1);
        assert_eq!(encode_response(None, &[]), [0]);
        let mut req = Writer::new();
        req.u32(1).u64(9).u64(10).u64(1).u64(2);
        assert_eq!(decode_request(&mut Cursor::new(&req.finish())).unwrap(), vec![Seg { id: 9, bytes: 10, min: 1, max: 2, docs: None }]);
        assert!(decode_request(&mut Cursor::new(&[1, 0, 0, 0])).is_err());
    }
}
