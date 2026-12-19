//! Conservative typo suggestions for names that failed normal resolution.

/// Return a unique correction, not an arbitrary winner among equal scores.
pub fn closest<'a>(query: &str, candidates: impl IntoIterator<Item = &'a str>) -> Option<&'a str> {
    closest_matching(query, candidates, |_| true)
}

/// Check applicability only for plausible spellings. A spelling may occur more
/// than once (e.g. overloads); distinct equally good corrections cancel out.
pub fn closest_matching<'a>(
    query: &str,
    candidates: impl IntoIterator<Item = &'a str>,
    mut eligible: impl FnMut(&'a str) -> bool,
) -> Option<&'a str> {
    let length = query.chars().take(5).count();
    if length < 2 {
        return None;
    }
    let mut best = None;
    let mut tied = false;
    for name in candidates {
        if name == query || name.is_empty() {
            continue;
        }
        let Some(rank) = rank(query, length, name) else {
            continue;
        };
        if let Some((prior, winner)) = best {
            if rank > prior || name == winner || (tied && rank == prior) {
                continue;
            }
            if rank == prior {
                tied = eligible(name);
                continue;
            }
        }
        if eligible(name) {
            best = Some((rank, name));
            tied = false;
        }
    }
    best.filter(|_| !tied).map(|(_, name)| name)
}

/// Lower ranks are better. A repair can have several spellings: both the
/// name of an imported module and its alias can identify the same edit.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Rank {
    Exact,
    Case,
    WordBoundary,
    Edits(u8),
}

pub fn match_rank(query: &str, name: &str) -> Option<Rank> {
    if query == name {
        return Some(Rank::Exact);
    }
    let length = query.chars().take(5).count();
    if length < 2 || name.is_empty() {
        return None;
    }
    rank(query, length, name)
}

fn rank(query: &str, length: usize, name: &str) -> Option<Rank> {
    if let Some(style) = style_match(query, name, length >= 4) {
        return Some(style);
    }
    // At most two edits, strictly fewer than half the query's scalars.
    let limit = (length - 1) / 2;
    if limit == 0 || query.len().abs_diff(name.len()) > 4 * limit {
        return None;
    }
    let edits = distance(query, name, limit);
    (edits <= limit).then_some(Rank::Edits(edits as u8))
}

// Compare lowercase mappings per scalar, not normalized resolution keys.
// Permit at most one internal word separator (MaxHealth vs max_health).
// A leading, trailing or repeated underscore is not a word boundary.
fn style_match(query: &str, name: &str, allow_separator: bool) -> Option<Rank> {
    let (mut left, mut right) = (query.chars(), name.chars());
    let mut rank = Rank::Case;
    let mut after_word = false;
    loop {
        let (mut a, mut b) = match (left.next(), right.next()) {
            (None, None) => return Some(rank),
            (Some(a), Some(b)) => (a, b),
            _ => return None,
        };
        if a != b && (a == '_' || b == '_') {
            if !after_word || !allow_separator || rank == Rank::WordBoundary {
                return None;
            }
            rank = Rank::WordBoundary;
            if a == '_' {
                a = left.next()?;
            } else {
                b = right.next()?;
            }
        }
        if a != b
            && !a.eq_ignore_ascii_case(&b)
            && (a.is_ascii() && b.is_ascii() || !a.to_lowercase().eq(b.to_lowercase()))
        {
            return None;
        }
        after_word = a != '_';
    }
}

// With only two edits available, branching at the first mismatch costs
// constant space. Equal runs never consume stack, even on very long names.
fn distance(left: &str, right: &str, remaining: usize) -> usize {
    if remaining == 0 {
        return usize::from(left != right);
    }
    let (mut l, mut r) = (left.chars(), right.chars());
    loop {
        let (before_l, before_r) = (l.as_str(), r.as_str());
        let (a, b) = match (l.next(), r.next()) {
            (None, None) => return 0,
            (None, _) => return 1 + r.take(remaining).count(),
            (_, None) => return 1 + l.take(remaining).count(),
            (Some(a), Some(b)) if a == b => continue,
            (Some(a), Some(b)) => (a, b),
        };
        let (x, y) = (l.as_str(), r.as_str());
        let mut tail = distance(x, y, remaining - 1)
            .min(distance(x, before_r, remaining - 1))
            .min(distance(before_l, y, remaining - 1));
        let (next_l, next_r) = (l.next(), r.next());
        if next_l == Some(b) && next_r == Some(a) {
            tail = tail.min(distance(l.as_str(), r.as_str(), remaining - 1));
        } else if remaining == 2
            && ((next_l == Some(b) && r.next() == Some(a))
                || (next_r == Some(a) && l.next() == Some(b)))
            && l.as_str() == r.as_str()
        {
            // A swap with one intervening insertion or deletion: ab ↔ bXa.
            tail = tail.min(1);
        }
        return 1 + tail;
    }
}

#[cfg(test)]
mod tests {
    use super::{closest, closest_matching};

    #[test]
    fn edits_are_bounded_by_query_length() {
        assert_eq!(closest("pritn", ["point", "print"]), Some("print"));
        assert_eq!(closest("xy", ["yx"]), None);
        assert_eq!(closest("CACAO", ["ABCCAO"]), Some("ABCCAO"));
        assert_eq!(closest("ABCCAO", ["CACAO"]), Some("CACAO"));
        assert_eq!(closest("résmue", ["résume"]), Some("résume"));
        assert_eq!(closest("tile", ["tame"]), None);
    }

    #[test]
    fn only_a_unique_applicable_spelling_wins() {
        assert_eq!(closest("cat", ["cut", "bat"]), None);
        assert_eq!(closest("cat", ["cut", "bat", "CAT"]), Some("CAT"));
        assert_eq!(closest("cat", ["CAT", "Cat"]), None);
        assert_eq!(closest("cat", ["cut", "cut"]), Some("cut"));
        assert_eq!(
            closest_matching("cat", ["cut", "bat"], |n| n != "cut"),
            Some("bat")
        );
        assert_eq!(closest("ID", ["id"]), Some("id"));
        assert_eq!(closest("ÉTAT", ["état"]), Some("état"));
        assert_eq!(closest("MaxHealth", ["max_health"]), Some("max_health"));
        assert_eq!(closest("MAX_HEALTH", ["maxHealth"]), Some("maxHealth"));
        assert_eq!(closest("_DISTANCE", ["distance"]), None);
    }
}
