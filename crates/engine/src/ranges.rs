use serde::{Deserialize, Serialize};

/// Maintains sorted, coalesced, non-overlapping half-open byte intervals `[start, end)`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RangeSet {
    ranges: Vec<(u64, u64)>,
}

impl RangeSet {
    pub fn new() -> Self {
        Self { ranges: Vec::new() }
    }

    pub fn from_ranges(ranges: Vec<(u64, u64)>) -> Self {
        let mut set = Self::new();
        for (s, e) in ranges {
            set.insert(s, e);
        }
        set
    }

    pub fn as_slice(&self) -> &[(u64, u64)] {
        &self.ranges
    }

    pub fn to_vec(&self) -> Vec<(u64, u64)> {
        self.ranges.clone()
    }

    pub fn insert(&mut self, start: u64, end: u64) {
        if start >= end {
            return;
        }
        let mut new_start = start;
        let mut new_end = end;
        let mut inserted = false;
        let mut out = Vec::with_capacity(self.ranges.len() + 1);

        for &(r_start, r_end) in &self.ranges {
            if r_end < new_start {
                out.push((r_start, r_end));
            } else if r_start > new_end {
                if !inserted {
                    out.push((new_start, new_end));
                    inserted = true;
                }
                out.push((r_start, r_end));
            } else {
                new_start = new_start.min(r_start);
                new_end = new_end.max(r_end);
            }
        }
        if !inserted {
            out.push((new_start, new_end));
        }
        self.ranges = out;
    }

    pub fn total_bytes(&self) -> u64 {
        self.ranges.iter().map(|&(s, e)| e - s).sum()
    }

    pub fn missing_gaps(&self, total_size: u64) -> Vec<(u64, u64)> {
        if total_size == 0 {
            return Vec::new();
        }
        let mut gaps = Vec::new();
        let mut cursor = 0u64;
        for &(s, e) in &self.ranges {
            if s >= total_size {
                break;
            }
            if s > cursor {
                gaps.push((cursor, s.min(total_size)));
            }
            cursor = cursor.max(e.min(total_size));
        }
        if cursor < total_size {
            gaps.push((cursor, total_size));
        }
        gaps
    }

    pub fn is_complete(&self, total_size: u64) -> bool {
        if total_size == 0 {
            return true;
        }
        self.ranges.len() == 1 && self.ranges[0].0 == 0 && self.ranges[0].1 >= total_size
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coalesces_adjacent_and_overlapping() {
        let mut rs = RangeSet::new();
        rs.insert(10, 20);
        rs.insert(0, 5);
        rs.insert(5, 10);
        assert_eq!(rs.as_slice(), &[(0, 20)]);

        rs.insert(25, 35);
        rs.insert(15, 28);
        assert_eq!(rs.as_slice(), &[(0, 35)]);
        assert_eq!(rs.total_bytes(), 35);
    }

    #[test]
    fn computes_gaps_and_completion() {
        let mut rs = RangeSet::new();
        rs.insert(10, 20);
        rs.insert(50, 70);
        assert_eq!(rs.missing_gaps(100), vec![(0, 10), (20, 50), (70, 100)]);
        assert!(!rs.is_complete(100));

        rs.insert(0, 10);
        rs.insert(20, 50);
        rs.insert(70, 100);
        assert!(rs.missing_gaps(100).is_empty());
        assert!(rs.is_complete(100));
    }
}
