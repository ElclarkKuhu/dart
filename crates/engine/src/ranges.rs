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

    pub fn from_ranges(mut ranges: Vec<(u64, u64)>) -> Self {
        ranges.retain(|&(s, e)| s < e);
        if ranges.len() <= 1 {
            return Self { ranges };
        }
        ranges.sort_unstable_by_key(|&(s, e)| (s, e));
        let mut merged: Vec<(u64, u64)> = Vec::with_capacity(ranges.len());
        for (s, e) in ranges {
            if let Some(last) = merged.last_mut() {
                if s <= last.1 {
                    if e > last.1 {
                        last.1 = e;
                    }
                    continue;
                }
            }
            merged.push((s, e));
        }
        Self { ranges: merged }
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
        let idx = self.ranges.partition_point(|&(_, r_end)| r_end < start);
        if idx == self.ranges.len() {
            self.ranges.push((start, end));
            return;
        }
        if self.ranges[idx].0 > end {
            self.ranges.insert(idx, (start, end));
            return;
        }

        let new_start = start.min(self.ranges[idx].0);
        let mut new_end = end;
        let mut merge_end = idx;
        while merge_end < self.ranges.len() && self.ranges[merge_end].0 <= new_end {
            new_end = new_end.max(self.ranges[merge_end].1);
            merge_end += 1;
        }
        self.ranges[idx] = (new_start, new_end);
        if merge_end > idx + 1 {
            self.ranges.drain(idx + 1..merge_end);
        }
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

    #[test]
    fn from_ranges_sorts_and_coalesces_in_place() {
        let rs = RangeSet::from_ranges(vec![(30, 40), (0, 10), (5, 20), (20, 30), (50, 50)]);
        assert_eq!(rs.as_slice(), &[(0, 40)]);
        assert_eq!(rs.total_bytes(), 40);
    }

    #[test]
    fn bridges_multiple_ranges_and_preserves_order() {
        let mut rs = RangeSet::new();
        rs.insert(0, 10);
        rs.insert(20, 30);
        rs.insert(40, 50);
        rs.insert(12, 18);
        assert_eq!(rs.as_slice(), &[(0, 10), (12, 18), (20, 30), (40, 50)]);

        rs.insert(10, 42);
        assert_eq!(rs.as_slice(), &[(0, 50)]);
    }
}
