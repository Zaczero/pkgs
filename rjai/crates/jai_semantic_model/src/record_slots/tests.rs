//! Slot-number preservation, snapshot isolation, and isolated table cost.
use super::*;

#[test]
fn sparse_slots_survive_overwrite_truncate_and_empty_page_removal() {
    let high = u32::MAX as usize;
    let mut live = PagedSlots::selected([(high, 7), (0, 3), (PAGE - 1, 5), (PAGE, 6)]);
    let before = live.clone();
    live.insert(high, 8);
    *live.get_mut(PAGE - 1).unwrap() = 4;
    assert_eq!(live.remove(PAGE), Some(6));
    assert!(live.get(PAGE).is_none());
    assert_eq!(live.pages.len(), 2);
    assert_eq!(live.get(high), Some(&8));
    assert_eq!(before.get(high), Some(&7));
    assert_eq!(before.get(PAGE), Some(&6));
    assert_eq!(before.get(PAGE - 1), Some(&5));
    assert!(live.get(high - 1).is_none());
    live.truncate(PAGE - 1);
    assert_eq!(live.indexed().collect::<Vec<_>>(), [(0, &3)]);
    live.push(9);
    assert_eq!(live.pop(), Some(9));
    assert_eq!(live.pop(), Some(3));
    assert!(live.is_empty());
    assert_eq!(live.pop(), None);
}

// Keep the historical representations in the measurement only. Static dispatch
// allows each lookup to inline just as it could in its owning store.
trait Table: Clone + Default {
    const NAME: &'static str;
    fn set(&mut self, id: usize, value: Arc<usize>);
    fn get(&self, id: usize) -> Option<&Arc<usize>>;
    fn sum(&self) -> usize;
}
impl Table for PagedSlots<Arc<usize>> {
    const NAME: &'static str = "pages";
    fn set(&mut self, i: usize, v: Arc<usize>) {
        self.insert(i, v);
    }
    fn get(&self, i: usize) -> Option<&Arc<usize>> {
        self.get(i)
    }
    fn sum(&self) -> usize {
        self.iter().map(|v| **v).sum()
    }
}
impl Table for Vec<Arc<usize>> {
    const NAME: &'static str = "vec";
    fn set(&mut self, i: usize, v: Arc<usize>) {
        if i == self.len() {
            self.push(v);
        } else {
            self[i] = v;
        }
    }
    fn get(&self, i: usize) -> Option<&Arc<usize>> {
        <[Arc<usize>]>::get(self, i)
    }
    fn sum(&self) -> usize {
        self.iter().map(|v| **v).sum()
    }
}
impl Table for Arc<imbl::Vector<Arc<usize>>> {
    const NAME: &'static str = "imbl-vec";
    fn set(&mut self, i: usize, v: Arc<usize>) {
        let t = Arc::make_mut(self);
        if i == t.len() {
            t.push_back(v);
        } else {
            t[i] = v;
        }
    }
    fn get(&self, i: usize) -> Option<&Arc<usize>> {
        self.as_ref().get(i)
    }
    fn sum(&self) -> usize {
        self.iter().map(|v| **v).sum()
    }
}
impl Table for std::collections::BTreeMap<usize, Arc<usize>> {
    const NAME: &'static str = "btree";
    fn set(&mut self, i: usize, v: Arc<usize>) {
        self.insert(i, v);
    }
    fn get(&self, i: usize) -> Option<&Arc<usize>> {
        self.get(&i)
    }
    fn sum(&self) -> usize {
        self.values().map(|v| **v).sum()
    }
}
impl Table for imbl::OrdMap<usize, Arc<usize>> {
    const NAME: &'static str = "imbl-ord";
    fn set(&mut self, i: usize, v: Arc<usize>) {
        self.insert(i, v);
    }
    fn get(&self, i: usize) -> Option<&Arc<usize>> {
        self.get(&i)
    }
    fn sum(&self) -> usize {
        self.values().map(|v| **v).sum()
    }
}

#[test]
#[ignore = "isolated table cost; run explicitly in the profiling profile"]
fn slot_costs() {
    use std::hint::black_box;
    use std::time::Instant;
    fn measure<T: Table>(n: usize, sparse: bool) {
        let key = |i: usize| if sparse { 256 * (i / 8) + i % 8 } else { i };
        let mut table = T::default();
        for i in 0..n {
            table.set(key(i), Arc::new(i));
        }
        let mut samples = [Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new()];
        let expected = (n - 1) * n / 2;
        for round in 0..31 {
            let start = Instant::now();
            let snap = black_box(table.clone());
            samples[0].push(start.elapsed().as_nanos());
            let id = (round * 17) % n;
            let replacement = Arc::new(id + n);
            let original = Arc::clone(snap.get(key(id)).unwrap());
            let start = Instant::now();
            table.set(key(id), replacement);
            samples[1].push(start.elapsed().as_nanos());
            assert_eq!(**snap.get(key(id)).unwrap(), id);
            assert_eq!(**table.get(key(id)).unwrap(), id + n);
            let start = Instant::now();
            let mut sum = 0;
            for i in 0..n {
                sum += **snap.get(black_box(key((i * 97 + round) % n))).unwrap();
            }
            samples[2].push(start.elapsed().as_nanos());
            assert_eq!(sum, expected);
            let start = Instant::now();
            let mut hits = 0;
            for i in 0..n {
                let id = (i * 97 + round) % n;
                hits += usize::from(
                    snap.get(black_box(if sparse { key(id) + 8 } else { n + id }))
                        .is_some(),
                );
            }
            samples[3].push(start.elapsed().as_nanos());
            assert_eq!(hits, 0);
            let start = Instant::now();
            let sum = black_box(&snap).sum();
            samples[4].push(start.elapsed().as_nanos());
            assert_eq!(sum, expected);
            drop(snap);
            table.set(key(id), original);
        }
        let med = samples.map(|mut s| {
            s.sort_unstable();
            s[s.len() / 2] as f64
        });
        println!(
            "table={} sparse={sparse} n={n} capture_ns={} first_write_ns={} hit_ns={:.2} miss_ns={:.2} iter_ns={:.2}",
            T::NAME,
            med[0],
            med[1],
            med[2] / n as f64,
            med[3] / n as f64,
            med[4] / n as f64
        );
    }
    for n in [128, 4096, 32768] {
        measure::<Vec<Arc<usize>>>(n, false);
        measure::<Arc<imbl::Vector<Arc<usize>>>>(n, false);
        measure::<PagedSlots<Arc<usize>>>(n, false);
        measure::<std::collections::BTreeMap<usize, Arc<usize>>>(n, true);
        measure::<imbl::OrdMap<usize, Arc<usize>>>(n, true);
        measure::<PagedSlots<Arc<usize>>>(n, true);
    }
}
