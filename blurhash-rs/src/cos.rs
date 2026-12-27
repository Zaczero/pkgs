//! Admitted cosine-axis construction and thread-local reuse for image transforms.

use std::cell::RefCell;
use std::f32::consts::PI;
use std::rc::Rc;

use crate::color::{LANES, V4};

const MAX_CACHE_BYTES: usize = 4 * 1024 * 1024;
const MAX_ENTRY_BYTES: usize = 1024 * 1024;

type CacheKey = (usize, usize);

type SharedAxis<T> = Rc<Vec<T>>;

struct CosAxisCache<T> {
    entries: Vec<(CacheKey, SharedAxis<T>)>,
    total_bytes: usize,
}

pub(crate) fn dimensions_fit(
    width: usize,
    height: usize,
    x_components: usize,
    y_components: usize,
) -> bool {
    allocation_fits::<f32>(height, y_components)
        && allocation_fits::<V4>(width, x_components.div_ceil(LANES))
}

fn allocation_fits<T>(len: usize, components: usize) -> bool {
    len.checked_mul(components)
        .and_then(|elements| elements.checked_mul(size_of::<T>()))
        .is_some_and(|bytes| isize::try_from(bytes).is_ok())
}

pub(crate) fn precompute_cos_axis(len: usize, components: usize) -> Vec<f32> {
    let len_f = len as f32;
    let elements = len
        .checked_mul(components)
        .expect("cosine axis storage was admitted");
    let mut out = Vec::with_capacity(elements);
    for p in 0..len {
        let p_f = p as f32;
        for c in 0..components {
            out.push((PI * p_f * (c as f32) / len_f).cos());
        }
    }
    out
}

thread_local! {
    // Small caches: typical callers only ever use a handful of image sizes and
    // component counts. A linear scan over a tiny Vec has better locality than
    // a HashMap and avoids hashing overhead.
    static COS_AXIS_CACHE: RefCell<CosAxisCache<f32>> = const {
        RefCell::new(CosAxisCache {
            entries: Vec::new(),
            total_bytes: 0,
        })
    };
    static COS_AXIS_SIMD_CACHE: RefCell<CosAxisCache<V4>> = const {
        RefCell::new(CosAxisCache {
            entries: Vec::new(),
            total_bytes: 0,
        })
    };
}

fn cached<T>(
    cache: &RefCell<CosAxisCache<T>>,
    key: CacheKey,
    build: impl FnOnce() -> Vec<T>,
) -> SharedAxis<T> {
    let mut cache = cache.borrow_mut();
    if let Some(hit) = cache
        .entries
        .iter()
        .find_map(|(k, v)| (*k == key).then(|| Rc::clone(v)))
    {
        return hit;
    }

    let vec = build();
    let entry_bytes = vec.len().saturating_mul(size_of::<T>());
    let rc = Rc::new(vec);
    if entry_bytes <= MAX_ENTRY_BYTES {
        if cache.total_bytes.saturating_add(entry_bytes) > MAX_CACHE_BYTES {
            cache.entries.clear();
            cache.total_bytes = 0;
        }
        cache.total_bytes = cache.total_bytes.saturating_add(entry_bytes);
        cache.entries.push((key, Rc::clone(&rc)));
    }
    rc
}

pub(crate) fn cos_axis_cached(len: usize, components: usize) -> SharedAxis<f32> {
    COS_AXIS_CACHE.with(|cache| {
        cached(cache, (len, components), || {
            precompute_cos_axis(len, components)
        })
    })
}

pub(crate) fn cos_axis_simd_cached(len: usize, components: usize) -> SharedAxis<V4> {
    COS_AXIS_SIMD_CACHE.with(|cache| {
        cached(cache, (len, components), || {
            let blocks = components.div_ceil(LANES);
            let len_f = len as f32;

            let mut out = Vec::with_capacity(
                len.checked_mul(blocks)
                    .expect("cosine vector storage was admitted"),
            );
            for p in 0..len {
                let p_f = p as f32;
                for start in (0..components).step_by(LANES) {
                    let mut v = [0.0_f32; LANES];
                    for (c, slot) in (start..components).zip(&mut v) {
                        let cosine = (PI * p_f * (c as f32) / len_f).cos();
                        *slot = cosine;
                    }
                    out.push(V4::from_array(v));
                }
            }

            out
        })
    })
}
