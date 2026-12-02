# Gometry's GeographicLib Rust source

Base: `georust/geographiclib-rs` v0.2.7 (`e25e5b99b9450f4595d27ae5bbe2d9e037d1ceab`), crates.io archive SHA-256 `c5a7f08910fd98737a6eda7568e7c5e645093e073328eeef49758cfe8b0489c7`. The upstream MIT `LICENSE` is retained unchanged.

The inverse solver reconciles the ordered reduced latitudes before deriving the terminal azimuth. Independent normalization can reverse their order even for two adjacent representable input latitudes on a prolate ellipsoid. Exact reflected latitudes share one normalization. The square primitive uses one multiplication, including at the inverse-start cusp where a squared unit component must remain one. No flattening-specific fallback or tolerance changes the selected geodesic. Remove the local delta when the released solver preserves these invariants and passes Gometry's route cases.
