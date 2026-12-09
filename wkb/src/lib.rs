//! Framing shared by WKB readers and writers. A header describes the wire, not
//! whether a shape, dimensional encoding or spatial reference is valid for a consumer.

const Z: u32 = 0x8000_0000;
const M: u32 = 0x4000_0000;
const SRID: u32 = 0x2000_0000;
const ISO_STEP: u32 = 1000;
/// Size of the byte-order marker and type word, before any embedded SRID.
pub const PREFIX_LEN: usize = 1 + size_of::<u32>();
/// Total header length when the SRID flag is set.
pub const WITH_SRID_LEN: usize = PREFIX_LEN + size_of::<u32>();

macro_rules! geometry_codes {
    (@name $kind:ident) => { stringify!($kind) };
    (@name $kind:ident $name:literal) => { $name };
    ($($kind:ident = $id:literal $(=> $name:literal)?),+ $(,)?) => {
        /// Registered geometry type, including the abstract Curve and Surface codes.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        #[repr(u32)]
        pub enum Kind { $($kind = $id),+ }
        impl Kind {
            /// Look up a base type after removing dimensional encoding and flags.
            pub const fn from_code(code: u32) -> Option<Self> { match code { $($id => Some(Self::$kind),)+ _ => None } }
            /// Canonical geometry name as used by PostGIS.
            pub const fn name(self) -> &'static str { match self { $(Self::$kind => geometry_codes!(@name $kind $($name)?)),+ } }
        }
    }
}
/// Wire framing layout immediately following a geometry header.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BodyLayout {
    /// Single coordinate tuple.
    Point,
    /// Point count word followed by that many coordinate tuples.
    PointRun,
    /// Ring count word followed by ring point-runs.
    RingList,
    /// Child count word followed by nested WKB geometry records.
    Collection,
    /// Abstract OGC type code without a concrete wire body.
    Abstract,
}

impl Kind {
    /// Structural wire framing after the header, independent of coordinate semantics.
    pub const fn body_layout(self) -> BodyLayout {
        match self {
            Self::Point => BodyLayout::Point,
            Self::LineString | Self::CircularString => BodyLayout::PointRun,
            Self::Polygon | Self::Triangle => BodyLayout::RingList,
            Self::Curve | Self::Surface => BodyLayout::Abstract,
            Self::MultiPoint
            | Self::MultiLineString
            | Self::MultiPolygon
            | Self::GeometryCollection
            | Self::CompoundCurve
            | Self::CurvePolygon
            | Self::MultiCurve
            | Self::MultiSurface
            | Self::PolyhedralSurface
            | Self::Tin => BodyLayout::Collection,
        }
    }

    /// Whether `child` is an admissible wire member kind inside `self`.
    pub const fn allows_child(self, child: Self) -> bool {
        match self {
            Self::MultiPoint => matches!(child, Self::Point),
            Self::MultiLineString => matches!(child, Self::LineString),
            Self::MultiPolygon | Self::PolyhedralSurface => matches!(child, Self::Polygon),
            Self::GeometryCollection => !matches!(child, Self::Curve | Self::Surface),
            Self::CompoundCurve => matches!(child, Self::LineString | Self::CircularString),
            Self::CurvePolygon | Self::MultiCurve => matches!(
                child,
                Self::LineString | Self::CircularString | Self::CompoundCurve
            ),
            Self::MultiSurface => matches!(child, Self::Polygon | Self::CurvePolygon),
            Self::Tin => matches!(child, Self::Triangle),
            Self::Point
            | Self::LineString
            | Self::Polygon
            | Self::CircularString
            | Self::Curve
            | Self::Surface
            | Self::Triangle => false,
        }
    }
}

geometry_codes! {
    Point = 1,
    LineString = 2,
    Polygon = 3,
    MultiPoint = 4,
    MultiLineString = 5,
    MultiPolygon = 6,
    GeometryCollection = 7,
    CircularString = 8,
    CompoundCurve = 9,
    CurvePolygon = 10,
    MultiCurve = 11,
    MultiSurface = 12,
    Curve = 13,
    Surface = 14,
    PolyhedralSurface = 15,
    Tin = 16 => "TIN",
    Triangle = 17,
}

/// Order of all words in one geometry; nested geometries declare their own order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ByteOrder {
    BigEndian = 0,
    LittleEndian = 1,
}
impl ByteOrder {
    /// Read an unsigned word, advancing only on success.
    pub const fn read_u32(self, input: &mut &[u8]) -> Option<u32> {
        let Some((bytes, rest)) = input.split_first_chunk() else {
            return None;
        };
        *input = rest;
        Some(match self {
            Self::BigEndian => u32::from_be_bytes(*bytes),
            Self::LittleEndian => u32::from_le_bytes(*bytes),
        })
    }
    const fn bytes(self, word: u32) -> [u8; 4] {
        match self {
            Self::BigEndian => word.to_be_bytes(),
            Self::LittleEndian => word.to_le_bytes(),
        }
    }
}

/// Raw type word, retained so forwarding or stamping an SRID need not normalize the input.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TypeWord(u32);
impl TypeWord {
    /// Construct a type using ISO dimension offsets or EWKB flags, without an SRID.
    pub const fn new(kind: Kind, z: bool, m: bool, extended: bool) -> Self {
        let axes = (z as u32) | ((m as u32) << 1);
        Self(if extended {
            (kind as u32) | (if z { Z } else { 0 }) | (if m { M } else { 0 })
        } else {
            (kind as u32).wrapping_add(axes.wrapping_mul(ISO_STEP))
        })
    }
    pub const fn raw(self) -> u32 {
        self.0
    }
    const fn unflagged(self) -> u32 {
        self.0 & !(Z | M | SRID)
    }
    const fn iso_axes(self) -> u32 {
        let axes = self.unflagged() / ISO_STEP;
        if axes > 3 { 3 } else { axes }
    }
    /// After removing the largest defined ISO offset, keep unknown codes distinct.
    pub const fn base(self) -> u32 {
        self.unflagged()
            .wrapping_sub(self.iso_axes().wrapping_mul(ISO_STEP))
    }
    pub const fn has_z(self) -> bool {
        self.0 & Z != 0 || self.iso_axes() & 1 != 0
    }
    pub const fn has_m(self) -> bool {
        self.0 & M != 0 || self.iso_axes() & 2 != 0
    }
    /// Both conventions occur in the same word. Callers decide whether to admit it.
    pub const fn mixed_dimensions(self) -> bool {
        self.0 & (Z | M) != 0 && self.iso_axes() != 0
    }
    /// The high bits or ISO offset do not fit either wire convention.
    pub const fn unknown_flags(self) -> bool {
        self.unflagged() >= 4 * ISO_STEP
    }
    /// Set or clear only the embedded-SRID flag, preserving every other bit.
    pub const fn with_srid(self, present: bool) -> Self {
        Self(if present {
            self.0 | SRID
        } else {
            self.0 & !SRID
        })
    }
    pub const fn has_srid(self) -> bool {
        self.0 & SRID != 0
    }
}

/// Header framing failure. The input cursor stays at the first unread word.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeaderError {
    MissingOrder,
    InvalidOrder,
    TruncatedWord,
}
/// Stack-allocated encoded WKB/EWKB header ready for single-copy serialization.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EncodedHeader {
    bytes: [u8; WITH_SRID_LEN],
    len: u8,
}

impl EncodedHeader {
    pub const fn as_slice(&self) -> &[u8] {
        self.bytes.split_at(self.len as usize).0
    }

    pub const fn len(self) -> usize {
        self.len as usize
    }

    pub const fn is_empty(self) -> bool {
        self.len == 0
    }
}

/// Geometry prefix; validate the type and then consume its optional SRID before the body.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Prefix {
    pub order: ByteOrder,
    pub ty: TypeWord,
}
impl Prefix {
    /// Consume the marker and type. An invalid marker is consumed, a partial word is not.
    pub const fn read(input: &mut &[u8]) -> Result<Self, HeaderError> {
        let Some((&marker, rest)) = input.split_first() else {
            return Err(HeaderError::MissingOrder);
        };
        *input = rest;
        let order = match marker {
            0 => ByteOrder::BigEndian,
            1 => ByteOrder::LittleEndian,
            _ => return Err(HeaderError::InvalidOrder),
        };
        match order.read_u32(input) {
            Some(raw) => Ok(Self {
                order,
                ty: TypeWord(raw),
            }),
            None => Err(HeaderError::TruncatedWord),
        }
    }
    /// Leave absent and explicitly zero SRIDs distinguishable; consume neither body nor padding.
    pub const fn read_srid(self, input: &mut &[u8]) -> Result<Option<u32>, HeaderError> {
        if !self.ty.has_srid() {
            return Ok(None);
        }
        match self.order.read_u32(input) {
            Some(id) => Ok(Some(id)),
            None => Err(HeaderError::TruncatedWord),
        }
    }
    /// Encode a complete header in its original order and dimension encoding on the stack.
    pub const fn encode(self, srid: Option<u32>) -> EncodedHeader {
        let [t0, t1, t2, t3] = self.order.bytes(self.ty.with_srid(srid.is_some()).raw());
        let (s0, s1, s2, s3, len) = match srid {
            Some(id) => {
                let [s0, s1, s2, s3] = self.order.bytes(id);
                (s0, s1, s2, s3, WITH_SRID_LEN as u8)
            },
            None => (0, 0, 0, 0, PREFIX_LEN as u8),
        };
        EncodedHeader {
            bytes: [self.order as u8, t0, t1, t2, t3, s0, s1, s2, s3],
            len,
        }
    }
    /// Append a complete header in its original order and dimension encoding, using the supplied SRID.
    pub fn write(self, out: &mut Vec<u8>, srid: Option<u32>) {
        out.extend_from_slice(self.encode(srid).as_slice());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn big_endian_mixed_dimensions_survive_srid_rewrite() {
        let mut input: &[u8] = &[0, 0xC0, 0, 3, 0xE9, 0xFF];
        let p = Prefix::read(&mut input).unwrap();
        assert_eq!(p.ty.base(), Kind::Point as u32);
        assert!(p.ty.mixed_dimensions() && p.ty.has_z() && p.ty.has_m());
        assert_eq!(p.read_srid(&mut input), Ok(None));
        assert_eq!(input, &[0xFF]);
        let encoded = p.encode(Some(4326));
        assert_eq!(encoded.len(), WITH_SRID_LEN);
        assert_eq!(encoded.as_slice(), [0, 0xE0, 0, 3, 0xE9, 0, 0, 0x10, 0xE6]);
        let mut output = Vec::new();
        p.write(&mut output, Some(4326));
        assert_eq!(output, [0, 0xE0, 0, 3, 0xE9, 0, 0, 0x10, 0xE6]);
    }
    #[test]
    fn failed_header_leaves_partial_word_unconsumed() {
        let mut input: &[u8] = &[1, 1, 0, 0, 0x20, 17];
        let p = Prefix::read(&mut input).unwrap();
        assert_eq!(p.read_srid(&mut input), Err(HeaderError::TruncatedWord));
        assert_eq!(input, &[17]);
        assert_eq!(Prefix::read(&mut input), Err(HeaderError::InvalidOrder));
        assert_eq!(Prefix::read(&mut input), Err(HeaderError::MissingOrder));
    }
    #[test]
    fn body_layout_and_child_rules_cover_concrete_and_abstract_kinds() {
        assert_eq!(Kind::Point.body_layout(), BodyLayout::Point);
        assert_eq!(Kind::CircularString.body_layout(), BodyLayout::PointRun);
        assert_eq!(Kind::Triangle.body_layout(), BodyLayout::RingList);
        assert_eq!(Kind::Curve.body_layout(), BodyLayout::Abstract);
        assert_eq!(Kind::MultiPolygon.body_layout(), BodyLayout::Collection);
        assert!(Kind::MultiPolygon.allows_child(Kind::Polygon));
        assert!(!Kind::MultiPolygon.allows_child(Kind::Point));
        assert!(Kind::GeometryCollection.allows_child(Kind::Point));
        assert!(!Kind::GeometryCollection.allows_child(Kind::Surface));
    }
}
