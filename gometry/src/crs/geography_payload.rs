//! Effective CRS frames for coordinate-only geographic source protocols.
//!
//! PostGIS geography treats payload longitude and latitude as degrees even
//! when the catalog CRS declares another angular unit. Derive an unregistered
//! effective CRS for those payloads while retaining the catalog definition.

use serde_json::Value;

use super::frame::Crs;
use super::{CrsError, info, to_projjson};
use crate::error::Result;

/// Resolve PostGIS geography's degree-coordinate payload frame for one source CRS.
///
/// Datum, prime meridian, binding and vertical axes remain owned by the source
/// CRS. Only its horizontal angular axes change units; an authority identifier
/// is removed when that change means it no longer names the resulting frame.
pub(crate) fn postgis_geography_payload_crs(source: &str) -> Result<Crs> {
    let source_info = info(source)?;
    if source_info.geographic_frame().is_none() {
        return Err(CrsError::message(
            "PostGIS geography requires a geographic CRS payload frame",
        ));
    }
    if source_info.is_compound() {
        return Err(CrsError::message(
            "PostGIS geography does not accept compound, projected, or geocentric CRS payloads",
        ));
    }
    let mut definition: Value = serde_json::from_str(&to_projjson(source)?)
        .map_err(|error| CrsError::message(format!("invalid CRS PROJJSON: {error}")))?;
    if is_degree_definition(&definition) {
        return Ok(source.into());
    }
    if source_geographic_object(&definition).is_none() {
        return Err(CrsError::message(
            "PostGIS geography requires an unambiguous geographic payload CRS",
        ));
    }
    let mut changed = false;
    if !set_geographic_payload_axes(&mut definition, &mut changed) || !changed {
        return Err(CrsError::message(
            "PostGIS geography could not derive degree axes from the source CRS",
        ));
    }
    serde_json::to_string(&definition)
        .map(Into::into)
        .map_err(|error| CrsError::message(format!("cannot encode geography payload CRS: {error}")))
}

/// Whether a complete CRS already describes the degree-based geography payload.
pub(crate) fn is_degree_geography_payload_crs(source: &str) -> Result<bool> {
    let source_info = info(source)?;
    if source_info.geographic_frame().is_none() || source_info.is_compound() {
        return Ok(false);
    }
    let definition: Value = serde_json::from_str(&to_projjson(source)?)
        .map_err(|error| CrsError::message(format!("invalid CRS PROJJSON: {error}")))?;
    Ok(is_degree_definition(&definition))
}

fn is_horizontal_angular_axis(direction: Option<&str>) -> bool {
    direction.is_some_and(|direction| matches!(direction, "east" | "west" | "north" | "south"))
}

fn source_geographic_object(value: &Value) -> Option<&serde_json::Map<String, Value>> {
    let object = value.as_object()?;
    match object.get("type").and_then(Value::as_str) {
        Some("GeographicCRS") => Some(object),
        Some("BoundCRS") => source_geographic_object(object.get("source_crs")?),
        _ => None,
    }
}

fn geographic_axes(value: &Value) -> Option<&Vec<Value>> {
    source_geographic_object(value)?
        .get("coordinate_system")?
        .get("axis")?
        .as_array()
}

fn is_degree_definition(value: &Value) -> bool {
    let Some(axes) = geographic_axes(value) else {
        return false;
    };
    let horizontal_count = axes
        .iter()
        .filter(|axis| is_horizontal_angular_axis(axis.get("direction").and_then(Value::as_str)))
        .count();
    horizontal_count == 2
        && axes
            .iter()
            .filter(|axis| {
                is_horizontal_angular_axis(axis.get("direction").and_then(Value::as_str))
            })
            .all(|axis| axis.get("unit").is_some_and(is_degree_unit))
}

/// PROJJSON encodes angular units as named strings or explicit SI factors.
fn is_degree_unit(unit: &Value) -> bool {
    unit.as_str() == Some("degree")
        || unit
            .get("conversion_factor")
            .and_then(Value::as_f64)
            .is_some_and(|factor| factor.to_bits() == (std::f64::consts::PI / 180.0).to_bits())
}

fn set_geographic_payload_axes(definition: &mut Value, changed: &mut bool) -> bool {
    let Some(object) = definition.as_object_mut() else {
        return false;
    };
    match object.get("type").and_then(Value::as_str) {
        Some("BoundCRS") => {
            object.remove("id");
            object.remove("ids");
            let Some(source) = object.get_mut("source_crs") else {
                return false;
            };
            if !set_geographic_payload_axes(source, changed) {
                return false;
            }
            if *changed && let Some(name) = object.get("name").and_then(Value::as_str) {
                object.insert(
                    "name".into(),
                    Value::String(format!("{name} (degree coordinates)")),
                );
            }
            true
        },
        Some("GeographicCRS") => set_geographic_axes(object, changed),
        _ => false,
    }
}

fn set_geographic_axes(object: &mut serde_json::Map<String, Value>, changed: &mut bool) -> bool {
    let Some(coordinate_system) = object
        .get_mut("coordinate_system")
        .and_then(Value::as_object_mut)
    else {
        return false;
    };
    let Some(axes) = coordinate_system
        .get_mut("axis")
        .and_then(Value::as_array_mut)
    else {
        return false;
    };
    let mut horizontal = 0_usize;
    for axis in axes {
        let Some(axis_object) = axis.as_object_mut() else {
            return false;
        };
        if !axis_object
            .get("direction")
            .and_then(Value::as_str)
            .is_some_and(|direction| is_horizontal_angular_axis(Some(direction)))
        {
            continue;
        }
        horizontal = horizontal.wrapping_add(1); // bounded by the admitted axis array
        let already_degrees = axis_object.get("unit").is_some_and(is_degree_unit);
        if !already_degrees {
            axis_object.insert("unit".into(), Value::String("degree".into()));
            axis_object.remove("id");
            axis_object.remove("ids");
            *changed = true;
        }
    }
    if horizontal != 2 {
        return false;
    }
    if *changed {
        coordinate_system.remove("id");
        coordinate_system.remove("ids");
        object.remove("id");
        object.remove("ids");
        if let Some(name) = object.get("name").and_then(Value::as_str) {
            object.insert(
                "name".into(),
                Value::String(format!("{name} (degree coordinates)")),
            );
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bound_payload_only_rewrites_source_horizontal_axes() {
        use serde_json::json;

        let mut definition = json!({
            "type": "BoundCRS", "name": "bound", "id": {"code": 10},
            "source_crs": {
                "type": "GeographicCRS", "name": "source", "id": {"code": 20},
                "datum": {"name": "retained"},
                "coordinate_system": {"id": {"code": 30}, "axis": [
                    {"direction": "west", "unit": "grad", "id": {"code": 40}},
                    {"direction": "north", "unit": "degree"},
                    {"direction": "up", "unit": "metre"}
                ]}
            },
            "target_crs": {"type": "GeographicCRS", "id": {"code": 50}}
        });
        let target = definition["target_crs"].clone();
        assert!(!is_degree_definition(&definition));
        let mut changed = false;
        assert!(set_geographic_payload_axes(&mut definition, &mut changed));
        assert!(changed && is_degree_definition(&definition));
        let source = &definition["source_crs"];
        let cs = &source["coordinate_system"];
        assert!(definition.get("id").is_none() && source.get("id").is_none());
        assert!(cs.get("id").is_none());
        assert_eq!(
            cs["axis"][0],
            json!({"direction": "west", "unit": "degree"})
        );
        assert_eq!(cs["axis"][2], json!({"direction": "up", "unit": "metre"}));
        assert_eq!(source["datum"], json!({"name": "retained"}));
        assert_eq!(definition["target_crs"], target);
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "resolves real catalog CRS metadata through native PROJ"
    )]
    fn postgis_geography_derives_degree_axes_without_changing_catalog_crs() {
        let original = info("EPSG:4807").unwrap();
        let effective = postgis_geography_payload_crs("EPSG:4807").unwrap();
        let effective_info = info(&effective).unwrap();

        assert!(
            original
                .axes
                .iter()
                .all(|axis| axis.unit_name.as_deref() == Some("grad"))
        );
        assert!(
            effective_info
                .axes
                .iter()
                .filter(|axis| {
                    axis.direction.as_deref().is_some_and(|direction| {
                        matches!(direction, "east" | "west" | "north" | "south")
                    })
                })
                .all(|axis| axis.unit_name.as_deref() == Some("degree"))
        );
        assert_eq!(effective_info.authority, None);
        let effective_prime = effective_info.prime_meridian.as_ref().unwrap();
        let original_prime = original.prime_meridian.as_ref().unwrap();
        assert_eq!(effective_prime.name, original_prime.name);
        assert_eq!(
            effective_prime.longitude.to_bits(),
            original_prime.longitude.to_bits()
        );
        assert_eq!(effective_prime.unit_name, original_prime.unit_name);
        assert_eq!(
            effective_prime.unit_conversion_factor.to_bits(),
            original_prime.unit_conversion_factor.to_bits()
        );
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "resolves real catalog CRS metadata through native PROJ"
    )]
    fn postgis_geography_keeps_an_existing_degree_crs_identity() {
        assert_eq!(
            postgis_geography_payload_crs("EPSG:4326").unwrap(),
            Crs::from("EPSG:4326")
        );
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "resolves real catalog CRS metadata through native PROJ"
    )]
    fn postgis_geography_rejects_non_geographic_payload_frames() {
        assert!(
            postgis_geography_payload_crs("EPSG:3857")
                .unwrap_err()
                .to_string()
                .contains("requires a geographic CRS")
        );
    }
}
