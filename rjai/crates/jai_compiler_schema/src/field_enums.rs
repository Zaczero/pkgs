use crate::{EnumDef, JaiType, Schema};

/// Project an inline enum from the field that owns its Jai type.
pub(crate) fn field_enum(schema: &Schema, record_name: &str, field_name: &str) -> EnumDef {
    let record = schema
        .records
        .iter()
        .find(|record| record.name == record_name)
        .unwrap_or_else(|| panic!("canonical {record_name} record"));
    let field = record
        .fields
        .iter()
        .find(|field| field.name == field_name)
        .unwrap_or_else(|| panic!("canonical {record_name}.{field_name} field"));
    let JaiType::InlineEnum {
        backing,
        flags,
        values,
        specified,
    } = &field.jai
    else {
        panic!("{record_name}.{field_name} is not an inline enum");
    };
    assert!(
        !flags,
        "{record_name}.{field_name} is not an enum_flags field"
    );
    assert!(
        *specified && values.iter().all(|value| value.discriminant.is_some()),
        "{record_name}.{field_name} requires explicit specified values"
    );
    EnumDef {
        name: format!("{record_name}.{field_name}"),
        owner: None,
        backing: Some((**backing).clone()),
        values: values.clone(),
        flags: false,
        preload: false,
    }
}
