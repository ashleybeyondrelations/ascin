//! Supported registration schema vocabulary. Reject unsupported constraints at registration.
use crate::store::Result;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct Schema {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    properties: BTreeMap<String, Schema>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    required: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    additional_properties: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    items: Option<Box<Schema>>,
}

impl Schema {
    pub fn check(&self) -> Result<()> {
        match self.kind.as_str() {
            "object"
                if self.items.is_none()
                    && self
                        .required
                        .iter()
                        .all(|s| self.properties.contains_key(s)) =>
            {
                for field in self.properties.values() {
                    field.check()?
                }
            }
            "array"
                if self.properties.is_empty()
                    && self.required.is_empty()
                    && self.additional_properties.is_none() =>
            {
                self.items
                    .as_ref()
                    .ok_or("array schema needs items")?
                    .check()?;
            }
            "string" | "integer" | "number" | "boolean" | "null"
                if self.properties.is_empty()
                    && self.required.is_empty()
                    && self.items.is_none()
                    && self.additional_properties.is_none() =>
            {
                ()
            }
            _ => return Err("unsupported or inconsistent field schema".into()),
        }
        Ok(())
    }

    pub fn validate(&self, value: &Value) -> Result<()> {
        match self.kind.as_str() {
            "object" => {
                let fields = value.as_object().ok_or("expected object")?;
                for key in &self.required {
                    if !fields.contains_key(key) {
                        return Err(format!("missing required field {key}").into());
                    }
                }
                for (key, v) in fields {
                    match self.properties.get(key) {
                        Some(field) => field.validate(v).map_err(|e| format!("{key}: {e}"))?,
                        None if self.additional_properties == Some(false) => {
                            return Err(format!("unknown field {key}").into())
                        }
                        None => (),
                    }
                }
            }
            "array" => {
                for v in value.as_array().ok_or("expected array")? {
                    self.items.as_ref().ok_or("missing items")?.validate(v)?
                }
            }
            "string" if value.is_string() => (),
            "integer" if value.is_i64() || value.is_u64() => (),
            "number" if value.is_number() => (),
            "boolean" if value.is_boolean() => (),
            "null" if value.is_null() => (),
            _ => return Err(format!("expected {}", self.kind).into()),
        }
        Ok(())
    }
}
