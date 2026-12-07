//! Validation logic for matching keys to valid context

mod map;
pub use map::*;
mod set;
pub use set::*;

use crate::ro_crate::constraints::{Id, License};
use serde::{Deserialize, Serialize};
use thiserror::Error;
pub(crate) const ROCRATE_SCHEMA_1_1: &str = include_str!("../resources/ro_crate_1_1.jsonld");
pub(crate) const ROCRATE_SCHEMA_1_2: &str = include_str!("../resources/ro_crate_1_2.jsonld");
pub(crate) const ROCRATE_SCHEMA_1_3: &str = include_str!("../resources/ro_crate_1_3.jsonld");

/// Represents the JSON-LD context of the RO-Crate schema.
///
/// This struct models the context information required for interpreting the JSON-LD encoded
/// RO-Crate metadata. It includes identifiers, names, version information, URLs, schema versions,
/// basis of the schema, licensing information, and the specific context definitions as a map.
#[derive(Serialize, Deserialize, Debug)]
pub struct RoCrateJSONLDContext {
    #[serde(rename = "@id")]
    pub id: String,
    pub name: Vec<String>,
    pub version: String,
    pub url: Id,
    #[serde(rename = "schemaVersion")]
    pub schema_version: Id,
    #[serde(rename = "isBasedOn")]
    pub is_based_on: Id,
    pub license: License,
    #[serde(rename = "@context")]
    pub context: Map<String, String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RoCrateSchemaVersion {
    V1_1,
    V1_2,
    V1_3,
}

/// Loads in RO-Crate schema for validation.
///
/// This function fetches the JSON-LD context defining the RO-Crate schema, attempting to parse it
/// into an `RoCrateJSONLDContext` struct. It is a synchronous operation and may block the thread
/// during the request and subsequent parsing.
pub fn load_rocrate_schema(
    version: RoCrateSchemaVersion,
) -> Result<RoCrateJSONLDContext, SchemaLoadError> {
    match version {
        RoCrateSchemaVersion::V1_1 => load_rocrate_schema_from_str(ROCRATE_SCHEMA_1_1),
        RoCrateSchemaVersion::V1_2 => load_rocrate_schema_from_str(ROCRATE_SCHEMA_1_2),
        RoCrateSchemaVersion::V1_3 => load_rocrate_schema_from_str(ROCRATE_SCHEMA_1_3),
    }
}

pub fn load_rocrate_schema_from_str(
    json_str: &str,
) -> Result<RoCrateJSONLDContext, SchemaLoadError> {
    let context =
        serde_json::from_str(json_str).map_err(|e| SchemaLoadError::ParseError(e.to_string()))?;
    Ok(context)
}

#[derive(Error, Debug)]
pub enum SchemaLoadError {
    #[error("Failed to parse JSON-LD schema: {0}")]
    ParseError(String),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_load_rocrate_schema_from_str() {
        let mock_json = r#"
        {
            "@id": "https://w3id.org/ro/crate/1.1/context",
            "name": ["RO-Crate JSON-LD Context"],
            "version": "1.1.3",
            "url": {"@id": "https://w3id.org/ro/crate/1.1"},
            "schemaVersion": {"@id": "http://schema.org/version/10.0/"},
            "isBasedOn": [{"@id": "http://schema.org/version/10.0/"}],
            "license": {"@id": "https://creativecommons.org/publicdomain/zero/1.0/"},
            "@context": {
                "3DModel": "http://schema.org/3DModel",
                "APIReference": "http://schema.org/APIReference"
            }
        }
        "#;

        let result = load_rocrate_schema_from_str(mock_json);
        assert!(result.is_ok());

        let context = result.unwrap();
        assert_eq!(context.version, "1.1.3");
        assert!(context.context.contains_key("3DModel"));
    }

    #[test]
    fn test_load_rocrate_schema_1_3() {
        let context = load_rocrate_schema(RoCrateSchemaVersion::V1_3).unwrap();

        assert_eq!(context.id, "https://w3id.org/ro/crate/1.3/context");
        assert_eq!(context.version, "1.3.0");
        assert_eq!(
            context.schema_version,
            Id::Id("https://schema.org/docs/releases.html#v30.0".to_string())
        );
        assert_eq!(
            context.context.get("ComputationalWorkflow").unwrap(),
            "https://bioschemas.org/terms/ComputationalWorkflow"
        );
        assert_eq!(
            context.context.get("FormalParameter").unwrap(),
            "https://bioschemas.org/terms/FormalParameter"
        );
        assert_eq!(
            context.context.get("input").unwrap(),
            "https://bioschemas.org/terms/input"
        );
        assert_eq!(
            context.context.get("output").unwrap(),
            "https://bioschemas.org/terms/output"
        );
        assert!(context.context.contains_key("pronouns"));
    }
}
