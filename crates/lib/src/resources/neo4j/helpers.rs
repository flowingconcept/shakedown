//! Neo4j typed helpers — [`Neo4jHelpers`] for the scenario binding (`neo4j` feature).
//!
//! Community bindings share the `neo4j` database and isolate graph data with
//! [`crate::resources::Neo4jBindings::namespace`]. Enterprise bindings use a per-scenario database.

use neo4rs::{
    query, BoltBoolean, BoltFloat, BoltInteger, BoltNull, BoltString, BoltType, ConfigBuilder,
    Graph, Row,
};

use crate::error::named_binding::not_provisioned_named_binding;
use crate::error::{AssertionError, InfrastructureError, ScenarioError, ShakedownError};
use crate::helper_prelude::map_backend_error;
use crate::lifecycle::{Context, DEFAULT_RESOURCE_BINDING_NAME};
use crate::resources::neo4j::NEO4J_NAMESPACE_PROPERTY;
use crate::resources::Neo4jBindings;

fn property_match_clause(
    node: &str,
    object: &serde_json::Map<String, serde_json::Value>,
    prefix: &str,
    param_pairs: &mut Vec<(String, serde_json::Value)>,
) -> Result<String, ShakedownError> {
    if object.is_empty() {
        return Ok("true".to_string());
    }
    let mut parts = Vec::new();
    for (index, (key, value)) in object.iter().enumerate() {
        let key_token = sanitize_cypher_token(key.as_str())?;
        let param_name = format!("{prefix}{index}");
        parts.push(format!("{node}.`{key_token}` = ${param_name}"));
        param_pairs.push((param_name, value.clone()));
    }
    Ok(parts.join(" AND "))
}

fn sanitize_cypher_token(token: &str) -> Result<String, ShakedownError> {
    if token.is_empty()
        || !token
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
    {
        return Err(ShakedownError::Scenario(ScenarioError::Assertion(
            AssertionError::Unspecified {
                detail: format!(
                    "Neo4j helper: label/type/property names must be non-empty ASCII alphanumeric or underscore: {token:?}"
                ),
            },
        )));
    }
    Ok(token.to_string())
}

fn json_value_to_bolt(value: &serde_json::Value) -> Result<BoltType, ShakedownError> {
    match value {
        serde_json::Value::Null => Ok(BoltType::Null(BoltNull)),
        serde_json::Value::Bool(boolean) => Ok(BoltType::Boolean(BoltBoolean::new(*boolean))),
        serde_json::Value::Number(number) => {
            if let Some(integer) = number.as_i64() {
                Ok(BoltType::Integer(BoltInteger::new(integer)))
            } else if let Some(float) = number.as_f64() {
                Ok(BoltType::Float(BoltFloat::new(float)))
            } else {
                Err(ShakedownError::Infrastructure(
                    InfrastructureError::Backend(Box::new(std::io::Error::other(
                        "Neo4j helper: numeric parameter out of range",
                    ))),
                ))
            }
        }
        serde_json::Value::String(text) => Ok(BoltType::String(BoltString::from(text.as_str()))),
        serde_json::Value::Array(_) | serde_json::Value::Object(_) => Err(
            ShakedownError::Infrastructure(InfrastructureError::Backend(Box::new(
                std::io::Error::other(
                    "Neo4j helper: nested array/object parameters are not supported in this milestone",
                ),
            ))),
        ),
    }
}

async fn graph_for_bindings(neo4j_bindings: &Neo4jBindings) -> Result<Graph, ShakedownError> {
    let uri = format!(
        "bolt://{}:{}",
        neo4j_bindings.host.as_str(),
        neo4j_bindings.port
    );
    let configuration = ConfigBuilder::default()
        .uri(uri)
        .user(neo4j_bindings.username.as_str())
        .password(neo4j_bindings.password.as_str())
        .db(neo4j_bindings.database.as_str())
        .build()
        .map_err(|error| map_backend_error(std::io::Error::other(error.to_string())))?;
    Graph::connect(configuration)
        .await
        .map_err(map_backend_error)
}

/// Facade for Neo4j Cypher helpers bound to [`Context`] (`neo4j` feature).
pub struct Neo4jHelpers<'ctx> {
    context: &'ctx Context,
    binding_name: String,
}

impl<'ctx> Neo4jHelpers<'ctx> {
    /// Helpers scoped to the [`DEFAULT_RESOURCE_BINDING_NAME`] binding.
    pub fn new(context: &'ctx Context) -> Result<Self, ShakedownError> {
        Self::named(context, DEFAULT_RESOURCE_BINDING_NAME)
    }

    /// Helpers scoped to the binding registered under `name` in [`Context`].
    pub fn named(context: &'ctx Context, name: &str) -> Result<Self, ShakedownError> {
        if context.neo4j_bindings_named(name).is_none() {
            return Err(not_provisioned_named_binding("neo4j bindings", name));
        }
        Ok(Self {
            context,
            binding_name: name.to_string(),
        })
    }

    fn neo4j_bindings(&self) -> Result<&Neo4jBindings, ShakedownError> {
        self.context
            .neo4j_bindings_named(self.binding_name.as_str())
            .ok_or_else(|| {
                not_provisioned_named_binding("neo4j bindings", self.binding_name.as_str())
            })
    }

    /// Answers the Community namespace for this binding, or an empty string on Enterprise.
    pub fn namespace(&self) -> Result<&str, ShakedownError> {
        Ok(self.neo4j_bindings()?.namespace())
    }

    fn bind_query(
        &self,
        query_text: &str,
        parameters: &[(&str, serde_json::Value)],
    ) -> Result<neo4rs::Query, ShakedownError> {
        let neo4j_bindings = self.neo4j_bindings()?;
        let mut built = query(query_text);
        for (name, value) in parameters {
            built = built.param(name, json_value_to_bolt(value)?);
        }
        built = built.param("shakedown_namespace", neo4j_bindings.namespace());
        Ok(built)
    }

    /// Run a write Cypher statement with named parameters (`$key` in Cypher matches `key` here).
    ///
    /// Supported parameter value types: null, bool, integer (i64), float (f64), string.
    /// Arrays and nested objects are not yet supported — pass them as separate parameters or
    /// serialise to a JSON string if the server-side Cypher can parse it.
    ///
    /// On Community, `$shakedown_namespace` is bound to this binding's namespace (replacing a
    /// caller parameter of that name), but the query is sent unchanged. Stamp the property on
    /// nodes and relationships you create, and filter on it in reads, for example
    /// `CREATE (n:Person {name: $name, shakedown_namespace: $shakedown_namespace})`.
    pub async fn execute_cypher(
        &self,
        query_text: &str,
        parameters: &[(&str, serde_json::Value)],
    ) -> Result<(), ShakedownError> {
        let neo4j_bindings = self.neo4j_bindings()?;
        let graph = graph_for_bindings(neo4j_bindings).await?;
        let built = self.bind_query(query_text, parameters)?;
        graph.run(built).await.map_err(map_backend_error)
    }

    /// Run a read Cypher query and collect all rows.
    ///
    /// Supported parameter value types: null, bool, integer (i64), float (f64), string.
    /// Arrays and nested objects are not yet supported — pass them as separate parameters or
    /// serialise to a JSON string if the server-side Cypher can parse it.
    ///
    /// On Community, `$shakedown_namespace` is bound to this binding's namespace (replacing a
    /// caller parameter of that name), but the query is sent unchanged. Stamp the property on
    /// nodes and relationships you create, and filter on it in reads, for example
    /// `CREATE (n:Person {name: $name, shakedown_namespace: $shakedown_namespace})`.
    pub async fn query_cypher(
        &self,
        query_text: &str,
        parameters: &[(&str, serde_json::Value)],
    ) -> Result<Vec<Row>, ShakedownError> {
        let neo4j_bindings = self.neo4j_bindings()?;
        let graph = graph_for_bindings(neo4j_bindings).await?;
        let built = self.bind_query(query_text, parameters)?;
        let mut stream = graph.execute(built).await.map_err(map_backend_error)?;
        let mut rows = Vec::new();
        while let Some(row) = stream.next().await.map_err(map_backend_error)? {
            rows.push(row);
        }
        Ok(rows)
    }

    /// Create a node with `label` and `properties`, stamping the Community namespace.
    ///
    /// On Community, the node receives the `ShakedownGraph` label and `shakedown_namespace` from
    /// this binding. Teardown deletes `ShakedownGraph` nodes first through the namespace index,
    /// then sweeps any remaining stamped relationships and nodes written without the helper
    /// label. On Enterprise the scenario database is the isolation boundary.
    pub async fn create_node(
        &self,
        label: &str,
        properties: serde_json::Value,
    ) -> Result<(), ShakedownError> {
        let label_token = sanitize_cypher_token(label)?;
        let object = properties.as_object().ok_or_else(|| {
            ShakedownError::Scenario(ScenarioError::Assertion(AssertionError::Unspecified {
                detail: "create_node: properties must be a JSON object".to_string(),
            }))
        })?;
        let mut assignments = Vec::new();
        let mut param_pairs: Vec<(String, serde_json::Value)> = Vec::new();
        for (index, (key, value)) in object.iter().enumerate() {
            let key_token = sanitize_cypher_token(key.as_str())?;
            let param_name = format!("p{index}");
            assignments.push(format!("`{key_token}`: ${param_name}"));
            param_pairs.push((param_name, value.clone()));
        }
        if !self.namespace()?.is_empty() {
            assignments.push(format!(
                "`{NEO4J_NAMESPACE_PROPERTY}`: $shakedown_namespace"
            ));
        }
        let labels = if self.namespace()?.is_empty() {
            label_token.clone()
        } else {
            format!("ShakedownGraph:{label_token}")
        };
        let cypher = format!("CREATE (n:{labels} {{ {} }})", assignments.join(", "));
        let param_refs: Vec<(&str, serde_json::Value)> = param_pairs
            .iter()
            .map(|(name, value)| (name.as_str(), value.clone()))
            .collect();
        self.execute_cypher(cypher.as_str(), &param_refs).await
    }

    /// Create a relationship between two nodes that match `from_properties` and `to_properties`.
    ///
    /// On Community both endpoint matches and the new relationship are stamped with this
    /// binding's namespace.
    pub async fn create_relationship(
        &self,
        from_label: &str,
        from_properties: serde_json::Value,
        relationship_type: &str,
        to_label: &str,
        to_properties: serde_json::Value,
        relationship_properties: serde_json::Value,
    ) -> Result<(), ShakedownError> {
        let from_token = sanitize_cypher_token(from_label)?;
        let to_token = sanitize_cypher_token(to_label)?;
        let type_token = sanitize_cypher_token(relationship_type)?;
        let from_object = from_properties.as_object().ok_or_else(|| {
            ShakedownError::Scenario(ScenarioError::Assertion(AssertionError::Unspecified {
                detail: "create_relationship: from_properties must be a JSON object".to_string(),
            }))
        })?;
        let to_object = to_properties.as_object().ok_or_else(|| {
            ShakedownError::Scenario(ScenarioError::Assertion(AssertionError::Unspecified {
                detail: "create_relationship: to_properties must be a JSON object".to_string(),
            }))
        })?;
        let rel_object = relationship_properties.as_object().ok_or_else(|| {
            ShakedownError::Scenario(ScenarioError::Assertion(AssertionError::Unspecified {
                detail: "create_relationship: relationship_properties must be a JSON object"
                    .to_string(),
            }))
        })?;
        let mut param_pairs: Vec<(String, serde_json::Value)> = Vec::new();
        let from_where = property_match_clause("a", from_object, "f", &mut param_pairs)?;
        let to_where = property_match_clause("b", to_object, "t", &mut param_pairs)?;
        let mut rel_assignments = Vec::new();
        for (index, (key, value)) in rel_object.iter().enumerate() {
            let key_token = sanitize_cypher_token(key.as_str())?;
            let param_name = format!("r{index}");
            rel_assignments.push(format!("`{key_token}`: ${param_name}"));
            param_pairs.push((param_name, value.clone()));
        }
        let namespace = self.namespace()?.to_string();
        let namespace_match = if namespace.is_empty() {
            String::new()
        } else {
            format!(" AND a.`{NEO4J_NAMESPACE_PROPERTY}` = $shakedown_namespace AND b.`{NEO4J_NAMESPACE_PROPERTY}` = $shakedown_namespace")
        };
        if !namespace.is_empty() {
            rel_assignments.push(format!(
                "`{NEO4J_NAMESPACE_PROPERTY}`: $shakedown_namespace"
            ));
        }
        let rel_map = if rel_assignments.is_empty() {
            String::new()
        } else {
            format!(" {{ {} }}", rel_assignments.join(", "))
        };
        let cypher = format!(
            "MATCH (a:{from_token}), (b:{to_token}) WHERE {from_where} AND {to_where}{namespace_match} CREATE (a)-[r:`{type_token}`{rel_map}]->(b)"
        );
        let param_refs: Vec<(&str, serde_json::Value)> = param_pairs
            .iter()
            .map(|(name, value)| (name.as_str(), value.clone()))
            .collect();
        self.execute_cypher(cypher.as_str(), &param_refs).await
    }

    /// Assert at least one node with label `label` matches all entries in `properties` (AND).
    pub async fn assert_node_exists(
        &self,
        label: &str,
        properties: serde_json::Value,
    ) -> Result<(), ShakedownError> {
        let label_token = sanitize_cypher_token(label)?;
        let object = properties.as_object().ok_or_else(|| {
            ShakedownError::Scenario(ScenarioError::Assertion(AssertionError::Unspecified {
                detail: "assert_node_exists: properties must be a JSON object".to_string(),
            }))
        })?;
        let mut where_parts = Vec::new();
        let mut param_pairs: Vec<(String, serde_json::Value)> = Vec::new();
        for (index, (key, value)) in object.iter().enumerate() {
            let key_token = sanitize_cypher_token(key.as_str())?;
            let param_name = format!("p{index}");
            where_parts.push(format!("n.`{key_token}` = ${param_name}"));
            param_pairs.push((param_name, value.clone()));
        }
        let namespace = self.namespace()?.to_string();
        if !namespace.is_empty() {
            where_parts.push(format!(
                "n.`{NEO4J_NAMESPACE_PROPERTY}` = $shakedown_namespace"
            ));
        }
        let where_clause = if where_parts.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", where_parts.join(" AND "))
        };
        let cypher = format!("MATCH (n:{label_token}){where_clause} RETURN n LIMIT 1");
        let param_refs: Vec<(&str, serde_json::Value)> = param_pairs
            .iter()
            .map(|(name, value)| (name.as_str(), value.clone()))
            .collect();
        let rows = self.query_cypher(cypher.as_str(), &param_refs).await?;
        if rows.is_empty() {
            return Err(ShakedownError::Scenario(ScenarioError::Assertion(
                AssertionError::Unspecified {
                    detail: "assert_node_exists: no matching node".to_string(),
                },
            )));
        }
        Ok(())
    }

    /// Assert at least one relationship with type `relationship_type` matches all `properties` on `r` (AND).
    pub async fn assert_relationship_exists(
        &self,
        relationship_type: &str,
        properties: serde_json::Value,
    ) -> Result<(), ShakedownError> {
        let type_token = sanitize_cypher_token(relationship_type)?;
        let object = properties.as_object().ok_or_else(|| {
            ShakedownError::Scenario(ScenarioError::Assertion(AssertionError::Unspecified {
                detail: "assert_relationship_exists: properties must be a JSON object".to_string(),
            }))
        })?;
        let mut where_parts = Vec::new();
        let mut param_pairs: Vec<(String, serde_json::Value)> = Vec::new();
        for (index, (key, value)) in object.iter().enumerate() {
            let key_token = sanitize_cypher_token(key.as_str())?;
            let param_name = format!("p{index}");
            where_parts.push(format!("r.`{key_token}` = ${param_name}"));
            param_pairs.push((param_name, value.clone()));
        }
        let namespace = self.namespace()?.to_string();
        if !namespace.is_empty() {
            where_parts.push(format!(
                "r.`{NEO4J_NAMESPACE_PROPERTY}` = $shakedown_namespace"
            ));
        }
        let where_clause = if where_parts.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", where_parts.join(" AND "))
        };
        let cypher = format!("MATCH ()-[r:`{type_token}`]-(){where_clause} RETURN r LIMIT 1");
        let param_refs: Vec<(&str, serde_json::Value)> = param_pairs
            .iter()
            .map(|(name, value)| (name.as_str(), value.clone()))
            .collect();
        let rows = self.query_cypher(cypher.as_str(), &param_refs).await?;
        if rows.is_empty() {
            return Err(ShakedownError::Scenario(ScenarioError::Assertion(
                AssertionError::Unspecified {
                    detail: "assert_relationship_exists: no matching relationship".to_string(),
                },
            )));
        }
        Ok(())
    }
}
