//! Built-in Neo4j resource and typed helpers (`neo4j` feature).
mod helpers;
mod resource;
#[cfg(test)]
mod tests;

pub use helpers::Neo4jHelpers;
pub(crate) use resource::{graph_system, COMMUNITY_ISOLATE_DELIMITER};
pub use resource::{
    Neo4jResource, DEFAULT_NEO4J_ENTERPRISE_IMAGE_TAG, DEFAULT_NEO4J_IMAGE_TAG,
    NEO4J_ACCEPT_LICENSE_ENV, NEO4J_COMMUNITY_DATABASE, NEO4J_NAMESPACE_PROPERTY,
};
