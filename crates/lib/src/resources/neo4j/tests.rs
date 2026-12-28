//! Neo4j resource unit tests (no Docker): edition defaults and the Enterprise opt-in.

use super::resource::{
    DEFAULT_NEO4J_ENTERPRISE_IMAGE_TAG, NEO4J_ACCEPT_LICENSE_ENV, NEO4J_COMMUNITY_DATABASE,
};
use super::{Neo4jResource, DEFAULT_NEO4J_IMAGE_TAG};
use crate::error::ScenarioId;
use crate::resources::Resource;
use serial_test::serial;

/// Builds the resource without reading SHAKEDOWN_NEO4J_* variables from the test environment.
fn plain() -> Neo4jResource {
    Neo4jResource::unconfigured()
}

#[test]
fn default_tag_is_community() {
    // Given the published Community defaults
    // When we read the default tag and shared database name
    // Then they stay on Community `5-community` / `neo4j`
    assert_eq!(DEFAULT_NEO4J_IMAGE_TAG, "5-community");
    assert_eq!(NEO4J_COMMUNITY_DATABASE, "neo4j");
}

#[test]
fn community_does_not_accept_enterprise_license() {
    // Given a Community resource built without process Neo4j env
    let resource = plain();
    // When we read the license flag and image tag
    // Then Community stays unlicensed on the default tag
    assert!(!resource.enterprise_license_accepted());
    assert_eq!(resource.image_tag(), DEFAULT_NEO4J_IMAGE_TAG);
}

#[test]
fn enterprise_opt_in_switches_default_tag() {
    // Given a Community resource
    // When Enterprise license acceptance is opted in
    let resource = plain().with_enterprise_license_accepted();
    // Then the default tag switches to Enterprise
    assert!(resource.enterprise_license_accepted());
    assert_eq!(resource.image_tag(), DEFAULT_NEO4J_ENTERPRISE_IMAGE_TAG);
}

#[test]
fn evaluation_opt_in_switches_default_tag() {
    // Given a Community resource
    // When Enterprise evaluation acceptance is opted in
    let resource = plain().with_enterprise_evaluation_accepted();
    // Then the default tag switches to Enterprise
    assert!(resource.enterprise_license_accepted());
    assert_eq!(resource.image_tag(), DEFAULT_NEO4J_ENTERPRISE_IMAGE_TAG);
}

#[test]
fn explicit_community_tag_survives_later_enterprise_opt_in() {
    // Given an explicitly pinned Community tag
    let resource = Neo4jResource::unconfigured()
        .with_image_tag("5-community")
        .with_enterprise_license_accepted();
    // When we read the opted-in resource
    // Then the explicit Community tag is kept
    assert_eq!(resource.image_tag(), "5-community");
}

#[test]
fn enterprise_opt_in_keeps_explicit_tag() {
    // Given an explicit Enterprise tag
    let resource = Neo4jResource::unconfigured()
        .with_image_tag("5.26-enterprise")
        .with_enterprise_license_accepted();
    // When we read the opted-in resource
    // Then the explicit tag is kept
    assert!(resource.enterprise_license_accepted());
    assert_eq!(resource.image_tag(), "5.26-enterprise");
}

#[test]
fn debug_output_reports_edition_and_redacts_password() {
    // Given an Enterprise-opted resource
    let debug = format!("{:?}", plain().with_enterprise_license_accepted());
    // When we format Debug
    // Then the license flag is visible and the password is redacted
    assert!(debug.contains("license_acceptance: Commercial"));
    assert!(debug.contains("<redacted>"));
}

#[tokio::test]
async fn enterprise_tag_without_license_fails_before_container() {
    // Given an Enterprise tag and no license opt-in
    let mut resource = plain().with_image_tag(DEFAULT_NEO4J_ENTERPRISE_IMAGE_TAG);
    // When provision runs
    let error = resource
        .provision(&ScenarioId::new("neo4j_enterprise_without_license"))
        .await
        .expect_err("Enterprise without opt-in must fail before Docker");
    let message = error.to_string();
    // Then the error names the opt-in and the Neo4j agreements
    assert!(
        message.contains("license was not accepted"),
        "got {message}"
    );
    assert!(message.contains("software-agreement"), "got {message}");
}

#[tokio::test]
async fn community_image_with_license_flag_is_refused() {
    // Given Enterprise license acceptance pinned back onto a Community image
    let mut resource = plain()
        .with_enterprise_license_accepted()
        .with_image_tag("5.26-community");
    // When provision runs
    let error = resource
        .provision(&ScenarioId::new("neo4j_community_with_license"))
        .await
        .expect_err("Community image must not run CREATE DATABASE");
    let message = error.to_string();
    // Then provision refuses the mixed edition and license flag
    assert!(message.contains("Community"), "got {message}");
}

#[test]
#[serial]
fn license_env_opts_in_like_the_builder() {
    // Given the Enterprise license env var set to yes
    std::env::set_var(NEO4J_ACCEPT_LICENSE_ENV, "yes");
    // When a default resource applies that env
    let resource = plain().with_license_acceptance_from_env();
    std::env::remove_var(NEO4J_ACCEPT_LICENSE_ENV);
    // Then it matches `with_enterprise_license_accepted`
    assert!(resource.enterprise_license_accepted());
    assert_eq!(resource.image_tag(), DEFAULT_NEO4J_ENTERPRISE_IMAGE_TAG);
}

#[test]
fn community_cleanup_deletes_shakedown_graph_nodes_first_for_exact_and_isolated_namespaces() {
    // Given the Community teardown statements
    let [helper_nodes, relationships, nodes] =
        super::resource::community_namespace_cleanup_cypher();
    // When we inspect the teardown statements
    // Then helper-created nodes are deleted first through the harness label, in a bounded batch
    assert!(
        helper_nodes.starts_with("MATCH (n:ShakedownGraph)"),
        "{helper_nodes}"
    );
    assert!(
        helper_nodes.contains("n.`shakedown_namespace` = $ns"),
        "{helper_nodes}"
    );
    assert!(
        helper_nodes.contains("n.`shakedown_namespace` STARTS WITH $isolated_prefix"),
        "{helper_nodes}"
    );
    assert!(helper_nodes.contains("LIMIT $batch"), "{helper_nodes}");
    assert!(
        helper_nodes.contains("DETACH DELETE n RETURN count(*) AS deleted"),
        "{helper_nodes}"
    );
    // And remaining relationships are deleted next, by their own namespace property, in a bounded batch
    assert!(
        relationships.starts_with("MATCH ()-[r]->()"),
        "{relationships}"
    );
    assert!(
        relationships.contains("r.`shakedown_namespace` = $ns"),
        "{relationships}"
    );
    assert!(
        relationships.contains("r.`shakedown_namespace` STARTS WITH $isolated_prefix"),
        "{relationships}"
    );
    assert!(relationships.contains("LIMIT $batch"), "{relationships}");
    assert!(
        relationships.contains("DELETE r RETURN count(*) AS deleted"),
        "{relationships}"
    );
    // And nodes are deleted afterwards, with the same namespace scope and batch bound
    assert!(nodes.starts_with("MATCH (n)"), "{nodes}");
    assert!(nodes.contains("n.`shakedown_namespace` = $ns"), "{nodes}");
    assert!(
        nodes.contains("n.`shakedown_namespace` STARTS WITH $isolated_prefix"),
        "{nodes}"
    );
    assert!(nodes.contains("LIMIT $batch"), "{nodes}");
    assert!(
        nodes.contains("DETACH DELETE n RETURN count(*) AS deleted"),
        "{nodes}"
    );
}

#[test]
fn community_cleanup_scope_includes_isolated_sub_namespaces_without_over_matching() {
    use crate::resources::{sanitize_resource_namespace, Isolatable, Neo4jBindings};

    // Given a Community scenario namespace and namespaces deepened by isolate
    let parent = sanitize_resource_namespace("orders", 63);
    let child = format!("{parent}:{}", sanitize_resource_namespace("analytics", 63));
    let grandchild = format!("{child}:{}", sanitize_resource_namespace("retry", 63));
    assert_eq!(
        super::resource::community_isolated_namespace_prefix(&parent),
        format!("{parent}:")
    );

    let in_scope = super::resource::community_namespace_in_cleanup_scope;
    // When we ask which stamped namespaces belong to the parent
    // Then the exact namespace and its isolated sub-namespaces are cleaned up
    assert!(in_scope(&parent, &parent));
    assert!(in_scope(&child, &parent));
    assert!(in_scope(&grandchild, &parent));
    // And unrelated namespaces that only share a textual prefix are left alone
    let sibling = sanitize_resource_namespace("orders_archive", 63);
    let shared_word = sanitize_resource_namespace("orders_shakedown_retry", 63);
    let glued = format!("{parent}archive");
    let other = sanitize_resource_namespace("payments", 63);
    assert!(!in_scope(&sibling, &parent), "{sibling}");
    assert!(!in_scope(&shared_word, &parent), "{shared_word}");
    assert!(!in_scope(&glued, &parent), "{glued}");
    assert!(!in_scope(&other, &parent), "{other}");
    // And a parent is not cleaned up by one of its own sub-namespaces
    assert!(!in_scope(&parent, &child));

    // And the deepened shape assumed above is what Community isolate actually produces
    let bindings = Neo4jBindings {
        bolt_url: String::new(),
        http_url: String::new(),
        host: String::new(),
        port: 0,
        http_port: 0,
        username: String::new(),
        password: String::new(),
        database: NEO4J_COMMUNITY_DATABASE.to_string(),
        isolation: crate::resources::Neo4jIsolation::Community {
            namespace: parent.clone(),
        },
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");
    let isolated = runtime
        .block_on(bindings.isolate("analytics"))
        .expect("community isolate");
    assert_eq!(isolated.namespace(), child);
}

#[test]
fn community_namespace_index_covers_the_harness_label() {
    // Given the Community namespace index statement
    let statement = super::resource::community_namespace_index_cypher();
    // When we inspect the index definition
    // Then it indexes `shakedown_namespace` on the harness label helper writes apply
    assert!(statement.contains("FOR (n:ShakedownGraph)"), "{statement}");
    assert!(statement.contains("n.`shakedown_namespace`"), "{statement}");
}

#[test]
fn community_namespaces_are_unique_for_every_provisioned_resource() {
    use super::resource::community_namespace_for_scenario;

    // Given scenario ids that sanitize to the same namespace: the same test name, and ids that
    // differ only past the 63-character truncation limit
    let long_a = format!("{}_alpha", "x".repeat(80));
    let long_b = format!("{}_beta", "x".repeat(80));
    // When each is provisioned, twice for the same id (two Neo4j resources in one scenario)
    let namespaces = [
        community_namespace_for_scenario("orders"),
        community_namespace_for_scenario("orders"),
        community_namespace_for_scenario(&long_a),
        community_namespace_for_scenario(&long_b),
    ];
    // Then every provisioned resource gets its own namespace
    let distinct: std::collections::HashSet<_> = namespaces.iter().collect();
    assert_eq!(distinct.len(), namespaces.len(), "{namespaces:?}");
    assert!(namespaces[0].starts_with("shakedown_orders_"));
}

#[test]
fn community_cleanup_of_one_scenario_never_reaches_another_scenarios_namespace() {
    use super::resource::{community_namespace_for_scenario, community_namespace_in_cleanup_scope};

    // Given scenario `orders` and an independent scenario `orders_shakedown_retry`
    let orders = community_namespace_for_scenario("orders");
    let retry = community_namespace_for_scenario("orders_shakedown_retry");
    let retry_isolated = format!("{retry}:shakedown_analytics");
    // When `orders` is torn down
    // Then neither the other scenario nor its isolated sub-namespace is in scope
    assert!(
        !community_namespace_in_cleanup_scope(&retry, &orders),
        "{retry}"
    );
    assert!(!community_namespace_in_cleanup_scope(
        &retry_isolated,
        &orders
    ));
    // And a second resource provisioned for the same scenario id is independent too
    let orders_again = community_namespace_for_scenario("orders");
    assert!(!community_namespace_in_cleanup_scope(
        &orders_again,
        &orders
    ));
    // While its own isolated sub-namespaces are still cleaned up
    assert!(community_namespace_in_cleanup_scope(
        &format!("{orders}:shakedown_analytics"),
        &orders
    ));
}
