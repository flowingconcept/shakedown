//! Neo4j typed helpers: Cypher write + assert (Docker).
//!
//! Built with `--features neo4j`. **`#[ignore]`** unless `--ignored`.
//!
//! ```text
//! cargo test -p shakedown-rs --features neo4j --test helpers_neo4j -- --ignored
//! ```

use serde_json::json;

#[shakedown::test(resources = [Neo4j])]
#[ignore = "requires Docker; run: cargo test -p shakedown-rs --features neo4j --test helpers_neo4j -- --ignored"]
async fn neo4j_helpers_create_then_assert(ctx: &mut shakedown::Context) {
    ctx.neo4j()
        .expect("neo4j helpers")
        .execute_cypher(
            "CREATE (p:Person { name: $name, role: $role, shakedown_namespace: $shakedown_namespace })",
            &[("name", json!("Ada")), ("role", json!("engineer"))],
        )
        .await
        .expect("execute_cypher");
    ctx.neo4j()
        .expect("neo4j helpers")
        .execute_cypher(
            "CREATE (p:Person { name: $name, shakedown_namespace: $shakedown_namespace })",
            &[("name", json!("Bob"))],
        )
        .await
        .expect("second person");
    ctx.neo4j().expect("neo4j helpers")
        .execute_cypher(
            "MATCH (a:Person { name: $a, shakedown_namespace: $shakedown_namespace }), (b:Person { name: $b, shakedown_namespace: $shakedown_namespace }) CREATE (a)-[r:KNOWS { since: $since, shakedown_namespace: $shakedown_namespace }]->(b)",
            &[
                ("a", json!("Ada")),
                ("b", json!("Bob")),
                ("since", json!(2024)),
            ],
        )
        .await
        .expect("create relationship");
    let rows = ctx
        .neo4j()
        .expect("neo4j helpers")
        .query_cypher(
            "MATCH (p:Person { name: $name, shakedown_namespace: $shakedown_namespace }) RETURN p.name AS name LIMIT 1",
            &[("name", json!("Ada"))],
        )
        .await
        .expect("query_cypher");
    assert_eq!(rows.len(), 1);
    let name: String = rows[0].get("name").expect("name column");
    assert_eq!(name, "Ada");
    ctx.neo4j()
        .expect("neo4j helpers")
        .assert_node_exists("Person", json!({ "name": "Ada" }))
        .await
        .expect("assert_node_exists");
    ctx.neo4j()
        .expect("neo4j helpers")
        .assert_relationship_exists("KNOWS", json!({ "since": 2024 }))
        .await
        .expect("assert_relationship_exists");
    ctx.neo4j()
        .expect("neo4j helpers")
        .create_node("HelperStamp", json!({ "name": "stamped" }))
        .await
        .expect("create_node stamps the Community namespace");
    ctx.neo4j()
        .expect("neo4j helpers")
        .assert_node_exists("HelperStamp", json!({ "name": "stamped" }))
        .await
        .expect("stamped helper node");
}
