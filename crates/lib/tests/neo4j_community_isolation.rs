//! Overlapping Neo4j Community scenarios share one suite server (`neo4j` feature).
//!
//! Built with `--features neo4j`. **`#[ignore]`** so default `cargo test` skips Docker.
//!
//! ```text
//! cargo test -p shakedown-rs --features neo4j --test neo4j_community_isolation -- --ignored
//! ```

use std::sync::Arc;

use serde_json::json;
use tokio::sync::{Barrier, Notify};

use shakedown::{run_scenario, BuiltinResource, Context, EventLog, Neo4jResource};

#[tokio::test]
#[ignore = "requires Docker; run: cargo test -p shakedown-rs --features neo4j --test neo4j_community_isolation -- --ignored"]
async fn overlapping_community_scenarios_keep_and_clean_only_their_own_graph() {
    let both_written = Arc::new(Barrier::new(2));
    let first_may_end = Arc::new(Notify::new());
    let first_torn_down = Arc::new(Notify::new());

    let first_written = both_written.clone();
    let first_end = first_may_end.clone();
    let first_done = first_torn_down.clone();
    let first = async move {
        let mut context = Context::new();
        context.register_builtin(BuiltinResource::Neo4j(
            Neo4jResource::new().with_image_tag_from_env(),
        ));
        let mut event_log = EventLog::new();
        run_scenario(
            &mut context,
            "neo4j_community_isolation_first",
            move |scenario_context: &mut Context| {
                Box::pin(async move {
                    write_matching_graph(scenario_context).await;
                    scenario_context
                        .neo4j()
                        .expect("neo4j helpers")
                        .assert_node_exists("IsolationProof", json!({ "proof": "shared" }))
                        .await
                        .expect("first scenario sees its node");
                    scenario_context
                        .neo4j()
                        .expect("neo4j helpers")
                        .assert_relationship_exists("LINKS", json!({ "proof": "shared" }))
                        .await
                        .expect("first scenario sees its relationship");
                    first_written.wait().await;
                    first_end.notified().await;
                    Ok::<(), shakedown::ShakedownError>(())
                })
            },
            &mut event_log,
        )
        .await
        .expect("first scenario");
        // The first scenario has finished and torn down its graph.
        first_done.notify_one();
    };

    let second_written = both_written.clone();
    let second_end = first_may_end.clone();
    let second_torn = first_torn_down.clone();
    let second = async move {
        let mut context = Context::new();
        context.register_builtin(BuiltinResource::Neo4j(
            Neo4jResource::new().with_image_tag_from_env(),
        ));
        let mut event_log = EventLog::new();
        run_scenario(
            &mut context,
            "neo4j_community_isolation_second",
            move |scenario_context: &mut Context| {
                Box::pin(async move {
                    write_matching_graph(scenario_context).await;
                    scenario_context
                        .neo4j()
                        .expect("neo4j helpers")
                        .assert_node_exists("IsolationProof", json!({ "proof": "shared" }))
                        .await
                        .expect("second scenario sees its node");
                    scenario_context
                        .neo4j()
                        .expect("neo4j helpers")
                        .assert_relationship_exists("LINKS", json!({ "proof": "shared" }))
                        .await
                        .expect("second scenario sees its relationship");
                    second_written.wait().await;
                    second_end.notify_one();
                    second_torn.notified().await;
                    let remaining = scenario_context
                        .neo4j()
                        .expect("neo4j helpers")
                        .query_cypher(
                            "MATCH (n:IsolationProof { proof: $proof }) RETURN n.shakedown_namespace AS namespace",
                            &[("proof", json!("shared"))],
                        )
                        .await
                        .expect("query remaining IsolationProof nodes");
                    assert_eq!(
                        remaining.len(),
                        1,
                        "teardown of the first scenario must delete only that scenario's nodes"
                    );
                    let namespace: String = remaining[0]
                        .get("namespace")
                        .expect("namespace column");
                    assert_eq!(
                        namespace,
                        scenario_context
                            .neo4j()
                            .expect("neo4j helpers")
                            .namespace()
                            .expect("second namespace")
                    );
                    Ok::<(), shakedown::ShakedownError>(())
                })
            },
            &mut event_log,
        )
        .await
        .expect("second scenario");
    };

    // Both scenarios run concurrently on this task, so neither future needs to be `Send`.
    tokio::join!(first, second);
}

async fn write_matching_graph(scenario_context: &mut Context) {
    let helpers = scenario_context.neo4j().expect("neo4j helpers");
    helpers
        .create_node("IsolationProof", json!({ "proof": "shared" }))
        .await
        .expect("create IsolationProof");
    helpers
        .create_node("IsolationPeer", json!({ "proof": "shared" }))
        .await
        .expect("create IsolationPeer");
    helpers
        .create_relationship(
            "IsolationProof",
            json!({ "proof": "shared" }),
            "LINKS",
            "IsolationPeer",
            json!({ "proof": "shared" }),
            json!({ "proof": "shared" }),
        )
        .await
        .expect("create LINKS");
}
