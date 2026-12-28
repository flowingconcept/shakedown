//! Internal `LoadHandle` tests that need the crate-private stop grace window.

use std::time::Duration;

use crate::lifecycle::Context;
use crate::load::{LoadProfile, Phase as LoadPhase};

/// A closed-model user stuck in its iteration is aborted after the configured grace, not 5 s.
#[tokio::test]
async fn closed_model_virtual_user_stop_grace_is_configurable() {
    // Given a closed-model profile whose stuck users get a 100 ms stop grace
    let mut context = Context::new();
    let profile = LoadProfile::open_model()
        .phase(LoadPhase::constant_vus(Duration::from_millis(100), 2))
        .virtual_user_stop_grace(Duration::from_millis(100))
        .build()
        .expect("profile");

    // When the run stops while both users are stuck mid-iteration
    let started = std::time::Instant::now();
    let handle = context
        .start_load("stuck", profile, || async {
            tokio::time::sleep(Duration::from_secs(60)).await;
            Ok::<(), &str>(())
        })
        .await
        .expect("start_load");
    let metrics = handle.stop().await.expect("stop");
    let elapsed = started.elapsed();

    // Then the users are aborted about 100 ms after the phase, well before the 5 s default
    assert!(
        elapsed < Duration::from_secs(2),
        "stuck users should be aborted 100 ms after the phase, took {elapsed:?}"
    );
    assert_eq!(metrics.successful_operations(), 0);
}
