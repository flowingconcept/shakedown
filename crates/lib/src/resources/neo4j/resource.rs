use crate::error::{InfrastructureError, ScenarioId};
use crate::resources::user_seed::{take_user_seed, Neo4jUserSeedFn, UserSeedSlot};
use crate::resources::{
    map_seed_error, sanitize_neo4j_database_name, sanitize_resource_namespace, Neo4jBindings,
    Resource, ResourceHandle,
};
use async_trait::async_trait;
use neo4rs::{query, ConfigBuilder, Graph};
use std::sync::OnceLock;
use testcontainers::core::{ImageExt, IntoContainerPort};
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::neo4j::{Neo4j, Neo4jImage};
use tokio::sync::Mutex;

const NEO4J_BOLT_PORT: u16 = 7687;
const NEO4J_HTTP_PORT: u16 = 7474;
/// Default image tag: Neo4j 5 **Community** Edition (no license acceptance needed).
///
/// Community Edition has one user database (`neo4j`) that every scenario
/// shares. Each scenario isolates its graph with a harness namespace on
/// [`crate::resources::Neo4jBindings::namespace`]. Per-scenario databases need Enterprise; see
/// [`Neo4jResource::with_enterprise_license_accepted`].
pub const DEFAULT_NEO4J_IMAGE_TAG: &str = "5-community";
/// Node and relationship property that stores the Community scenario namespace.
pub const NEO4J_NAMESPACE_PROPERTY: &str = "shakedown_namespace";
/// Image tag used when Enterprise is opted into and the tag was not overridden.
pub(crate) const DEFAULT_NEO4J_ENTERPRISE_IMAGE_TAG: &str = "5-enterprise";
/// The single user database scenarios share on Community Edition.
pub(crate) const NEO4J_COMMUNITY_DATABASE: &str = "neo4j";
/// Environment variable that opts into Neo4j Enterprise when set to `yes` or `eval`.
pub(crate) const NEO4J_ACCEPT_LICENSE_ENV: &str = "SHAKEDOWN_NEO4J_ACCEPT_LICENSE_AGREEMENT";
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Neo4jLicenseAcceptance {
    None,
    Commercial,
    Evaluation,
}

pub(crate) const SUITE_USER: &str = "neo4j";
pub(crate) const SUITE_PASSWORD: &str = "shakedown";

#[allow(clippy::large_enum_variant)]
enum SuiteNeo4jState {
    Idle,
    Running {
        host: String,
        bolt_port: u16,
        http_port: u16,
        container: testcontainers::ContainerAsync<Neo4jImage>,
        refs: usize,
        image_key: String,
    },
}

static SUITE_NEO4J: OnceLock<Mutex<SuiteNeo4jState>> = OnceLock::new();

fn suite_neo4j_mutex() -> &'static Mutex<SuiteNeo4jState> {
    SUITE_NEO4J.get_or_init(|| Mutex::new(SuiteNeo4jState::Idle))
}

fn image_fingerprint(tag_override: &Option<String>, enterprise_license_accepted: bool) -> String {
    let tag = tag_override.as_deref().unwrap_or(DEFAULT_NEO4J_IMAGE_TAG);
    if enterprise_license_accepted {
        format!("neo4j:{tag} (enterprise license accepted)")
    } else {
        format!("neo4j:{tag}")
    }
}

fn bolt_uri(host: &str, bolt_port: u16) -> String {
    format!("bolt://{host}:{bolt_port}")
}

fn map_neo_err(error: neo4rs::Error) -> InfrastructureError {
    InfrastructureError::Backend(Box::new(std::io::Error::other(error.to_string())))
}

async fn graph_for_database(
    host: &str,
    bolt_port: u16,
    database: &str,
) -> Result<Graph, InfrastructureError> {
    let uri = bolt_uri(host, bolt_port);
    let configuration = ConfigBuilder::default()
        .uri(uri)
        .user(SUITE_USER)
        .password(SUITE_PASSWORD)
        .db(database)
        .build()
        .map_err(|error| InfrastructureError::Provision {
            resource: "neo4j".into(),
            source: Box::new(std::io::Error::other(error.to_string())),
        })?;
    Graph::connect(configuration).await.map_err(map_neo_err)
}

pub(crate) async fn graph_system(host: &str, bolt_port: u16) -> Result<Graph, InfrastructureError> {
    graph_for_database(host, bolt_port, "system").await
}

/// Ready when the default user database accepts `RETURN 1` (Neo4j 5+ restricts arbitrary Cypher on `system`).
async fn run_return_one_default_db(host: &str, bolt_port: u16) -> Result<(), InfrastructureError> {
    let graph = graph_for_database(host, bolt_port, "neo4j").await?;
    let mut rows = graph
        .execute(query("RETURN 1 AS n"))
        .await
        .map_err(map_neo_err)?;
    let row_opt = rows.next().await.map_err(map_neo_err)?;
    let Some(row) = row_opt else {
        return Err(InfrastructureError::Readiness {
            resource: "neo4j".into(),
            source: Box::new(std::io::Error::other(
                "Neo4j readiness: RETURN 1 produced no row",
            )),
        });
    };
    let _: i64 = row
        .get("n")
        .map_err(|error| InfrastructureError::Readiness {
            resource: "neo4j".into(),
            source: Box::new(std::io::Error::other(error.to_string())),
        })?;
    Ok(())
}

async fn wait_until_community_ready(host: &str, bolt_port: u16) -> Result<(), InfrastructureError> {
    const ATTEMPTS: u32 = 30;
    for attempt in 0..ATTEMPTS {
        match run_return_one_default_db(host, bolt_port).await {
            Ok(()) => return Ok(()),
            Err(error) if attempt + 1 == ATTEMPTS => return Err(error),
            Err(_) => {
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
        }
    }
    Err(InfrastructureError::Readiness {
        resource: "neo4j".into(),
        source: Box::new(std::io::Error::other("Neo4j readiness: attempts exhausted")),
    })
}

async fn ensure_community_namespace_index(
    host: &str,
    bolt_port: u16,
) -> Result<(), InfrastructureError> {
    let graph = graph_for_database(host, bolt_port, NEO4J_COMMUNITY_DATABASE).await?;
    graph
        .run(query(community_namespace_index_cypher()))
        .await
        .map_err(|error| InfrastructureError::Provision {
            resource: "neo4j".into(),
            source: Box::new(std::io::Error::other(format!(
                "creating Community namespace index failed: {error}"
            ))),
        })
}

async fn delete_community_namespace(
    host: &str,
    bolt_port: u16,
    namespace: &str,
) -> Result<(), String> {
    let graph = graph_for_database(host, bolt_port, NEO4J_COMMUNITY_DATABASE)
        .await
        .map_err(|error| {
            format!(
                "connecting to delete Community graph data for namespace `{namespace}` failed: {error}"
            )
        })?;
    let isolated_prefix = community_isolated_namespace_prefix(namespace);
    for cleanup_cypher in community_namespace_cleanup_cypher() {
        loop {
            let mut rows = graph
                .execute(
                    query(&cleanup_cypher)
                        .param("ns", namespace)
                        .param("isolated_prefix", isolated_prefix.as_str())
                        .param("batch", COMMUNITY_CLEANUP_BATCH),
                )
                .await
                .map_err(|error| {
                    format!(
                        "deleting Community graph data for namespace `{namespace}` failed: {error}"
                    )
                })?;
            let deleted = match rows.next().await {
                Ok(Some(row)) => row.get::<i64>("deleted").map_err(|error| {
                    format!(
                        "deleting Community graph data for namespace `{namespace}` failed: {error}"
                    )
                })?,
                Ok(None) => 0,
                Err(error) => {
                    return Err(format!(
                        "deleting Community graph data for namespace `{namespace}` failed: {error}"
                    ));
                }
            };
            if deleted == 0 {
                break;
            }
        }
    }
    Ok(())
}

/// Prefix shared by every Community namespace deepened from `namespace` through
/// [`crate::resources::Isolatable::isolate`].
///
/// Community `isolate` builds the sub-namespace as `{parent}:{suffix}`. Sanitized scenario
/// namespaces only contain lowercase alphanumerics and `_`, so `:` never appears in them and
/// matching `{namespace}:` covers direct and nested isolates without matching any other
/// scenario's namespace, however its name extends this one.
pub(crate) fn community_isolated_namespace_prefix(namespace: &str) -> String {
    format!("{namespace}{COMMUNITY_ISOLATE_DELIMITER}")
}

/// Separates a Community namespace from the suffix added by `isolate`. Cannot occur in a
/// sanitized scenario namespace.
pub(crate) const COMMUNITY_ISOLATE_DELIMITER: char = ':';

/// Community namespace for one provisioned resource: the sanitized scenario id plus a suffix
/// unique within this process.
///
/// Scenario ids are test function names, so two scenarios in different modules, ids that only
/// differ past the truncation limit, or two Neo4j resources in one scenario can share a sanitized
/// id. The suffix keeps every provisioned resource's namespace distinct, including from
/// namespaces left behind by an earlier resource whose cleanup failed.
pub(crate) fn community_namespace_for_scenario(scenario_id: &str) -> String {
    static NEXT_NAMESPACE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let unique = NEXT_NAMESPACE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    format!("{}_{unique}", sanitize_resource_namespace(scenario_id, 63))
}

/// Whether a stamped `shakedown_namespace` value belongs to `namespace` or to one of the
/// sub-namespaces deepened from it by `isolate`.
#[cfg(test)]
pub(crate) fn community_namespace_in_cleanup_scope(stamped: &str, namespace: &str) -> bool {
    stamped == namespace || stamped.starts_with(&community_isolated_namespace_prefix(namespace))
}

/// How many Community graph entities one teardown transaction deletes.
pub(crate) const COMMUNITY_CLEANUP_BATCH: i64 = 1_000;

/// Community teardown statements, in execution order: `ShakedownGraph` nodes first, then any
/// remaining relationships, then any remaining nodes.
///
/// All three match the exact scenario namespace and every deepened sub-namespace. The first
/// statement matches `(n:ShakedownGraph)`, so it deletes the nodes written by the helpers,
/// together with every relationship incident to them, in batches through the
/// `shakedown_community_namespace` index. The two unfiltered sweeps afterwards remove stamped
/// relationships and nodes written without the helper label, such as raw-Cypher or
/// service-written data. Relationships are deleted by their own `shakedown_namespace` property,
/// so a stamped relationship survives neither when its endpoint nodes are unstamped nor when it
/// belongs to an isolated sub-context.
/// Each statement deletes at most `$batch` entities and returns `deleted`, so teardown can
/// repeat until the namespace is empty without one transaction holding the whole graph.
/// Parameters: `$ns` (exact namespace), `$isolated_prefix`
/// ([`community_isolated_namespace_prefix`]), and `$batch` ([`COMMUNITY_CLEANUP_BATCH`]).
pub(crate) fn community_namespace_cleanup_cypher() -> [String; 3] {
    let prop = NEO4J_NAMESPACE_PROPERTY;
    [
        format!(
            "MATCH (n:ShakedownGraph) WHERE n.`{prop}` = $ns OR n.`{prop}` STARTS WITH $isolated_prefix WITH n LIMIT $batch DETACH DELETE n RETURN count(*) AS deleted"
        ),
        format!(
            "MATCH ()-[r]->() WHERE r.`{prop}` = $ns OR r.`{prop}` STARTS WITH $isolated_prefix WITH r LIMIT $batch DELETE r RETURN count(*) AS deleted"
        ),
        format!(
            "MATCH (n) WHERE n.`{prop}` = $ns OR n.`{prop}` STARTS WITH $isolated_prefix WITH n LIMIT $batch DETACH DELETE n RETURN count(*) AS deleted"
        ),
    ]
}

/// Community namespace lookup index on the harness label applied by helper writes.
pub(crate) fn community_namespace_index_cypher() -> &'static str {
    "CREATE INDEX shakedown_community_namespace IF NOT EXISTS FOR (n:ShakedownGraph) ON (n.`shakedown_namespace`)"
}

/// Docker-backed Neo4j using testcontainers-modules (`neo4j` image).
///
/// **Suite lifecycle:** one server per process, refcounted across scenarios.
///
/// **Default: Community Edition** (`5-community`, no license acceptance). Community has a single
/// user database, so every scenario gets the shared `neo4j` database. Each provisioned resource gets its own
/// harness namespace on [`NEO4J_NAMESPACE_PROPERTY`], derived from the scenario id plus a suffix
/// unique within the process. [`crate::resources::neo4j::Neo4jHelpers::execute_cypher`] and
/// [`crate::resources::neo4j::Neo4jHelpers::query_cypher`] bind `$shakedown_namespace` but send
/// the query unchanged, so the query must stamp or filter on the property itself;
/// `assert_node_exists` and `assert_relationship_exists` add the namespace filter themselves.
/// Teardown deletes nodes and relationships that carry that namespace, including those in
/// sub-namespaces deepened from it by [`crate::resources::Isolatable::isolate`].
///
/// **Enterprise (opt-in):** [`Self::with_enterprise_license_accepted`] (commercial `yes`) or
/// [`Self::with_enterprise_evaluation_accepted`] (evaluation `eval`), the matching
/// `SHAKEDOWN_NEO4J_ACCEPT_LICENSE_AGREEMENT` value, or `resources = [Neo4j(enterprise = true)]`
/// (commercial). An unspecified image tag switches to `5-enterprise`. Each scenario gets its own
/// database via `CREATE DATABASE` / `DROP DATABASE`. The adopter must already hold rights under
/// the [Neo4j Software Agreement](https://neo4j.com/legal-terms/software-agreement/) or the
/// [Neo4j Software Evaluation Agreement](https://neo4j.com/legal-terms/software-eval-agreement/).
/// Opting in directs Shakedown to transmit that acceptance to the container
/// (`NEO4J_ACCEPT_LICENSE_AGREEMENT=yes` or `eval`); the person opting in must be authorized to
/// do so. Evaluation use is limited by the evaluation agreement, normally to internal evaluation
/// for 30 days.
///
/// Override the tag with [`Self::with_image_tag`] or `SHAKEDOWN_NEO4J_IMAGE_TAG`.
pub struct Neo4jResource {
    image_tag: Option<String>,
    holds_suite_ref: bool,
    host: Option<String>,
    bolt_port: Option<u16>,
    http_port: Option<u16>,
    username: String,
    password: String,
    database_name: String,
    namespace: String,
    license_acceptance: Neo4jLicenseAcceptance,
    enterprise_database: bool,
    user_seed: UserSeedSlot<Neo4jBindings>,
}

impl std::fmt::Debug for Neo4jResource {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Neo4jResource")
            .field("image_tag", &self.image_tag)
            .field("holds_suite_ref", &self.holds_suite_ref)
            .field("host", &self.host)
            .field("bolt_port", &self.bolt_port)
            .field("http_port", &self.http_port)
            .field("username", &self.username)
            .field("password", &"<redacted>")
            .field("database_name", &self.database_name)
            .field("namespace", &self.namespace)
            .field("license_acceptance", &self.license_acceptance)
            .field("enterprise_database", &self.enterprise_database)
            .field(
                "user_seed",
                &self
                    .user_seed
                    .lock()
                    .ok()
                    .and_then(|guard| guard.as_ref().map(|_| "<closure>")),
            )
            .finish()
    }
}

impl Default for Neo4jResource {
    fn default() -> Self {
        Self::new()
    }
}

impl Neo4jResource {
    /// Community defaults with no process-environment overrides.
    fn defaults() -> Self {
        Self {
            image_tag: None,
            holds_suite_ref: false,
            host: None,
            bolt_port: None,
            http_port: None,
            username: SUITE_USER.to_string(),
            password: SUITE_PASSWORD.to_string(),
            database_name: String::new(),
            namespace: String::new(),
            license_acceptance: Neo4jLicenseAcceptance::None,
            enterprise_database: false,
            user_seed: UserSeedSlot::new(None),
        }
    }

    /// Create default Docker-backed Neo4j settings (suite server started on first provision).
    pub fn new() -> Self {
        Self::defaults()
            .with_image_tag_from_env()
            .with_license_acceptance_from_env()
    }

    /// Community resource that ignores `SHAKEDOWN_NEO4J_*` (unit tests).
    #[cfg(test)]
    pub(crate) fn unconfigured() -> Self {
        Self::defaults()
    }

    fn image_is_enterprise_tag(tag: &str) -> bool {
        tag.to_ascii_lowercase().contains("enterprise")
    }

    /// Enterprise isolation runs only when the image that will start is Enterprise and the
    /// license flag is set. A Community image with the license flag is refused.
    fn enterprise_mode(&self) -> Result<bool, InfrastructureError> {
        let enterprise_image = Self::image_is_enterprise_tag(self.image_tag());
        if enterprise_image && self.license_acceptance == Neo4jLicenseAcceptance::None {
            return Err(InfrastructureError::Provision {
                resource: "neo4j".into(),
                source: Box::new(std::io::Error::other(format!(
                    "image neo4j:{} is Neo4j Enterprise, but its license was not accepted; call \
                     Neo4jResource::with_enterprise_license_accepted() or \
                     Neo4jResource::with_enterprise_evaluation_accepted(), or set \
                     {NEO4J_ACCEPT_LICENSE_ENV}=yes or {NEO4J_ACCEPT_LICENSE_ENV}=eval after you \
                     hold rights under the Neo4j Software Agreement \
                     (https://neo4j.com/legal-terms/software-agreement/) or the Neo4j Software \
                     Evaluation Agreement (https://neo4j.com/legal-terms/software-eval-agreement/)",
                    self.image_tag()
                ))),
            });
        }
        if !enterprise_image && self.license_acceptance != Neo4jLicenseAcceptance::None {
            return Err(InfrastructureError::Provision {
                resource: "neo4j".into(),
                source: Box::new(std::io::Error::other(format!(
                    "image neo4j:{} is Neo4j Community, so Enterprise license acceptance cannot \
                     switch isolation to CREATE DATABASE; use an Enterprise image tag or drop \
                     with_enterprise_license_accepted / with_enterprise_evaluation_accepted / \
                     {NEO4J_ACCEPT_LICENSE_ENV}",
                    self.image_tag()
                ))),
            });
        }
        Ok(enterprise_image && self.license_acceptance != Neo4jLicenseAcceptance::None)
    }

    /// Opt into **Neo4j Enterprise** under the commercial agreement.
    ///
    /// Sends `NEO4J_ACCEPT_LICENSE_AGREEMENT=yes` to the container, switches an unspecified image
    /// tag to `5-enterprise`, and gives each scenario its own database. The adopter must already
    /// hold rights under the
    /// [Neo4j Software Agreement](https://neo4j.com/legal-terms/software-agreement/); opting in
    /// directs Shakedown to transmit that acceptance to the container, and the person opting in
    /// must be authorized to do so.
    pub fn with_enterprise_license_accepted(self) -> Self {
        self.with_enterprise_acceptance(Neo4jLicenseAcceptance::Commercial)
    }

    /// Opt into **Neo4j Enterprise** under the evaluation agreement.
    ///
    /// Sends `NEO4J_ACCEPT_LICENSE_AGREEMENT=eval` to the container, switches an unspecified image
    /// tag to `5-enterprise`, and gives each scenario its own database. Evaluation use is limited
    /// by the [Neo4j Software Evaluation Agreement](https://neo4j.com/legal-terms/software-eval-agreement/),
    /// normally to internal evaluation for 30 days. The adopter must already hold those rights;
    /// opting in directs Shakedown to transmit that acceptance to the container.
    pub fn with_enterprise_evaluation_accepted(self) -> Self {
        self.with_enterprise_acceptance(Neo4jLicenseAcceptance::Evaluation)
    }

    /// Force Community isolation, clearing a process-environment Enterprise opt-in.
    ///
    /// Restores an unspecified image tag to Community. An explicitly selected tag is kept.
    pub fn with_community(mut self) -> Self {
        self.license_acceptance = Neo4jLicenseAcceptance::None;
        if self.image_tag.as_deref() == Some(DEFAULT_NEO4J_ENTERPRISE_IMAGE_TAG) {
            self.image_tag = None;
        }
        self
    }

    fn with_enterprise_acceptance(mut self, acceptance: Neo4jLicenseAcceptance) -> Self {
        self.license_acceptance = acceptance;
        if self.image_tag.is_none() {
            self.image_tag = Some(DEFAULT_NEO4J_ENTERPRISE_IMAGE_TAG.to_string());
        }
        self
    }

    /// Apply Enterprise opt-in from [`NEO4J_ACCEPT_LICENSE_ENV`]: `yes` is commercial, `eval` is
    /// evaluation. Called by [`Self::new`], so macro-registered resources can opt in too.
    pub(crate) fn with_license_acceptance_from_env(self) -> Self {
        match std::env::var(NEO4J_ACCEPT_LICENSE_ENV) {
            Ok(value) if value.trim().eq_ignore_ascii_case("yes") => {
                self.with_enterprise_license_accepted()
            }
            Ok(value) if value.trim().eq_ignore_ascii_case("eval") => {
                self.with_enterprise_evaluation_accepted()
            }
            _ => self,
        }
    }

    /// Whether this resource runs Enterprise with a license accepted (per-scenario databases).
    #[cfg(test)]
    pub(crate) fn enterprise_license_accepted(&self) -> bool {
        self.license_acceptance != Neo4jLicenseAcceptance::None
    }

    /// Image tag the suite server uses (`neo4j:<tag>`).
    pub(crate) fn image_tag(&self) -> &str {
        match (self.image_tag.as_deref(), self.license_acceptance) {
            (Some(tag), _) => tag,
            (None, Neo4jLicenseAcceptance::None) => DEFAULT_NEO4J_IMAGE_TAG,
            (None, _) => DEFAULT_NEO4J_ENTERPRISE_IMAGE_TAG,
        }
    }

    /// Override the image tag (e.g. `5-community`, `5-enterprise` or a digest-pinned tag). Image name
    /// stays `neo4j`. An Enterprise tag also needs [`Self::with_enterprise_license_accepted`].
    ///
    /// Shakedown recognizes an Enterprise image only when the tag contains `enterprise`
    /// (case-insensitive). Every other tag, including a digest-only reference, is treated as
    /// Community.
    pub fn with_image_tag(mut self, tag: impl Into<String>) -> Self {
        self.image_tag = Some(tag.into());
        self
    }

    /// Apply tag override from `SHAKEDOWN_NEO4J_IMAGE_TAG` when set (non-empty).
    pub fn with_image_tag_from_env(mut self) -> Self {
        if let Ok(tag) = std::env::var("SHAKEDOWN_NEO4J_IMAGE_TAG") {
            let tag = tag.trim();
            if !tag.is_empty() {
                self.image_tag = Some(tag.to_string());
            }
        }
        self
    }

    fn map_tc_err(error: impl std::fmt::Display + Send + Sync + 'static) -> InfrastructureError {
        InfrastructureError::Backend(Box::new(std::io::Error::other(error.to_string())))
    }

    /// Async seed closure receiving [`Neo4jBindings`] ([`Resource::apply_default_seed`]).
    pub fn set_seed(&mut self, seed: Neo4jUserSeedFn) {
        *self.user_seed.lock().unwrap() = Some(seed);
    }

    fn neo4j_bindings(&self) -> Result<Neo4jBindings, InfrastructureError> {
        let host = self
            .host
            .as_deref()
            .ok_or_else(|| InfrastructureError::NotProvisioned("neo4j".into()))?;
        let bolt_port = self
            .bolt_port
            .ok_or_else(|| InfrastructureError::NotProvisioned("neo4j".into()))?;
        let http_port = self
            .http_port
            .ok_or_else(|| InfrastructureError::NotProvisioned("neo4j".into()))?;
        let bolt_url = format!(
            "bolt://{}:{}@{}:{}",
            self.username, self.password, host, bolt_port
        );
        let http_url = format!(
            "http://{}:{}@{}:{}",
            self.username, self.password, host, http_port
        );
        Ok(Neo4jBindings {
            bolt_url,
            http_url,
            host: host.to_string(),
            port: bolt_port,
            http_port,
            username: self.username.clone(),
            password: self.password.clone(),
            database: self.database_name.clone(),
            isolation: if self.enterprise_database {
                crate::resources::Neo4jIsolation::Enterprise
            } else {
                crate::resources::Neo4jIsolation::Community {
                    namespace: self.namespace.clone(),
                }
            },
        })
    }
}

#[async_trait]
impl Resource for Neo4jResource {
    async fn provision(
        &mut self,
        scenario_id: &ScenarioId,
    ) -> Result<Vec<ResourceHandle>, InfrastructureError> {
        if self.holds_suite_ref {
            return Err(InfrastructureError::AlreadyProvisioned("neo4j".into()));
        }

        let enterprise = self.enterprise_mode()?;
        let database_name = if enterprise {
            sanitize_neo4j_database_name(scenario_id.as_str())
        } else {
            NEO4J_COMMUNITY_DATABASE.to_string()
        };
        let namespace = if enterprise {
            String::new()
        } else {
            community_namespace_for_scenario(scenario_id.as_str())
        };
        let want_key = image_fingerprint(&self.image_tag, enterprise);

        let mut guard = suite_neo4j_mutex().lock().await;
        let (host, bolt_port, http_port, started_suite) = match &mut *guard {
            SuiteNeo4jState::Idle => {
                let tag = self.image_tag();
                let neo4j_image: Neo4jImage = Neo4j::new()
                    .with_version(tag.to_string())
                    .with_user(SUITE_USER)
                    .with_password(SUITE_PASSWORD)
                    .into();

                let request = neo4j_image.with_label(
                    crate::docker_labels::SHAKEDOWN_DOCKER_LABEL_KEY,
                    crate::docker_labels::SHAKEDOWN_DOCKER_LABEL_VALUE,
                );
                // The Enterprise license is accepted only on the adopter's explicit opt-in.
                let request = match self.license_acceptance {
                    Neo4jLicenseAcceptance::Commercial => {
                        request.with_env_var("NEO4J_ACCEPT_LICENSE_AGREEMENT", "yes")
                    }
                    Neo4jLicenseAcceptance::Evaluation => {
                        request.with_env_var("NEO4J_ACCEPT_LICENSE_AGREEMENT", "eval")
                    }
                    Neo4jLicenseAcceptance::None => request,
                };
                let node = request.start().await.map_err(Self::map_tc_err)?;

                let mapped_bolt = node
                    .get_host_port_ipv4(NEO4J_BOLT_PORT.tcp())
                    .await
                    .map_err(Self::map_tc_err)?;
                let mapped_http = node
                    .get_host_port_ipv4(NEO4J_HTTP_PORT.tcp())
                    .await
                    .map_err(Self::map_tc_err)?;
                let host = "127.0.0.1".to_string();

                *guard = SuiteNeo4jState::Running {
                    host: host.clone(),
                    bolt_port: mapped_bolt,
                    http_port: mapped_http,
                    container: node,
                    refs: 1,
                    image_key: want_key.clone(),
                };
                (host, mapped_bolt, mapped_http, true)
            }
            SuiteNeo4jState::Running {
                host,
                bolt_port,
                http_port,
                refs,
                image_key,
                ..
            } => {
                if *image_key != want_key {
                    return Err(InfrastructureError::Backend(Box::new(
                        std::io::Error::other(format!(
                            "Neo4j suite server already running as {image_key}; \
                             cannot start or join as {want_key}. Use one image:tag per process."
                        )),
                    )));
                }
                *refs += 1;
                (host.clone(), *bolt_port, *http_port, false)
            }
        };
        drop(guard);
        self.holds_suite_ref = true;
        self.host = Some(host.clone());
        self.bolt_port = Some(bolt_port);
        self.http_port = Some(http_port);

        if started_suite && !enterprise {
            if let Err(error) = wait_until_community_ready(host.as_str(), bolt_port).await {
                let _ = self.release_suite_reference().await;
                return Err(error);
            }
            if let Err(error) = ensure_community_namespace_index(host.as_str(), bolt_port).await {
                let _ = self.release_suite_reference().await;
                return Err(error);
            }
        }

        if enterprise {
            let system_graph = graph_system(host.as_str(), bolt_port)
                .await
                .map_err(|error| InfrastructureError::Provision {
                    resource: "neo4j".into(),
                    source: Box::new(std::io::Error::other(error.to_string())),
                })?;

            let create_db_cypher = format!("CREATE DATABASE `{database_name}` WAIT");
            if let Err(error) = system_graph.run(query(&create_db_cypher)).await {
                let _ = self.release_suite_reference().await;
                return Err(InfrastructureError::Provision {
                    resource: "neo4j".into(),
                    source: Box::new(std::io::Error::other(format!(
                        "{error} (hint: per-scenario databases need a Neo4j Enterprise image; \
                         the current tag is neo4j:{})",
                        self.image_tag()
                    ))),
                });
            }
        }

        self.database_name = database_name.clone();
        self.namespace = namespace.clone();
        self.enterprise_database = enterprise;

        let username = self.username.clone();
        let password = self.password.clone();
        let bolt_url = format!("bolt://{}:{}@{}:{}", username, password, host, bolt_port);
        let http_url = format!("http://{}:{}@{}:{}", username, password, host, http_port);

        Ok(vec![ResourceHandle {
            id: format!("neo4j_{scenario_id}"),
            connection_string: bolt_url.clone(),
            metadata: Some(serde_json::json!({
                "engine": "neo4j",
                "host": host,
                "port": bolt_port,
                "http_port": http_port,
                "database": database_name,
                "namespace": namespace,
                "isolation": if enterprise { "enterprise" } else { "community" },
                "enterprise_database": enterprise,
                "username": username,
                "password": password,
                "bolt_url": bolt_url,
                "http_url": http_url,
            })),
        }])
    }

    async fn check_ready(&self) -> Result<(), InfrastructureError> {
        let host = self
            .host
            .as_deref()
            .ok_or_else(|| InfrastructureError::NotProvisioned("neo4j".into()))?;
        let bolt_port = self
            .bolt_port
            .ok_or_else(|| InfrastructureError::NotProvisioned("neo4j".into()))?;

        const ATTEMPTS: u32 = 30;
        for attempt in 0..ATTEMPTS {
            match run_return_one_default_db(host, bolt_port).await {
                Ok(()) => return Ok(()),
                Err(error) if attempt + 1 == ATTEMPTS => return Err(error),
                Err(_) => {
                    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                }
            }
        }
        Err(InfrastructureError::Readiness {
            resource: "neo4j".into(),
            source: Box::new(std::io::Error::other("Neo4j readiness: attempts exhausted")),
        })
    }

    async fn apply_default_seed(&mut self) -> Result<(), InfrastructureError> {
        if let Some(seed_fn) = take_user_seed(&self.user_seed) {
            let bindings = self.neo4j_bindings()?;
            seed_fn(bindings).await.map_err(map_seed_error)?;
        }
        Ok(())
    }

    async fn teardown(&mut self) -> Result<(), InfrastructureError> {
        if !self.holds_suite_ref {
            self.host = None;
            self.bolt_port = None;
            self.http_port = None;
            self.database_name.clear();
            self.namespace.clear();
            self.enterprise_database = false;
            return Ok(());
        }

        let database_name = self.database_name.clone();
        let namespace = self.namespace.clone();
        let host = self.host.clone().unwrap_or_default();
        let bolt_port = self.bolt_port.unwrap_or(NEO4J_BOLT_PORT);

        // Cleanup failures are kept and reported after the suite reference is released, so a
        // failed cleanup cannot leak the shared server or pass as a successful teardown.
        let mut cleanup_failure: Option<String> = None;
        if self.enterprise_database && !database_name.is_empty() {
            let drop_cypher = format!("DROP DATABASE `{database_name}` IF EXISTS");
            let dropped = match graph_system(host.as_str(), bolt_port).await {
                Ok(graph) => graph
                    .run(query(&drop_cypher))
                    .await
                    .map_err(|error| error.to_string()),
                Err(error) => Err(error.to_string()),
            };
            if let Err(error) = dropped {
                cleanup_failure = Some(format!(
                    "dropping Enterprise database `{database_name}` failed: {error}"
                ));
            }
        } else if !namespace.is_empty() {
            if let Err(error) =
                delete_community_namespace(host.as_str(), bolt_port, namespace.as_str()).await
            {
                cleanup_failure = Some(error);
            }
        }

        self.release_suite_reference().await?;

        self.holds_suite_ref = false;
        self.host = None;
        self.bolt_port = None;
        self.http_port = None;
        self.database_name.clear();
        self.namespace.clear();
        self.enterprise_database = false;
        match cleanup_failure {
            Some(detail) => Err(InfrastructureError::Teardown {
                resource: "neo4j".into(),
                source: Box::new(std::io::Error::other(detail)),
            }),
            None => Ok(()),
        }
    }
}

impl Neo4jResource {
    async fn release_suite_reference(&mut self) -> Result<(), InfrastructureError> {
        let mut guard = suite_neo4j_mutex().lock().await;
        let mut container_to_rm: Option<testcontainers::ContainerAsync<Neo4jImage>> = None;
        match &mut *guard {
            SuiteNeo4jState::Idle => {}
            SuiteNeo4jState::Running { refs, .. } => {
                *refs = refs.saturating_sub(1);
                if *refs == 0 {
                    let taken = std::mem::replace(&mut *guard, SuiteNeo4jState::Idle);
                    if let SuiteNeo4jState::Running { container, .. } = taken {
                        container_to_rm = Some(container);
                    }
                }
            }
        }
        drop(guard);

        if let Some(container) = container_to_rm {
            container.rm().await.map_err(Self::map_tc_err)?;
        }

        self.holds_suite_ref = false;
        self.host = None;
        self.bolt_port = None;
        self.http_port = None;
        self.database_name.clear();
        self.namespace.clear();
        self.enterprise_database = false;
        Ok(())
    }
}
