#[path = "../utilities/ascin_rehearsal/dispatch.rs"]
mod project_utilities;
mod allowances;
mod artifacts;
mod authoring;
mod bridges;
mod case_check;
mod case_manifest;
mod case_records;
mod case_facts;
mod batch_case_records;
mod chains;
mod compositions;
mod connectors;
mod contexts;
mod events;
mod flow_status;
mod git;
mod grants;
mod inventory;
mod jobs;
mod job_retirement;
mod lifetime;
mod migration;
mod native_tool;
mod objects;
mod occurrences;
mod opportunities;
mod owner_test_scope;
mod participants;
mod provision;
mod provision_recovery;
mod provision_wake;
mod production_batch;
mod batch_jobs;
use axum::Extension;
use participants::Actor;
mod capabilities;
mod receiver;
mod registry_tool;
mod release;
mod resolve;
mod retirement;
mod role_briefs;
mod revisions;
mod rollout;
mod runtime_settings;
mod mediator_log;
mod storage;
mod schema;
mod scratch_probe;
mod source_sets;
mod staging;
mod store;
mod tool_sets;
mod transfers;
mod waits;
mod worker;
mod workers;

use axum::{
    extract::{Path as UrlPath, Request, State},
    http::StatusCode,
    middleware::{self, Next},
    response::Response,
    routing::{get, put},
    Json, Router,
};
use rusqlite::Connection;
use runtime_settings::RuntimeSettings;
use serde::Deserialize;
use std::{
    fs::{self, OpenOptions},
    path::PathBuf,
    sync::{mpsc, Arc, Mutex},
};
use store::{Admission, Receipt, Tool};

#[derive(Clone)]
struct Hub {
    state: PathBuf,
    settings: RuntimeSettings,
    db: Arc<Mutex<Connection>>,
    wake: mpsc::SyncSender<()>,
    provision_wake: mpsc::SyncSender<()>,
    revision_wake: mpsc::SyncSender<()>,
    authorization: Arc<str>,
}

type HttpError = (StatusCode, String);

static VALIDATION_ONLY: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

pub(crate) fn validation_only() -> bool {
    VALIDATION_ONLY.load(std::sync::atomic::Ordering::Relaxed)
}

fn validation_requested(host: Option<&std::path::Path>, state: &std::path::Path) -> store::Result<bool> {
    if std::env::var("ASCIN_RUNTIME_VALIDATE").as_deref() == Ok("1") {
        return Ok(true);
    }
    let Some(host) = host else { return Ok(false); };
    let path = host.join("data-maintenance.json");
    if !path.exists() { return Ok(false); }
    // The enrolled protected host journal supplies a restrictive fence even
    // when an older launcher has not learned the optional environment flag.
    let record: serde_json::Value = serde_json::from_slice(&fs::read(path)?)?;
    if record["phase"] != "installed" { return Ok(false); }
    let database = state.join("coordination.sqlite");
    Ok(record["files"].as_array().is_some_and(|files| files.iter().any(|entry|
        entry["path"].as_str().is_some_and(|path| std::path::Path::new(path) == database))))
}

async fn authorize(
    State(hub): State<Hub>,
    request: Request,
    next: Next,
) -> Result<Response, StatusCode> {
    if request
        .headers()
        .get("authorization")
        .and_then(|s| s.to_str().ok())
        != Some(&hub.authorization)
    {
        return Err(StatusCode::UNAUTHORIZED);
    }
    if validation_only() && request.method() != axum::http::Method::GET
        && request.method() != axum::http::Method::HEAD {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    Ok(next.run(request).await)
}

async fn identify(
    State(hub): State<Hub>,
    mut request: Request,
    next: Next,
) -> Result<Response, StatusCode> {
    let auth = request
        .headers()
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .ok_or(StatusCode::UNAUTHORIZED)?;
    let actor = if auth == hub.authorization.as_ref() {
        Actor::Operator
    } else {
        let token = auth
            .strip_prefix("Bearer ")
            .ok_or(StatusCode::UNAUTHORIZED)?;
        Actor::authenticate(&hub.db.lock().expect("database lock"), token)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
            .ok_or(StatusCode::UNAUTHORIZED)?
    };
    if validation_only() && request.method() != axum::http::Method::GET
        && request.method() != axum::http::Method::HEAD {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    request.extensions_mut().insert(actor);
    Ok(next.run(request).await)
}

fn internal(error: impl std::fmt::Display) -> HttpError {
    eprintln!("coordination error: {error}");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        "coordination error".into(),
    )
}

async fn tools(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
) -> Result<Json<Vec<Tool>>, HttpError> {
    let db = hub.db.lock().expect("database lock");
    if let Actor::Participant(id) = actor {
        let settings = participants::settings(&db, &id).map_err(internal)?;
        return Ok(Json(
            serde_json::from_value(settings["tools"].clone()).map_err(internal)?,
        ));
    }
    Ok(Json(store::list(&db).map_err(internal)?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Call {
    expected_tool_revision: Option<String>,
    wait: Option<waits::Policy>,
    child_wait: Option<waits::ChildWait>,
    start_by_ms: Option<i64>,
    tool: String,
    job: Option<String>,
    #[serde(default)]
    input: serde_json::Value,
}

fn validate_id(id: &str) -> Result<(), HttpError> {
    if id.is_empty() || id.len() > 64 || !id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "use 1-64 letters, digits or hyphens for the request ID".into(),
        ));
    }
    Ok(())
}

async fn registry(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
) -> Result<Json<serde_json::Value>, HttpError> {
    if let Actor::Participant(id) = actor {
        let db = hub.db.lock().expect("database lock");
        let settings = participants::settings(&db, &id).map_err(internal)?;
        let receiver: String = db
            .query_row("SELECT receiver FROM participants WHERE id=?", [&id], |r| {
                r.get(0)
            })
            .map_err(internal)?;
        return Ok(Json(
            serde_json::json!({"participant":id,"receiver":receiver,"agent_roles":[settings]}),
        ));
    }
    jobs::catalog(&hub.db.lock().expect("database lock"))
        .map(Json)
        .map_err(internal)
}

async fn open_job(
    Extension(actor): Extension<Actor>,
    State(hub): State<Hub>,
    UrlPath(id): UrlPath<String>,
    Json(request): Json<jobs::DirectOpenJob>,
) -> Result<Json<jobs::JobReadback>, HttpError> {
    validate_id(&id)?;
    let mut db = hub.db.lock().expect("database lock");
    if rollout::paused(&db).map_err(internal)?
        && jobs::lookup(&db, &id).map_err(internal)?.is_none()
    {
        return Err(draining());
    }
    let opening = jobs::open_direct(&mut db, &id, request, &actor).map_err(|error| match error {
        jobs::HintError::Conflict => (StatusCode::CONFLICT, "job ID already used with different starting hints".into()),
        jobs::HintError::Forbidden => participants::forbidden(),
        jobs::HintError::Invalid(reason) => (StatusCode::BAD_REQUEST, reason.into()),
        jobs::HintError::Database(error) => internal(error),
    })?;
    match opening {
        jobs::Opening::Open(job) => jobs::readback(&db, &actor, job).map(Json).map_err(internal),
        jobs::Opening::Conflict => Err((
            StatusCode::CONFLICT,
            "job ID already used with another receiver or job type".into(),
        )),
        jobs::Opening::SourceUnavailable(reason) => Err((StatusCode::CONFLICT, reason)),
        jobs::Opening::Unbound => Err((
            StatusCode::FORBIDDEN,
            "no eligible source binding for receiver and job type".into(),
        )),
    }
}

async fn get_job(
    Extension(actor): Extension<Actor>,
    State(hub): State<Hub>,
    UrlPath(id): UrlPath<String>,
) -> Result<Json<jobs::JobReadback>, HttpError> {
    let db = hub.db.lock().expect("database lock");
    if !actor.job(&db, &id).map_err(internal)? {
        return Err(participants::forbidden());
    }
    let job = jobs::lookup(&db, &id)
        .map_err(internal)?
        .ok_or_else(|| (StatusCode::NOT_FOUND, "unknown job".into()))?;
    jobs::readback(&db, &actor, job).map(Json).map_err(internal)
}

async fn assignment(
    Extension(actor): Extension<Actor>,
    State(hub): State<Hub>,
    UrlPath(id): UrlPath<String>,
) -> Result<Json<serde_json::Value>, HttpError> {
    let db = hub.db.lock().expect("database lock");
    if !actor.receipt(&db, &id).map_err(internal)? {
        return Err(participants::forbidden());
    }
    provision::lookup(&db, &id, &hub.settings)
        .map_err(internal)?
        .map(Json)
        .ok_or_else(|| (StatusCode::NOT_FOUND, "unknown assignment".into()))
}

async fn effective_runtime_settings(State(hub): State<Hub>) -> Json<serde_json::Value> {
    Json(serde_json::json!({"applies_on": "service-restart", "settings": hub.settings}))
}

async fn get_release(
    State(hub): State<Hub>,
    UrlPath(id): UrlPath<String>,
) -> Result<Json<serde_json::Value>, HttpError> {
    release::lookup(&hub.db.lock().expect("database lock"), &id)
        .map_err(internal)?
        .map(Json)
        .ok_or_else(|| (StatusCode::NOT_FOUND, "unknown release".into()))
}

fn draining() -> HttpError {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        "hub is draining for an approved rollout".into(),
    )
}

async fn tool_revision(
    State(hub): State<Hub>,
    UrlPath(id): UrlPath<String>,
) -> Result<Json<serde_json::Value>, HttpError> {
    revisions::lookup(&hub.db.lock().expect("database lock"), &id)
        .map_err(internal)?
        .map(Json)
        .ok_or_else(|| (StatusCode::NOT_FOUND, "unknown tool revision".into()))
}

async fn tool_bindings(
    State(hub): State<Hub>,
    UrlPath(receiver): UrlPath<String>,
) -> Result<Json<Vec<serde_json::Value>>, HttpError> {
    revisions::bindings(&hub.db.lock().expect("database lock"), &receiver)
        .map(Json)
        .map_err(internal)
}

async fn tool_set(
    State(hub): State<Hub>,
    UrlPath(id): UrlPath<String>,
) -> Result<Json<serde_json::Value>, HttpError> {
    tool_sets::lookup(&hub.db.lock().expect("database lock"), &id)
        .map_err(internal)?
        .map(Json)
        .ok_or_else(|| (StatusCode::NOT_FOUND, "unknown tool set".into()))
}

async fn named_set_binding(
    State(hub): State<Hub>,
    UrlPath((receiver, name)): UrlPath<(String, String)>,
) -> Result<Json<serde_json::Value>, HttpError> {
    compositions::binding(&hub.db.lock().expect("database lock"), &receiver, &name)
        .map_err(internal)?
        .map(Json)
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                "unknown named tool-set binding".into(),
            )
        })
}

async fn tool_set_binding(
    State(hub): State<Hub>,
    UrlPath(receiver): UrlPath<String>,
) -> Result<Json<serde_json::Value>, HttpError> {
    tool_sets::binding(&hub.db.lock().expect("database lock"), &receiver)
        .map_err(internal)?
        .map(Json)
        .ok_or_else(|| (StatusCode::NOT_FOUND, "unknown tool-set binding".into()))
}

async fn submit(
    Extension(actor): Extension<Actor>,
    State(hub): State<Hub>,
    UrlPath(id): UrlPath<String>,
    Json(call): Json<Call>,
) -> Result<(StatusCode, Json<Receipt>), HttpError> {
    validate_id(&id)?;
    if let Some(revision) = &call.expected_tool_revision {
        validate_id(revision)?;
    }
    if [
        "dep-",
        "batch-op-",
        "batch-utility-case-",
        "cb-",
        "step-",
        "poll-",
        "agent-",
        "wait-",
        "set-confirm-",
    ]
    .iter()
    .any(|prefix| id.starts_with(prefix))
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "dependency invocation IDs are assigned by coordination".into(),
        ));
    }
    let result = {
        let mut db = hub.db.lock().expect("database lock");
        let tx = db.transaction().map_err(internal)?;
        let prior = store::receipt(&tx, &id).map_err(internal)?.is_some();
        let mut result = store::admit_as(
            &tx,
            &actor,
            &id,
            &call.tool,
            call.job.as_deref(),
            &call.input,
        )
        .map_err(internal)?;
        if let Admission::Accepted(receipt) = &result {
            if !prior && storage::costly(&call.tool) {
                storage::admit(&tx, &hub.state, &hub.settings.storage,
                    hub.settings.storage.admission_bytes, Some(&id))
                    .map_err(|error| (StatusCode::SERVICE_UNAVAILABLE, error.to_string()))?;
            }
            if call.expected_tool_revision.as_ref().is_some_and(|expected| {
                receipt.implementation.as_ref().map(|pin| &pin.revision) != Some(expected)
            }) {
                return Err((StatusCode::CONFLICT, "invocation requires a different approved tool revision".into()));
            }
            lifetime::deadline(&tx, &id, call.start_by_ms, prior)?;
            if call.child_wait.is_some() || (prior && call.tool == "agent.provision.v1") {
                waits::configure(&tx, &id, call.child_wait.as_ref(), prior)?;
            }
            if let Some(policy) = &call.wait {
                waits::attach(
                    &tx,
                    &actor,
                    call.job.as_deref().unwrap_or(""),
                    &id,
                    &id,
                    policy,
                )?;
            }
            if call.start_by_ms.is_some() {
                result = Admission::Accepted(
                    store::receipt(&tx, &id)
                        .map_err(internal)?
                        .ok_or_else(participants::forbidden)?,
                );
            }
            tx.commit().map_err(internal)?;
        }
        result
    };
    match result {
        Admission::Accepted(receipt) => {
            let status = if matches!(
                receipt.state.as_str(),
                "queued" | "running" | "handoff" | "waiting" | "remote-queued" | "remote-running"
            ) {
                let wake = if call.tool == "agent.provision.v1" {
                    &hub.provision_wake
                } else if receipt.implementation.is_some() {
                    &hub.revision_wake
                } else {
                    &hub.wake
                };
                let _ = wake.try_send(());
                StatusCode::ACCEPTED
            } else {
                StatusCode::OK
            };
            Ok((status, Json(receipt)))
        }
        Admission::Conflict => Err((
            StatusCode::CONFLICT,
            "ID already used for different invocation parameters".into(),
        )),
        Admission::Retired => Err((StatusCode::GONE, "invocation receipt retired; its identity cannot be reused".into())),
        Admission::Draining => Err(draining()),
        Admission::BadInput => Err((
            StatusCode::BAD_REQUEST,
            "unexpected tool input; see registered contract".into(),
        )),
        Admission::JobRequired => Err((
            StatusCode::BAD_REQUEST,
            "new invocations require a job ID".into(),
        )),
        Admission::UnknownJob => Err((StatusCode::NOT_FOUND, "unknown job".into())),
        Admission::Forbidden => Err((
            StatusCode::FORBIDDEN,
            "job does not permit tool and source operation".into(),
        )),
        Admission::Unselected => Err((
            StatusCode::SERVICE_UNAVAILABLE,
            "no approved tool revision selected for this receiver".into(),
        )),
        Admission::UnknownTool => Err((StatusCode::NOT_FOUND, "unregistered tool".into())),
    }
}

async fn lookup(
    Extension(actor): Extension<Actor>,
    State(hub): State<Hub>,
    UrlPath(id): UrlPath<String>,
) -> Result<Json<Receipt>, HttpError> {
    let db = hub.db.lock().expect("database lock");
    if !actor.receipt(&db, &id).map_err(internal)? {
        return Err(participants::forbidden());
    }
    if store::retired(&db, &id).map_err(internal)? {
        return Err((StatusCode::GONE, "invocation receipt retired; its identity cannot be reused".into()));
    }
    store::receipt(&db, &id)
        .map_err(internal)?
        .map(Json)
        .ok_or_else(|| (StatusCode::NOT_FOUND, "unknown invocation".into()))
}

fn main() -> store::Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if args.first().is_some_and(|arg| arg == "source-tool") {
        return authoring::command(&args[1..]);
    }
    if args.first().is_some_and(|arg| arg == "reclaim-batch-build") {
        return scratch_probe::reclaim_batch(&args[1..]);
    }
    if args.first().is_some_and(|arg| arg == "compose-batch-source") {
        return git::compose_command(&args[1..]);
    }
    if args.first().is_some_and(|arg| arg == "append-batch-migration") {
        return git::append_migration(&args[1..]);
    }
    if args.first().is_some_and(|arg| arg == "initialize-disposable") {
        let [_, repository, directory] = args.as_slice() else {
            return Err("expected repository and empty disposable dataset directory".into());
        };
        let repository = fs::canonicalize(repository)?;
        let directory = fs::canonicalize(directory)?;
        let path = directory.join("coordination.sqlite");
        OpenOptions::new().write(true).create_new(true).open(&path)?;
        let result = (|| -> store::Result<()> {
            let mut db = Connection::open(&path)?;
            store::initialize(&mut db, repository.to_str().ok_or("repository path must be UTF-8")?)?;
            db.execute_batch("PRAGMA wal_checkpoint(TRUNCATE); PRAGMA journal_mode=DELETE;")?;
            Ok(())
        })();
        if result.is_err() {
            fs::remove_file(path)?;
        }
        return result;
    }
    if args.len() == 1 && args[0] == "agent-provision" {
        return provision::adapter();
    }
    if args.first().is_some_and(|arg| arg == "rehearsal-store") {
        return migration::command(&args[1..]);
    }
    if args.len() == 1 && args[0] == "disposable-scratch-probe" {
        return scratch_probe::run();
    }
    serve(args)
}

#[tokio::main]
async fn serve(args: Vec<std::ffi::OsString>) -> store::Result<()> {
    if args.len() != 2 {
        return Err("usage: ascin <source-workspace> <private-state-directory>".into());
    }
    let token = std::env::var("ASCIN_TOKEN")?;
    if token.trim().is_empty() {
        return Err("set ASCIN_TOKEN to a private local token".into());
    }
    let source = fs::canonicalize(&args[0])?;
    let state = PathBuf::from(&args[1]);
    fs::create_dir_all(&state)?;
    let state = fs::canonicalize(state)?;
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(state.join("hub.lock"))?;
    fs2::FileExt::try_lock_exclusive(&lock)?;
    let host_root = std::env::var_os("ASCIN_HOST_ROOT").map(PathBuf::from);
    let validation = validation_requested(host_root.as_deref(), &state)?;
    VALIDATION_ONLY.store(validation, std::sync::atomic::Ordering::Relaxed);
    let settings = RuntimeSettings::load(host_root.as_deref().unwrap_or(&state))?;
    for dir in ["artifacts", "logs"] {
        fs::create_dir_all(state.join(dir))?;
    }
    let mut connection = Connection::open(state.join("coordination.sqlite"))?;
    store::prepare(
        &mut connection,
        source.to_str().ok_or("source path requires UTF-8")?,
        !validation,
    )?;
    if validation {
        connection.execute_batch("PRAGMA query_only=ON;")?;
    } else {
    if let Err(error)=owner_test_scope::refresh_exports(&connection,&state) {
        eprintln!("Owner exception SourceSet export needs retry: {error}");
    }
    // The exclusive dataset lock leaves no active upload from an earlier process.
    for entry in fs::read_dir(state.join("artifacts"))? {
        let entry = entry?;
        if entry
            .file_name()
            .to_string_lossy()
            .starts_with(".stage-import-")
            && entry.file_type()?.is_file()
        {
            fs::remove_file(entry.path())?;
        }
    }
    native_tool::enroll(&connection, &state)?;
    }
    let db = Arc::new(Mutex::new(connection));
    let (wake, receiver) = mpsc::sync_channel(1);
    let (revision_wake, revision_rx) = mpsc::sync_channel(2);
    let (provision_wake, provision_rx) = mpsc::sync_channel(1);
    let rollout_db = db.clone();
    let rollout_wake = wake.clone();
    let rollout_provision = provision_wake.clone();
    let rollout_state = state.clone();
    let rollout_revision = revision_wake.clone();
    let hub = Hub {
        state: state.clone(),
        settings,
        revision_wake: revision_wake.clone(),
        provision_wake,
        db: db.clone(),
        wake: wake.clone(),
        authorization: Arc::from(format!("Bearer {token}")),
    };
    if !validation {
    // The diagnostic journal never holds up a worker, Flow, or startup.
    let opportunity_project = source.clone();
    std::thread::spawn(move || opportunities::run(opportunity_project));
    let log_hub = hub.clone();
    let log_root = host_root.clone().unwrap_or_else(|| {
        if state.file_name().is_some_and(|name| name == "state") {
            state.parent().unwrap_or(&state).to_path_buf()
        } else {
            state.clone()
        }
    });
    mediator_log::initialize();
    std::thread::spawn(move || mediator_log::run(log_hub, log_root.join("logs")));
    let event_hub = hub.clone();
    std::thread::spawn(move || {
        if let Err(e) = events::run(event_hub) {
            eprintln!("packet dispatcher stopped: {e}");
            std::process::exit(1)
        }
    });
    }
    let app = Router::new()
        .route("/tool-checks/{id}", put(capabilities::require_check))
        .route("/consumer-roles/{role}", put(capabilities::expose))
        .route(
            "/grant-managers/{id}",
            put(grants::manager).delete(grants::remove_manager),
        )
        .route("/kinds/{kind}/{revision}", put(objects::register))
        .route(
            "/connectors/{receiver}/{revision}",
            put(connectors::register).delete(connectors::revoke),
        )
        .route(
            "/connectors/{receiver}/{revision}/select",
            put(connectors::select),
        )
        .route("/connectors/{receiver}/name", put(connectors::rename))
        .route(
            "/workers/{id}",
            put(workers::enroll).delete(workers::withdraw),
        )
        .route("/bridges/{id}", put(bridges::register))
        .route(
            "/connectors/{receiver}/operations/{id}",
            put(connectors::operation),
        )
        .route("/source-sets/{id}", put(source_sets::register))
        .route("/chains/{id}", put(chains::register))
        .route(
            "/chains/{chain}/participants/{participant}",
            put(chains::permit).delete(chains::revoke),
        )
        .route(
            "/dispatch-origins/{dispatcher}/{receiver}/{tool}",
            put(occurrences::origin).delete(occurrences::remove_origin),
        )
        .route(
            "/dispatch-grants/{dispatcher}/{worker}",
            put(occurrences::permit).delete(occurrences::revoke),
        )
        .route("/participants/{id}", put(participants::enroll))
        .route("/tool-revisions/{id}", get(tool_revision))
        .route("/tool-bindings/{receiver}", get(tool_bindings))
        .route("/tool-sets/{id}", get(tool_set))
        .route("/tool-set-bindings/{receiver}", get(tool_set_binding))
        .route(
            "/tool-set-bindings/{receiver}/{name}",
            get(named_set_binding),
        )
        .route("/receivers/{receiver}/credential", put(receiver::enroll))
        .route("/releases/{id}", get(get_release))
        .route("/runtime-settings", get(effective_runtime_settings))
        .layer(middleware::from_fn_with_state(hub.clone(), authorize))
        .route("/grants", get(grants::list))
        .route("/grant-managers", get(grants::managers))
        .route("/grants/{id}", put(grants::grant).delete(grants::revoke))
        .route(
            "/grant-requests/{id}",
            put(grants::request).get(grants::lookup),
        )
        .route("/grant-requests/{id}/decision", put(grants::decision))
        .route("/kinds", get(objects::kinds))
        .route("/objects", get(objects::list))
        .route("/objects/{id}", get(objects::get).put(objects::put))
        .route(
            "/occurrences/{id}",
            put(occurrences::start).get(occurrences::get),
        )
        .route("/occurrences/{id}/continue", put(occurrences::resume))
        .route("/mediator-log-settings", get(mediator_log::settings))
        .route("/mediator-log-events/{id}", put(mediator_log::flow_event))
        .route("/occurrences/{id}/case-fact", put(case_facts::attest))
        .route("/jobs/{job}/messages/{id}", put(events::send))
        .route("/jobs/{job}/messages", get(events::history))
        .route("/jobs/{job}/latest/{topic}", get(events::latest))
        .route(
            "/jobs/{job}/subscriptions/{id}",
            put(events::subscribe).delete(events::unsubscribe),
        )
        .route("/jobs/{job}/waits/{id}", put(waits::join).get(waits::get))
        .route("/jobs/{job}/waits/{id}/{action}", put(waits::act))
        .route("/jobs/{job}/schedules/{id}", put(events::schedule))
        .route("/resolve/invocations", get(resolve::calls))
        .route("/resolve/causes/{id}", get(resolve::cause))
        .route("/resolve/uses/{id}", get(resolve::uses))
        .route("/resolve/receivers/{receiver}", get(connectors::resolve))
        .route("/resolve/actions/{job}", get(resolve::actions))
        .route("/resolve/batch-utilities", get(production_batch::utilities))
        .route("/resolve/batch-utility-proposals/{case}", get(production_batch::utility_proposal))
        .route("/resolve/role-briefs", get(role_briefs::resolve))
        .route("/migration-previews/{id}", put(inventory::preview))
        .route("/migration-previews/{id}/apply", put(inventory::apply))
        .route("/bridges/{link}/exports/{id}", put(transfers::export))
        .route("/bridges/{link}/requests/{id}", put(transfers::request))
        .route("/bridges/{link}/offers/{id}", put(transfers::offer))
        .route(
            "/jobs/{job}/retentions/{reference}",
            put(transfers::retain).delete(transfers::release),
        )
        .route("/jobs/{job}/chains/{id}", put(chains::start))
        .route("/chain-runs/{id}", get(chains::get))
        .route("/hub", get(bridges::local))
        .route(
            "/disposable-scratch/{issue}",
            get(scratch_probe::host).put(scratch_probe::cleanup),
        )
        .route("/disposable-scratch/{issue}/{id}", get(scratch_probe::retained_build))
        .route("/production-eligibility/{issue}", put(production_batch::eligible).get(production_batch::issue_batches))
        .route("/batch-placements/{issue}", put(batch_jobs::place).get(batch_jobs::choices))
        .route("/flow-status/{issue}", get(flow_status::inspect))
        .route("/batch-jobs/{id}", get(batch_jobs::inspect))
        .route("/batch-splits/{issue}", put(batch_jobs::split))
        .route("/batch-followups/{issue}", put(batch_jobs::propose_split))
        .route("/batch-followup-child/{id}", get(batch_jobs::followup_child))
        .route("/batch-followup-queue", put(batch_jobs::advance_followup))
        .route("/batch-jobs/{id}/revise", put(batch_jobs::revise))
        .route("/jobs/{id}/release-manifests", get(batch_jobs::job_manifests))
        .route("/production-batch-queue", put(production_batch::advance))
        .route("/production-batches/{id}/test-scope/{issue}/{criterion}", get(owner_test_scope::inspect))
        .route("/production-batches/{id}/test-scope/{decision}", put(owner_test_scope::approve))
        .route("/owner-test-policies/{issue}/{policy}/revoke", put(owner_test_scope::revoke))
        .route("/production-batches", get(production_batch::source_history))
        .route("/production-batches/{id}", put(production_batch::admit).get(production_batch::get))
        .route("/production-batches/{id}/utility-dependencies/{tool}", put(production_batch::update_utility_dependencies))
        .route("/production-batches/{id}/recovery/{request}", put(production_batch::retry_recovery))
        .route("/production-batches/{id}/source-disposition/{delta}/resolution/{request}", put(production_batch::resolve_source_delta))
        .route("/production-batches/{id}/cleanup/{request}", put(production_batch::retry_cleanup))
        .route("/production-batches/{id}/acceptance/{issue}/{request}", put(production_batch::retry_acceptance))
        .route("/registry", get(registry))
        .route("/tools", get(tools))
        .route("/assignments/{id}", get(assignment))
        .route(
            "/assignments/{id}/continue/{request}",
            put(allowances::resume),
        )
        .route("/handoffs/{call}/{recipient}", put(participants::handoff))
        .route("/invocations/{id}/timing", get(lifetime::timing))
        .route("/invocations/{id}/cancel", put(lifetime::cancel_call))
        .route("/jobs/{id}/cancel", put(lifetime::cancel_job).get(lifetime::job_cancellation))
        .route("/jobs/{id}", put(open_job).get(get_job))
        .route("/invocations/{id}", put(submit).get(lookup))
        .layer(middleware::from_fn_with_state(hub.clone(), identify))
        .route("/workers/{id}/presence", put(workers::presence))
        .route("/workers/{id}/claims/{request}", put(workers::claim))
        .route("/workers/{id}/outcomes/{request}", put(workers::report))
        .route("/workers/{id}/revisions/{revision}", get(workers::code))
        .route(
            "/receivers/{receiver}/connectors",
            get(connectors::bindings),
        )
        .route(
            "/receivers/{receiver}/connectors/{revision}/health",
            put(connectors::report),
        )
        .route("/bridges/{id}/outbox", get(bridges::outbox))
        .route("/bridges/{id}/inbox", put(bridges::receive))
        .route("/bridges/{id}/ack", put(bridges::ack))
        .route(
            "/bridges/{link}/transfers",
            get(transfers::outgoing).put(transfers::accept),
        )
        .route(
            "/bridges/{link}/transfers/{id}/content",
            get(transfers::content)
                .put(transfers::upload)
                .layer(axum::extract::DefaultBodyLimit::max(16 * 1024 * 1024)),
        )
        .route("/bridges/{link}/requests", get(transfers::pending))
        .route("/bridges/{link}/pull", put(transfers::pull))
        .route("/bridges/{link}/transfer-acks", put(transfers::ack))
        .route("/receivers/{receiver}/binding", get(receiver::binding))
        .route(
            "/receivers/{receiver}/bindings/{name}",
            get(receiver::named_binding),
        )
        .route(
            "/receivers/{receiver}/claim",
            axum::routing::post(receiver::claim),
        )
        .route("/receivers/{receiver}/outcomes/{id}", put(receiver::report))
        .route("/receivers/{receiver}/status/{issue}", put(flow_status::publish))
        .with_state(hub.clone());
    let port: u16 = std::env::var("ASCIN_PORT")
        .unwrap_or_else(|_| "0".into())
        .parse()?;
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port)).await?;
    if !validation {
    let cleanup_hub = hub.clone();
    std::thread::spawn(move || provision_wake::run(cleanup_hub));
    let provision_rx = Arc::new(Mutex::new(provision_rx));
    for _ in 0..settings.worker_count {
        let hub = hub.clone();
        let rx = provision_rx.clone();
        std::thread::spawn(move || {
            if let Err(err) = provision::run(hub, rx) {
                eprintln!("provisioning worker stopped: {err}");
                std::process::exit(1);
            }
        });
    }
    let revision_rx = Arc::new(Mutex::new(revision_rx));
    for _ in 0..2 {
        let db = db.clone();
        let rx = revision_rx.clone();
        let state = state.clone();
        std::thread::spawn(move || {
            if let Err(err) = worker::run(db, rx, state, true) {
                eprintln!("tool revision worker stopped: {err}");
                std::process::exit(1);
            }
        });
    }
    std::thread::spawn(move || {
        if let Err(err) = worker::run(db, Arc::new(Mutex::new(receiver)), state, false) {
            eprintln!("worker stopped: {err}");
            std::process::exit(1);
        }
    });
    std::thread::spawn(move || {
        if let Err(err) = rollout::run(
            rollout_db,
            rollout_wake,
            rollout_provision,
            rollout_revision,
            rollout_state,
            host_root,
        ) {
            eprintln!("rollout worker stopped: {err}");
            std::process::exit(1);
        }
    });
    }
    println!("http://{}", listener.local_addr()?);
    axum::serve(listener, app).await?;
    Ok(())
}
