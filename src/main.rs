mod authoring;
mod git;
mod jobs;
mod migration;
mod provision;
mod receiver;
mod release;
mod retirement;
mod revisions;
mod rollout;
mod store;
mod tool_sets;
mod worker;

use axum::{
    extract::{Path as UrlPath, Request, State},
    http::StatusCode,
    middleware::{self, Next},
    response::Response,
    routing::{get, put},
    Json, Router,
};
use rusqlite::Connection;
use serde::Deserialize;
use std::{
    fs::{self, OpenOptions},
    path::PathBuf,
    sync::{mpsc, Arc, Mutex},
};
use store::{Admission, Receipt, Tool};

#[derive(Clone)]
struct Hub {
    db: Arc<Mutex<Connection>>,
    wake: mpsc::SyncSender<()>,
    provision_wake: mpsc::SyncSender<()>,
    revision_wake: mpsc::SyncSender<()>,
    authorization: Arc<str>,
}

type HttpError = (StatusCode, String);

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
    Ok(next.run(request).await)
}

fn internal(error: impl std::fmt::Display) -> HttpError {
    eprintln!("coordination error: {error}");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        "coordination error".into(),
    )
}

async fn tools(State(hub): State<Hub>) -> Result<Json<Vec<Tool>>, HttpError> {
    let db = hub.db.lock().expect("database lock");
    Ok(Json(store::list(&db).map_err(internal)?))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Call {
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

async fn registry(State(hub): State<Hub>) -> Result<Json<serde_json::Value>, HttpError> {
    jobs::catalog(&hub.db.lock().expect("database lock"))
        .map(Json)
        .map_err(internal)
}

async fn open_job(
    State(hub): State<Hub>,
    UrlPath(id): UrlPath<String>,
    Json(request): Json<jobs::OpenJob>,
) -> Result<Json<jobs::Job>, HttpError> {
    validate_id(&id)?;
    let mut db = hub.db.lock().expect("database lock");
    if rollout::paused(&db).map_err(internal)?
        && jobs::lookup(&db, &id).map_err(internal)?.is_none()
    {
        return Err(draining());
    }
    match jobs::open(&mut db, &id, &request).map_err(internal)? {
        jobs::Opening::Open(job) => Ok(Json(job)),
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
    State(hub): State<Hub>,
    UrlPath(id): UrlPath<String>,
) -> Result<Json<jobs::Job>, HttpError> {
    jobs::lookup(&hub.db.lock().expect("database lock"), &id)
        .map_err(internal)?
        .map(Json)
        .ok_or_else(|| (StatusCode::NOT_FOUND, "unknown job".into()))
}

async fn assignment(
    State(hub): State<Hub>,
    UrlPath(id): UrlPath<String>,
) -> Result<Json<serde_json::Value>, HttpError> {
    provision::lookup(&hub.db.lock().expect("database lock"), &id)
        .map_err(internal)?
        .map(Json)
        .ok_or_else(|| (StatusCode::NOT_FOUND, "unknown assignment".into()))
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
    State(hub): State<Hub>,
    UrlPath(id): UrlPath<String>,
    Json(call): Json<Call>,
) -> Result<(StatusCode, Json<Receipt>), HttpError> {
    validate_id(&id)?;
    if id.starts_with("dep-") {
        return Err((
            StatusCode::BAD_REQUEST,
            "dependency invocation IDs are assigned by coordination".into(),
        ));
    }
    let result = store::admit(
        &hub.db.lock().expect("database lock"),
        &id,
        &call.tool,
        call.job.as_deref(),
        &call.input,
    )
    .map_err(internal)?;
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
    State(hub): State<Hub>,
    UrlPath(id): UrlPath<String>,
) -> Result<Json<Receipt>, HttpError> {
    let db = hub.db.lock().expect("database lock");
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
    if args.len() == 1 && args[0] == "agent-provision" {
        return provision::adapter();
    }
    if args.first().is_some_and(|arg| arg == "rehearsal-store") {
        return migration::command(&args[1..]);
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
    for dir in ["artifacts", "logs"] {
        fs::create_dir_all(state.join(dir))?;
    }
    let mut connection = Connection::open(state.join("coordination.sqlite"))?;
    store::initialize(
        &mut connection,
        source.to_str().ok_or("source path requires UTF-8")?,
    )?;
    let db = Arc::new(Mutex::new(connection));
    let (wake, receiver) = mpsc::sync_channel(1);
    let (revision_wake, revision_rx) = mpsc::sync_channel(2);
    let (provision_wake, provision_rx) = mpsc::sync_channel(1);
    let rollout_db = db.clone();
    let rollout_wake = wake.clone();
    let rollout_provision = provision_wake.clone();
    let rollout_state = state.clone();
    let host_root = std::env::var_os("ASCIN_HOST_ROOT").map(PathBuf::from);
    let rollout_revision = revision_wake.clone();
    let hub = Hub {
        revision_wake: revision_wake.clone(),
        provision_wake,
        db: db.clone(),
        wake: wake.clone(),
        authorization: Arc::from(format!("Bearer {token}")),
    };
    let app = Router::new()
        .route("/assignments/{id}", get(assignment))
        .route("/tools", get(tools))
        .route("/tool-revisions/{id}", get(tool_revision))
        .route("/tool-bindings/{receiver}", get(tool_bindings))
        .route("/tool-sets/{id}", get(tool_set))
        .route("/tool-set-bindings/{receiver}", get(tool_set_binding))
        .route("/receivers/{receiver}/credential", put(receiver::enroll))
        .route("/registry", get(registry))
        .route("/releases/{id}", get(get_release))
        .route("/jobs/{id}", put(open_job).get(get_job))
        .route("/invocations/{id}", put(submit).get(lookup))
        .layer(middleware::from_fn_with_state(hub.clone(), authorize))
        .route("/receivers/{receiver}/binding", get(receiver::binding))
        .route(
            "/receivers/{receiver}/claim",
            axum::routing::post(receiver::claim),
        )
        .route("/receivers/{receiver}/outcomes/{id}", put(receiver::report))
        .with_state(hub);
    let port: u16 = std::env::var("ASCIN_PORT")
        .unwrap_or_else(|_| "0".into())
        .parse()?;
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port)).await?;
    let provision_db = db.clone();
    let provision_state = state.clone();
    std::thread::spawn(move || {
        if let Err(err) = provision::run(
            provision_db,
            provision_rx,
            wake,
            revision_wake,
            provision_state,
        ) {
            eprintln!("provisioning worker stopped: {err}");
            std::process::exit(1);
        }
    });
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
    println!("http://{}", listener.local_addr()?);
    axum::serve(listener, app).await?;
    Ok(())
}
