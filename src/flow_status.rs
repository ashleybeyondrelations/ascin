//! Replaceable, bounded Flow observations; polling never admits an invocation.
use crate::{internal, participants::{self, Actor}, receiver, validate_id, HttpError, Hub};
use axum::{extract::{Path, State}, http::{HeaderMap, StatusCode}, Extension, Json};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

pub(crate) const TOOL: &str = "flow.status.compact.v1";
const MAX_SUMMARY_BYTES: usize = 16 * 1024 - 128; // Leave room for the revision envelope.

pub(crate) fn digest(value: &Value) -> String {
    format!("{:x}", Sha256::digest(value.to_string().as_bytes()))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Observation { job: String, summary: Value }

fn save(db: &Connection, receiver: &str, issue: &str, request: &Observation) -> Result<Value, HttpError> {
    validate_id(issue)?;
    // A receiver credential is not authority over another receiver's job.
    let permitted: bool = db.query_row("SELECT EXISTS(SELECT 1 FROM calls c JOIN jobs j ON j.id=c.job
        WHERE c.id=?1 AND c.job=?2 AND c.tool='flow.start.v1' AND j.receiver=?3)",
        params![issue, request.job, receiver], |r| r.get(0)).map_err(internal)?;
    if receiver != "flow" || !permitted { return Err(participants::forbidden()); }
    let summary = &request.summary;
    if summary["schema"] != "flow.status.compact.v1" || summary["id"] != issue || !summary.is_object()
        || summary.get("observation_revision").is_some() || summary.to_string().len() > MAX_SUMMARY_BYTES {
        return Err((StatusCode::BAD_REQUEST, "expected a bounded compact Flow status".into()));
    }
    let revision = digest(summary);
    db.execute("INSERT INTO compact_flow_status VALUES(?1,?2,?3,?4,unixepoch()*1000)
        ON CONFLICT(issue) DO UPDATE SET revision=excluded.revision,summary=excluded.summary,
        touched_ms=excluded.touched_ms WHERE compact_flow_status.revision<>excluded.revision",
        params![issue, request.job, revision, summary.to_string()]).map_err(internal)?;
    Ok(json!({"issue":issue,"observation_revision":revision}))
}

pub async fn publish(State(hub): State<Hub>, Path((receiver, issue)): Path<(String,String)>,
    headers: HeaderMap, Json(request): Json<Observation>) -> Result<Json<Value>, HttpError> {
    let db = hub.db.lock().expect("database lock");
    receiver::authenticate(&db, &receiver, &headers)?;
    if crate::rollout::paused(&db).map_err(internal)? { return Err(crate::draining()); }
    save(&db, &receiver, &issue, &request).map(Json)
}

pub async fn inspect(State(hub): State<Hub>, Extension(actor): Extension<Actor>,
    Path(issue): Path<String>) -> Result<Json<Value>, HttpError> {
    validate_id(&issue)?;
    let db = hub.db.lock().expect("database lock");
    let record: Option<(String,String,String)> = db.query_row(
        "SELECT job,revision,summary FROM compact_flow_status WHERE issue=?", [&issue],
        |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional().map_err(internal)?;
    let Some((job, revision, body)) = record else {
        return Err((StatusCode::NOT_FOUND, "compact Flow status is not published yet".into()));
    };
    if !actor.job(&db, &job).map_err(internal)? { return Err(participants::forbidden()); }
    let mut summary: Value = serde_json::from_str(&body).map_err(internal)?;
    summary["observation_revision"] = json!(revision);
    Ok(Json(summary))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn unchanged_observation_is_one_row_and_wrong_receiver_cannot_publish() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE jobs(id TEXT PRIMARY KEY,receiver TEXT);
            CREATE TABLE calls(id TEXT PRIMARY KEY,job TEXT,tool TEXT);
            INSERT INTO jobs VALUES('owner-job','flow'),('other-job','other');
            INSERT INTO calls VALUES('case-one','owner-job','flow.start.v1'),('other-case','other-job','flow.start.v1');").unwrap();
        db.execute_batch(include_str!("bounded_status.sql")).unwrap();
        let mut request = Observation { job:"owner-job".into(), summary:json!({"schema":TOOL,"id":"case-one","state":"waiting"}) };
        let first = save(&db,"flow","case-one",&request).unwrap();
        let changes = db.total_changes();
        for _ in 0..1000 { assert_eq!(save(&db,"flow","case-one",&request).unwrap(), first); }
        assert_eq!(db.total_changes(),changes);
        assert_eq!(db.query_row("SELECT count(*) FROM compact_flow_status",[],|r| r.get::<_,i64>(0)).unwrap(),1);
        request.summary["state"] = json!("running");
        assert_ne!(save(&db,"flow","case-one",&request).unwrap(),first);
        assert_eq!(save(&db,"other","case-one",&request).unwrap_err().0,StatusCode::FORBIDDEN);
        request.job="other-job".into(); request.summary["id"]=json!("other-case");
        assert_eq!(save(&db,"flow","other-case",&request).unwrap_err().0,StatusCode::FORBIDDEN);
        request.job="owner-job".into(); request.summary["id"]=json!("case-one");
        request.summary["detail"]=json!("x".repeat(16384));
        assert_eq!(save(&db,"flow","case-one",&request).unwrap_err().0,StatusCode::BAD_REQUEST);
    }
}
