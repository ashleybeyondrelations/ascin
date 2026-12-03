use crate::{
    internal,
    participants::{forbidden, Actor},
    validate_id, HttpError, Hub,
};
use axum::{
    extract::{Path, State},
    http::StatusCode,
    Extension, Json,
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Authority {
    registration_kind: Option<String>,
    input: Option<Value>,
    participant: String,
    role: String,
    receiver: String,
    tool: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    recipient: String,
    tool: String,
    job: Option<String>,
    input: Option<Value>,
    expires: Option<i64>,
    #[serde(default)]
    single_use: bool,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Decision {
    approve: bool,
}

fn writable(db: &Connection) -> Result<(), HttpError> {
    if crate::rollout::paused(db).map_err(internal)? {
        Err(crate::draining())
    } else {
        Ok(())
    }
}

pub async fn manager(
    State(hub): State<Hub>,
    Path(id): Path<String>,
    Json(req): Json<Authority>,
) -> Result<StatusCode, HttpError> {
    validate_id(&id)?;
    let db = hub.db.lock().expect("database lock");
    writable(&db)?;
    if let Some(kind) = req.registration_kind.as_deref() {
        if req.tool != "registry.register.v1"
            || req.input.is_some()
            || !matches!(kind, "tool-check" | "consumer-role")
        {
            return Err(forbidden());
        }
    } else if req.tool == "registry.register.v1" && req.input.is_none() {
        return Err(forbidden());
    }
    let changed=db.execute("INSERT INTO grant_managers(id,participant,role,receiver,tool,input,registration_kind)
        SELECT ?1,?2,?3,?4,?5,?6,?7 FROM receiver_bindings b JOIN agent_roles r ON r.id=?3 AND r.job_type=b.job_type AND r.source_set=b.source_set
        JOIN job_actions a ON a.job_type=b.job_type AND a.tool=?5 JOIN participants p ON p.id=?2 WHERE b.receiver=?4
        ON CONFLICT(id) DO UPDATE SET id=excluded.id WHERE participant=?2 AND role=?3 AND receiver=?4 AND tool=?5 AND input IS ?6 AND registration_kind IS ?7 AND active=1",
        params![id,req.participant,req.role,req.receiver,req.tool,req.input.map(|v|v.to_string()),req.registration_kind]).map_err(internal)?;
    if changed == 0 {
        return Err((
            StatusCode::CONFLICT,
            "unknown scope or conflicting authority".into(),
        ));
    }
    Ok(StatusCode::NO_CONTENT)
}
pub async fn remove_manager(
    State(hub): State<Hub>,
    Path(id): Path<String>,
) -> Result<StatusCode, HttpError> {
    let db = hub.db.lock().expect("database lock");
    writable(&db)?;
    if db
        .execute("UPDATE grant_managers SET active=0 WHERE id=?", [id])
        .map_err(internal)?
        == 0
    {
        return Err(forbidden());
    }
    Ok(StatusCode::NO_CONTENT)
}

/// Inspect only the caller's existing delegated grant authority.
pub async fn managers(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
) -> Result<Json<Vec<Value>>, HttpError> {
    let db = hub.db.lock().expect("database lock");
    visible_managers(&db, &actor).map(Json)
}

fn visible_managers(db: &Connection, actor: &Actor) -> Result<Vec<Value>, HttpError> {
    let participant = match actor {
        Actor::Participant(id) => Some(id.as_str()),
        Actor::Operator => None,
        Actor::Assignment(_) => return Err(forbidden()),
    };
    let mut stmt = db.prepare("SELECT id,participant,role,receiver,tool,input,registration_kind,active
        FROM grant_managers WHERE (?1 IS NULL OR participant=?1) ORDER BY id").map_err(internal)?;
    let rows = stmt.query_map([participant], |r| Ok(json!({
        "id":r.get::<_,String>(0)?, "participant":r.get::<_,String>(1)?,
        "role":r.get::<_,String>(2)?, "receiver":r.get::<_,String>(3)?,
        "tool":r.get::<_,String>(4)?, "input":r.get::<_,Option<String>>(5)?
            .map(|raw| serde_json::from_str::<Value>(&raw)).transpose()
            .map_err(|_| rusqlite::Error::InvalidQuery)?,
        "registration_kind":r.get::<_,Option<String>>(6)?, "active":r.get::<_,bool>(7)?
    }))).map_err(internal)?;
    rows.collect::<rusqlite::Result<Vec<_>>>().map_err(internal)
}

#[cfg(test)]
mod manager_read_tests {
    use super::*;

    #[test]
    fn delegated_authority_reads_are_actor_scoped_and_read_only() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch("CREATE TABLE grant_managers(id TEXT,participant TEXT,role TEXT,receiver TEXT,
            tool TEXT,input TEXT,registration_kind TEXT,active INTEGER);
            INSERT INTO grant_managers VALUES('one','owner','monitor.v1','local','maintenance.deploy.v1',NULL,NULL,1),
                ('two','neighbor','monitor.v1','other','maintenance.deploy.v1',NULL,NULL,1);").unwrap();
        let before = db.total_changes();
        let own = visible_managers(&db, &Actor::Participant("owner".into())).unwrap();
        assert_eq!(own.len(), 1);
        assert_eq!(own[0]["participant"], "owner");
        assert!(visible_managers(&db, &Actor::Participant("unrelated".into())).unwrap().is_empty());
        assert!(visible_managers(&db, &Actor::Assignment("worker".into())).is_err());
        assert_eq!(visible_managers(&db, &Actor::Operator).unwrap().len(), 2);
        assert_eq!(db.total_changes(), before);
    }
}

fn authority(
    db: &Connection,
    actor: &Actor,
    recipient: &str,
    tool: &str,
    input: Option<&str>,
) -> Result<Option<String>, HttpError> {
    match actor {
        Actor::Operator => Ok(None),
        Actor::Participant(id) if id != recipient => {
            let reference:Option<String>=db.query_row("SELECT m.id FROM grant_managers m JOIN participants p ON p.role=m.role AND p.receiver=m.receiver
                WHERE m.participant=? AND m.active=1 AND p.id=? AND m.tool=? AND (m.input IS NULL OR m.input=?4)
                AND (m.registration_kind IS NULL OR (m.registration_kind=json_extract(?4,'$.kind')
                 AND (m.registration_kind<>'consumer-role' OR json_extract(?4,'$.definition.receiver')=m.receiver))) ORDER BY m.id LIMIT 1",params![id,recipient,tool,input],|r|r.get(0)).optional().map_err(internal)?;
            reference.map(Some).ok_or_else(forbidden)
        }
        _ => Err(forbidden()),
    }
}
fn issue(db: &Connection, id: &str, actor: &Actor, s: &Spec) -> Result<(), HttpError> {
    if matches!(s.tool.as_str(), "registry.register.v1" | "case.publish.v1") && s.input.is_none() {
        return Err(forbidden());
    }
    let input = s.input.as_ref().map(Value::to_string);
    let manager = authority(db, actor, &s.recipient, &s.tool, input.as_deref())?;
    let eligible:bool=db.query_row("SELECT EXISTS(SELECT 1 FROM participants p JOIN agent_roles r ON r.id=p.role
        JOIN job_actions a ON a.job_type=r.job_type AND a.tool=?2 WHERE p.id=?1 AND
        (?3 IS NULL OR EXISTS(SELECT 1 FROM jobs j WHERE j.id=?3 AND j.owner=p.id AND j.job_type=r.job_type AND j.receiver=p.receiver)))",
        params![s.recipient,s.tool,s.job],|r|r.get(0)).map_err(internal)?;
    if !eligible {
        return Err(forbidden());
    }
    let changed=db.execute("INSERT INTO grants(id,recipient,tool,job,input,expires,single_use,issued_by,authority) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)
        ON CONFLICT(id) DO UPDATE SET id=excluded.id WHERE recipient=?2 AND tool=?3 AND job IS ?4 AND input IS ?5 AND expires IS ?6 AND single_use=?7 AND issued_by=?8 AND authority IS ?9",
        params![id,s.recipient,s.tool,s.job,input,s.expires,s.single_use,actor.label(),manager]).map_err(internal)?;
    if changed == 0 {
        return Err((StatusCode::CONFLICT, "grant ID already bound".into()));
    }
    Ok(())
}
pub async fn grant(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(id): Path<String>,
    Json(s): Json<Spec>,
) -> Result<StatusCode, HttpError> {
    validate_id(&id)?;
    let db = hub.db.lock().expect("database lock");
    writable(&db)?;
    issue(&db, &id, &actor, &s)?;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn revoke(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(id): Path<String>,
) -> Result<StatusCode, HttpError> {
    let db = hub.db.lock().expect("database lock");
    writable(&db)?;
    let (who, tool, input): (String, String, Option<String>) = db
        .query_row(
            "SELECT recipient,tool,input FROM grants WHERE id=?",
            [&id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(internal)?
        .ok_or_else(forbidden)?;
    authority(&db, &actor, &who, &tool, input.as_deref())?;
    db.execute(
        "UPDATE grants SET revoked_by=coalesce(revoked_by,?) WHERE id=?",
        params![actor.label(), id],
    )
    .map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}
pub async fn list(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
) -> Result<Json<Vec<Value>>, HttpError> {
    let db = hub.db.lock().expect("database lock");
    let mut stmt=db.prepare("SELECT id,recipient,tool,job,input,expires,single_use,issued_by,authority,revoked_by,used_by FROM grants ORDER BY id").map_err(internal)?;
    let rows=stmt.query_map([],|r|Ok(json!({"id":r.get::<_,String>(0)?,"recipient":r.get::<_,String>(1)?,"tool":r.get::<_,String>(2)?,"job":r.get::<_,Option<String>>(3)?,"input":r.get::<_,Option<String>>(4)?.map(|s|serde_json::from_str::<Value>(&s)).transpose().map_err(|_|rusqlite::Error::InvalidQuery)?,"expires":r.get::<_,Option<i64>>(5)?,"single_use":r.get::<_,bool>(6)?,"issued_by":r.get::<_,String>(7)?,"authority":r.get::<_,Option<String>>(8)?,"revoked_by":r.get::<_,Option<String>>(9)?,"used_by":r.get::<_,Option<String>>(10)?}))).map_err(internal)?;
    let mut visible = Vec::new();
    for row in rows {
        let row = row.map_err(internal)?;
        let who = row["recipient"].as_str().unwrap();
        if matches!(&actor,Actor::Participant(id) if id==who)
            || authority(
                &db,
                &actor,
                who,
                row["tool"].as_str().unwrap(),
                row.get("input")
                    .filter(|v| !v.is_null())
                    .map(Value::to_string)
                    .as_deref(),
            )
            .is_ok()
        {
            visible.push(row)
        }
    }
    Ok(Json(visible))
}

pub fn eligible(
    db: &Connection,
    actor: &Actor,
    job: &str,
    tool: &str,
    input: &Value,
    call: &str,
) -> rusqlite::Result<Option<String>> {
    let p = match actor {
        Actor::Participant(p) => p.clone(),
        Actor::Assignment(a) => {
            let owner:Option<String>=db.query_row("SELECT j.owner FROM calls c JOIN assignments a ON a.invocation=c.id JOIN jobs j ON j.id=c.job JOIN participants p ON p.id=j.owner AND p.role=json_extract(a.settings,'$.id') WHERE c.id=?1 AND (c.job=?2 OR EXISTS(SELECT 1 FROM assignment_context ctx WHERE ctx.assignment=c.id AND ctx.job=?2)) AND c.state='running' AND EXISTS(SELECT 1 FROM json_each(a.settings,'$.tools') WHERE json_extract(value,'$.id')=?3)",params![a,job,tool],|r|r.get(0)).optional()?;
            let Some(owner) = owner else { return Ok(None) };
            owner
        }
        Actor::Operator => return Ok(None),
    };
    db.query_row("SELECT g.id FROM grants g JOIN jobs j ON j.owner=g.recipient WHERE j.id=?1 AND g.recipient=?2 AND g.tool=?3 AND (g.job IS NULL OR g.job=?1)
        AND (g.input IS NULL OR g.input=?4) AND g.revoked_by IS NULL AND (g.expires IS NULL OR g.expires>unixepoch()) AND (g.used_by IS NULL OR g.used_by=?5)
        ORDER BY g.single_use,g.id LIMIT 1",params![job,p,tool,input.to_string(),call],|r|r.get(0)).optional()
}

pub async fn request(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(id): Path<String>,
    Json(s): Json<Spec>,
) -> Result<StatusCode, HttpError> {
    validate_id(&id)?;
    let db = hub.db.lock().expect("database lock");
    writable(&db)?;
    if !matches!(&actor,Actor::Participant(p) if *p==s.recipient)
        || !actor
            .job(&db, s.job.as_deref().unwrap_or(""))
            .map_err(internal)?
    {
        return Err(forbidden());
    }
    let spec = serde_json::to_string(&s).map_err(internal)?;
    if db.execute("INSERT INTO grant_requests(id,recipient,spec) VALUES(?1,?2,?3) ON CONFLICT(id) DO UPDATE SET id=excluded.id WHERE recipient=?2 AND spec=?3",params![id,s.recipient,spec]).map_err(internal)?==0{return Err((StatusCode::CONFLICT,"request ID already used".into()))}
    Ok(StatusCode::NO_CONTENT)
}
pub async fn decision(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(id): Path<String>,
    Json(d): Json<Decision>,
) -> Result<StatusCode, HttpError> {
    let mut db = hub.db.lock().expect("database lock");
    let tx = db.transaction().map_err(internal)?;
    writable(&tx)?;
    let raw: String = tx
        .query_row("SELECT spec FROM grant_requests WHERE id=?", [&id], |r| {
            r.get(0)
        })
        .optional()
        .map_err(internal)?
        .ok_or_else(forbidden)?;
    let s: Spec = serde_json::from_str(&raw).map_err(internal)?;
    authority(
        &tx,
        &actor,
        &s.recipient,
        &s.tool,
        s.input.as_ref().map(Value::to_string).as_deref(),
    )?;
    let decision = if d.approve { "approved" } else { "declined" };
    if tx.execute("UPDATE grant_requests SET decision=?1,decided_by=?2 WHERE id=?3 AND (decision IS NULL OR(decision=?1 AND decided_by=?2))",params![decision,actor.label(),id]).map_err(internal)?==0{return Err((StatusCode::CONFLICT,"decision already recorded".into()))}
    if d.approve {
        issue(&tx, &id, &actor, &s)?;
    }
    tx.commit().map_err(internal)?;
    Ok(StatusCode::NO_CONTENT)
}
pub async fn lookup(
    State(hub): State<Hub>,
    Extension(actor): Extension<Actor>,
    Path(id): Path<String>,
) -> Result<Json<Value>, HttpError> {
    let db = hub.db.lock().expect("database lock");
    let (raw, decision, by): (String, Option<String>, Option<String>) = db
        .query_row(
            "SELECT spec,decision,decided_by FROM grant_requests WHERE id=?",
            [&id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()
        .map_err(internal)?
        .ok_or_else(forbidden)?;
    let s: Spec = serde_json::from_str(&raw).map_err(internal)?;
    if !matches!(&actor,Actor::Participant(p) if p==&s.recipient) {
        authority(
            &db,
            &actor,
            &s.recipient,
            &s.tool,
            s.input.as_ref().map(Value::to_string).as_deref(),
        )?;
    }
    Ok(Json(
        json!({"id":id,"spec":s,"decision":decision,"decided_by":by}),
    ))
}
