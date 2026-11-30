use crate::{
    revisions,
    store::{Result, Work},
};
use rusqlite::{params, Connection};
use serde::Deserialize;
use serde_json::json;
use std::{path::Path, sync::Mutex};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    publication: String,
    signature: String,
}

pub fn available(db: &Connection, id: &str) -> Result<()> {
    let retired: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM retirement WHERE publication=? AND retired_by IS NOT NULL)",
        [id],
        |r| r.get(0),
    )?;
    if retired {
        return Err("publication has been retired".into());
    }
    Ok(())
}

pub fn retire(db: &Mutex<Connection>, state: &Path, work: &Work) -> Result<()> {
    let request: Request = serde_json::from_value(work.input.clone())?;
    let id = &request.publication;
    let approval = json!({"action":work.tool.id,"invocation":work.id,"publication":id});
    let signer = revisions::authorize(state, &work.id, &approval, &request.signature)?;
    let mut db = db.lock().expect("database lock");
    let tx = db.transaction()?;
    available(&tx, id)?;
    let owned:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM tool_revisions WHERE id=?1 AND repository=?2
        UNION ALL SELECT 1 FROM tool_sets s JOIN tool_revisions r ON r.id=s.producer WHERE s.id=?1 AND r.repository=?2 UNION ALL SELECT 1 FROM composition_members m JOIN tool_revisions r ON r.id=m.revision WHERE m.composition=?1 AND r.repository=?2)",
        params![id,work.source.to_str()],|r|r.get(0))?;
    if !owned {
        return Err("unknown publication in this repository".into());
    }
    let hold:Option<String>=tx.query_row("SELECT CASE
        WHEN EXISTS(SELECT 1 FROM chain_runs r,json_each(r.bindings) step
            WHERE r.state IN ('ready','waiting') AND json_extract(step.value,'$.composition')=?1) THEN 'unsettled chain pins tool set'
        WHEN EXISTS(SELECT 1 FROM composition_intents WHERE composition=?1) OR EXISTS(SELECT 1 FROM composition_bindings WHERE composition=?1) THEN 'receiver selects tool set'
        WHEN EXISTS(SELECT 1 FROM composition_members m LEFT JOIN retirement r ON r.publication=m.composition WHERE m.revision=?1 AND r.retired_by IS NULL) THEN 'retained tool set uses revision'
        WHEN EXISTS(SELECT 1 FROM tool_bindings WHERE revision=?1) OR EXISTS(
            SELECT 1 FROM tool_set_bindings WHERE intended=?1 OR confirmed=?1) THEN 'receiver still selects publication'
        WHEN EXISTS(SELECT 1 FROM calls WHERE (tool_set=?1 OR tool_revision=?1 OR composition=?1) AND NOT EXISTS(SELECT 1 FROM terminal_calls done WHERE done.id=calls.id)) THEN 'unsettled invocation pins publication'
        WHEN EXISTS(SELECT 1 FROM tool_sets s LEFT JOIN retirement r ON r.publication=s.id
            WHERE (s.producer=?1 OR s.consumer=?1) AND r.retired_by IS NULL) THEN 'retained tool set uses revision'
        WHEN EXISTS(SELECT 1 FROM retirement WHERE publication=?1 AND retain_until>unixepoch()) THEN 'rollback window is open'
        END",[id],|r|r.get(0))?;
    if let Some(reason) = hold {
        return Err(reason.into());
    }
    tx.execute(
        "INSERT INTO retirement(publication,retired_by) VALUES (?,?)
        ON CONFLICT(publication) DO UPDATE SET retired_by=excluded.retired_by",
        params![id, work.id],
    )?;
    revisions::completed(
        &tx,
        &work.id,
        &json!({"publication":id,"signer_sha256":signer}),
    )?;
    tx.commit()?;
    Ok(())
}
