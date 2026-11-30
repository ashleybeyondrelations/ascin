use crate::{
    revisions::{self, Revision},
    store::{self, Admission, Result, Work},
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{path::Path, sync::Mutex};

pub const PRODUCER: &str = "probe.produce.v1";
pub const CONSUMER: &str = "probe.consume.v1";
pub const MANAGEMENT: &str = "tool-set.v1";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Packet {
    text: String,
    format: u32,
}

pub fn valid_input(tool: &str, value: &Value) -> bool {
    if tool == PRODUCER {
        return revisions::valid_input(value);
    }
    packet(value).is_ok()
}

fn packet(value: &Value) -> Result<Packet> {
    let parsed: Packet = serde_json::from_value(value.clone())?;
    if parsed.text.chars().count() > 4096 {
        return Err("packet exceeds text limit".into());
    }
    Ok(parsed)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Publish {
    producer: String,
    consumer: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Validate {
    tool_set: String,
    expected_format: u32,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Activate {
    tool_set: String,
    expected_generation: i64,
    signature: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Confirm {
    tool_set: String,
    generation: i64,
}

pub fn valid_confirmation(input: &Value) -> bool {
    serde_json::from_value::<Confirm>(input.clone())
        .is_ok_and(|v| !v.tool_set.is_empty() && v.generation > 0)
}

struct Set {
    producer: Revision,
    consumer: Revision,
    digest: String,
}

fn read_set(db: &Connection, id: &str, source: &Path) -> Result<Set> {
    crate::retirement::available(db, id)?;
    let (produce, consume, digest): (String, String, String) = db
        .query_row(
            "SELECT producer,consumer,digest FROM tool_sets WHERE id=?",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?
        .ok_or("unknown tool set")?;
    Ok(Set {
        producer: member(db, &produce, PRODUCER, source)?,
        consumer: member(db, &consume, CONSUMER, source)?,
        digest,
    })
}

fn member(db: &Connection, id: &str, tool: &str, source: &Path) -> Result<Revision> {
    crate::retirement::available(db, id)?;
    let revision = revisions::implementation(db, id)?.ok_or("unknown implementation revision")?;
    if revision.tool != tool || revision.repository != source {
        return Err("member must match the tool contract and job repository".into());
    }
    Ok(revision)
}

pub fn lookup(db: &Connection, id: &str) -> Result<Option<Value>> {
    let record: Option<(String, String)> = db
        .query_row(
            "SELECT manifest,digest FROM tool_sets WHERE id=?",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((manifest, digest)) = record else {
        return crate::compositions::lookup(db, id);
    };
    let mut stmt = db.prepare(
        "SELECT invocation FROM tool_set_validations WHERE tool_set=? ORDER BY invocation",
    )?;
    let validations = stmt
        .query_map([id], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(Some(
        json!({"id":id,"manifest":serde_json::from_str::<Value>(&manifest)?,"manifest_sha256":digest,
        "validations":validations}),
    ))
}

pub fn binding(db: &Connection, receiver: &str) -> Result<Option<Value>> {
    let raw:Option<String>=db.query_row(
        "SELECT json_object('intended',intended,'generation',generation,'activation',activation,
          'confirmed',confirmed,'confirmed_generation',confirmed_generation,'confirmation',confirmation,
          'pending',CASE WHEN generation IS confirmed_generation THEN 0 ELSE 1 END)
         FROM tool_set_bindings WHERE receiver=?", [receiver], |r|r.get(0)
    ).optional()?;
    raw.map(|record| {
        let mut value: Value = serde_json::from_str(&record)?;
        value["pending"] = json!(value["pending"] == 1);
        Ok(value)
    })
    .transpose()
}

fn receiver(db: &Connection, work: &Work) -> Result<String> {
    Ok(db.query_row(
        "SELECT j.receiver FROM calls c JOIN jobs j ON j.id=c.job WHERE c.id=?",
        [&work.id],
        |r| r.get(0),
    )?)
}

fn publish(db: &Mutex<Connection>, work: &Work) -> Result<()> {
    let input: Publish = serde_json::from_value(work.input.clone())?;
    let mut conn = db.lock().expect("database lock");
    let tx = conn.transaction()?;
    let producer = member(&tx, &input.producer, PRODUCER, &work.source)?;
    let consumer = member(&tx, &input.consumer, CONSUMER, &work.source)?;
    let manifest = json!({"version":1,"members":[producer,consumer],
        "dependencies":[{"from":PRODUCER,"to":CONSUMER}]});
    let digest = format!("{:x}", Sha256::digest(serde_json::to_vec(&manifest)?));
    tx.execute(
        "INSERT INTO tool_sets VALUES (?,?,?,?,?)",
        params![
            work.id,
            input.producer,
            input.consumer,
            manifest.to_string(),
            digest
        ],
    )?;
    revisions::completed(
        &tx,
        &work.id,
        &json!({"tool_set":work.id,"manifest":manifest,"manifest_sha256":digest}),
    )?;
    tx.commit()?;
    Ok(())
}

fn probe(db: &Mutex<Connection>, state: &Path, id: &str, set: &Set, format: u32) -> Result<Value> {
    let (producer, consumer) = {
        let db = db.lock().expect("database lock");
        (
            revisions::recipe(&db, PRODUCER)?,
            revisions::recipe(&db, CONSUMER)?,
        )
    };
    let (_, produced) = crate::worker::execute_worktree(
        state,
        set.producer.repository.clone(),
        Some(set.producer.commit.clone()),
        id,
        producer,
        json!({"text":"set-validation"}),
    )?;
    let produced = produced.ok_or("producer returned no packet")?;
    let parsed = packet(&produced)?;
    if parsed.text != "set-validation" || parsed.format != format {
        return Err("unexpected producer packet format or text".into());
    }
    let (_, consumed) = crate::worker::execute_worktree(
        state,
        set.consumer.repository.clone(),
        Some(set.consumer.commit.clone()),
        id,
        consumer,
        produced.clone(),
    )?;
    let consumed = consumed.ok_or("consumer returned no result")?;
    verify_consumer(&produced, &consumed)?;
    Ok(json!({"producer":produced,"consumer":consumed}))
}

pub fn verify_consumer(input: &Value, outcome: &Value) -> Result<()> {
    if outcome != &json!({"text":input["text"],"accepted_format":input["format"]}) {
        return Err("consumer returned a different packet format or text".into());
    }
    Ok(())
}

fn validate(db: &Mutex<Connection>, state: &Path, work: &Work) -> Result<()> {
    let input: Validate = serde_json::from_value(work.input.clone())?;
    let set = {
        let db = db.lock().expect("database lock");
        let same: bool = db.query_row(
            "SELECT p.job=v.job FROM calls p,calls v WHERE p.id=? AND v.id=?",
            params![input.tool_set, work.id],
            |r| r.get(0),
        )?;
        if same {
            return Err("validation requires a separate tool-set job".into());
        }
        read_set(&db, &input.tool_set, &work.source)?
    };
    let observed = probe(db, state, &work.id, &set, input.expected_format)?;
    let mut db = db.lock().expect("database lock");
    let tx = db.transaction()?;
    tx.execute(
        "INSERT INTO tool_set_validations VALUES (?,?,?)",
        params![work.id, input.tool_set, input.expected_format],
    )?;
    revisions::completed(
        &tx,
        &work.id,
        &json!({"tool_set":input.tool_set,"manifest_sha256":set.digest,"probe":observed}),
    )?;
    tx.commit()?;
    Ok(())
}

pub(crate) fn validated_format(db: &Connection, id: &str) -> Result<u32> {
    db.query_row(
        "SELECT packet_format FROM tool_set_validations WHERE tool_set=? ORDER BY rowid LIMIT 1",
        [id],
        |r| r.get(0),
    )
    .optional()?
    .ok_or_else(|| "tool set has no successful validation".into())
}

fn activate(db: &Mutex<Connection>, state: &Path, work: &Work) -> Result<()> {
    let input: Activate = serde_json::from_value(work.input.clone())?;
    let generation = input
        .expected_generation
        .checked_add(1)
        .filter(|g| *g > 0)
        .ok_or("invalid generation")?;
    let (target, set) = {
        let db = db.lock().expect("database lock");
        (
            receiver(&db, work)?,
            read_set(&db, &input.tool_set, &work.source)?,
        )
    };
    let approval = json!({"action":"toolset.activate.v1","invocation":work.id,"receiver":target,
        "tool_set":input.tool_set,"manifest_sha256":set.digest,"expected_generation":input.expected_generation});
    let signer = revisions::authorize(state, &work.id, &approval, &input.signature)?;
    let mut db = db.lock().expect("database lock");
    let tx = db.transaction()?;
    let current = tx
        .query_row(
            "SELECT generation FROM tool_set_bindings WHERE receiver=?",
            [&target],
            |r| r.get::<_, i64>(0),
        )
        .optional()?
        .unwrap_or(0);
    if current != input.expected_generation {
        return Err("stale tool-set binding generation".into());
    }
    validated_format(&tx, &input.tool_set)?;
    tx.execute("INSERT INTO tool_set_bindings(receiver,intended,generation,activation) VALUES (?,?,?,?)
        ON CONFLICT(receiver) DO UPDATE SET intended=excluded.intended,generation=excluded.generation,activation=excluded.activation",
        params![target,input.tool_set,generation,work.id])?;
    let record = binding(&tx, &target)?.ok_or("missing binding")?;
    revisions::completed(
        &tx,
        &work.id,
        &json!({"receiver":target,"binding":record,"signer_sha256":signer}),
    )?;
    tx.commit()?;
    Ok(())
}

fn confirm(db: &Mutex<Connection>, state: &Path, work: &Work) -> Result<()> {
    let input: Confirm = serde_json::from_value(work.input.clone())?;
    let (target, set, format) = {
        let db = db.lock().expect("database lock");
        let target = receiver(&db, work)?;
        let record = binding(&db, &target)?.ok_or("receiver has no intended tool set")?;
        if record["intended"] != input.tool_set || record["generation"] != input.generation {
            return Err("confirmation does not match the intended tool set and generation".into());
        }
        (
            target,
            read_set(&db, &input.tool_set, &work.source)?,
            validated_format(&db, &input.tool_set)?,
        )
    };
    let observed = probe(db, state, &work.id, &set, format)?;
    let mut db = db.lock().expect("database lock");
    let tx = db.transaction()?;
    if !confirm_generation(&tx, &work.id, &target, &input.tool_set, input.generation)? {
        return Err("intended selection changed during confirmation".into());
    }
    revisions::completed(
        &tx,
        &work.id,
        &json!({"receiver":target,"tool_set":input.tool_set,"manifest_sha256":set.digest,
        "generation":input.generation,"probe":observed}),
    )?;
    tx.commit()?;
    Ok(())
}

pub(crate) fn confirm_generation(
    db: &Connection,
    id: &str,
    receiver: &str,
    set: &str,
    generation: i64,
) -> rusqlite::Result<bool> {
    Ok(db.execute("UPDATE tool_set_bindings SET confirmed=intended,confirmed_generation=generation,confirmation=?1
        WHERE receiver=?2 AND intended=?3 AND generation=?4",params![id,receiver,set,generation])? == 1)
}

pub fn pin(
    db: &Connection,
    job: &str,
    tool: &str,
    parent: Option<&str>,
) -> Result<Option<(String, String)>> {
    let selected: Option<String> = if let Some(parent) = parent {
        db.query_row("SELECT tool_set FROM calls WHERE id=? AND job=? AND tool=? AND state='running' AND tool_set IS NOT NULL",
            params![parent,job,PRODUCER],|r|r.get(0)).optional()?
    } else {
        db.query_row(
            "SELECT confirmed FROM tool_set_bindings b JOIN jobs j ON j.receiver=b.receiver
            WHERE j.id=? AND confirmed IS NOT NULL",
            [job],
            |r| r.get(0),
        )
        .optional()?
    };
    let Some(selected) = selected else {
        return Ok(None);
    };
    Ok(db.query_row("SELECT s.id,r.id FROM tool_sets s
        JOIN tool_revisions r ON r.id=CASE WHEN ?2=?3 THEN s.producer ELSE s.consumer END AND r.tool=?2
        JOIN job_tool_sources j ON j.job=?4 AND j.tool=r.tool AND j.path=r.repository WHERE s.id=?1",
        params![selected,tool,PRODUCER,job],|r|Ok((r.get(0)?,r.get(1)?))).optional()?)
}

pub fn start_child(
    db: &mut Connection,
    parent: &str,
    original: &Value,
    output: &Value,
) -> Result<()> {
    let parsed = packet(output)?;
    if parsed.text != original["text"] {
        return Err("producer returned different text".into());
    }
    let digest = format!("{:x}", Sha256::digest(parent.as_bytes()));
    let child = format!("dep-{}", &digest[..48]);
    let tx = db.transaction()?;
    let job: String = tx.query_row(
        "SELECT job FROM calls WHERE id=? AND state='running'",
        [parent],
        |r| r.get(0),
    )?;
    if !matches!(
        store::admit_linked(&tx, &child, CONSUMER, Some(&job), output, Some(parent))?,
        Admission::Accepted(_)
    ) {
        return Err("consumer could not be admitted in the pinned tool set".into());
    }
    tx.execute(
        "INSERT INTO tool_set_dependencies VALUES (?,?)",
        params![parent, child],
    )?;
    tx.execute(
        "UPDATE calls SET state='waiting',result=? WHERE id=?",
        params![
            json!({"producer":output,"dependent_invocation":child}).to_string(),
            parent
        ],
    )?;
    tx.commit()?;
    Ok(())
}

pub fn settle_parent(db: &Connection, child: &str) -> Result<()> {
    db.execute(
        "UPDATE calls AS parent SET state=child.state,detail=child.detail,
        result=json_set(parent.result,'$.consumer',json(child.result))
        FROM tool_set_dependencies d JOIN calls child ON child.id=d.child
        WHERE parent.id=d.parent AND child.id=? AND parent.state='waiting'",
        [child],
    )?;
    Ok(())
}

pub fn recover_waiting(db: &Connection) -> Result<()> {
    db.execute("UPDATE calls AS parent SET state=child.state,detail=child.detail
        FROM tool_set_dependencies d JOIN calls child ON child.id=d.child
        WHERE parent.id=d.parent AND parent.state='waiting' AND child.state IN ('failed','interrupted')",[])?;
    Ok(())
}

pub fn run(db: &Mutex<Connection>, state: &Path, work: &Work) -> Result<()> {
    match work.tool.id.as_str() {
        "toolset.publish.v1" => publish(db, work),
        "toolset.validate.v1" => validate(db, state, work),
        "toolset.activate.v1" => activate(db, state, work),
        "toolset.confirm.v1" => confirm(db, state, work),
        _ => crate::compositions::run(db, state, work),
    }
}
