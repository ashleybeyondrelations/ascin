use crate::{
    capabilities, revisions,
    store::{Result, Work},
};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::Mutex,
};

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Link {
    tool: String,
    pointer: String,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Member {
    revision: String,
    #[serde(default)]
    inputs: BTreeMap<String, Link>,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    name: String,
    members: Vec<Member>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Selection {
    tool_set: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Approval {
    tool_set: String,
    expected_generation: i64,
    signature: String,
}

fn context(db: &Connection, work: &Work) -> Result<(String, String)> {
    Ok(db.query_row(
        "SELECT job,receiver FROM call_context WHERE id=?",
        [&work.id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?)
}

fn publish(db: &Mutex<Connection>, work: &Work) -> Result<()> {
    let manifest: Manifest = serde_json::from_value(work.input.clone())?;
    if !capabilities::valid_name(&manifest.name) || !(1..=64).contains(&manifest.members.len()) {
        return Err("invalid tool-set name or size".into());
    }
    let mut db = db.lock().expect("database lock");
    let tx = db.transaction()?;
    let (job, _) = context(&tx, work)?;
    let mut seen = BTreeSet::new();
    let mut members = Vec::new();
    for member in &manifest.members {
        if !capabilities::accessible(&tx, &job, &member.revision)? {
            return Err("member outside job authority".into());
        }
        let rev = revisions::checked_revision(&tx, &member.revision, work)?;
        let tool = revisions::recipe(&tx, &rev.tool)?;
        if tool.output_schema.is_none() {
            return Err("tool set requires registered input and output contracts".into());
        }
        for (field, link) in &member.inputs {
            if !seen.contains(&link.tool)
                || !tool
                    .input_schema
                    .as_ref()
                    .is_some_and(|s| s["properties"].get(field).is_some())
                || !(link.pointer.is_empty() || link.pointer.starts_with('/'))
            {
                return Err(
                    "link requires an earlier member, a JSON pointer and a declared input field"
                        .into(),
                );
            }
        }
        if !seen.insert(rev.tool.clone()) {
            return Err("duplicate tool in set".into());
        }
        members.push(rev);
    }
    let value = serde_json::to_value(&manifest)?;
    let digest = format!("{:x}", Sha256::digest(serde_json::to_vec(&value)?));
    tx.execute(
        "INSERT INTO compositions VALUES (?,?,?,?)",
        params![work.id, manifest.name, value.to_string(), digest],
    )?;
    for rev in members {
        tx.execute(
            "INSERT INTO composition_members VALUES (?,?,?)",
            params![work.id, rev.tool, rev.id],
        )?;
    }
    revisions::completed(
        &tx,
        &work.id,
        &json!({"tool_set":work.id,"manifest":value,"manifest_sha256":digest}),
    )?;
    tx.commit()?;
    Ok(())
}

pub fn lookup(db: &Connection, id: &str) -> Result<Option<Value>> {
    let row: Option<(String, String)> = db
        .query_row(
            "SELECT manifest,digest FROM compositions WHERE id=?",
            [id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((manifest, digest)) = row else {
        return Ok(None);
    };
    let mut q = db.prepare(
        "SELECT invocation FROM composition_validations WHERE composition=? ORDER BY invocation",
    )?;
    let validations = q
        .query_map([id], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(Some(
        json!({"id":id,"manifest":serde_json::from_str::<Value>(&manifest)?,"manifest_sha256":digest,"validations":validations}),
    ))
}

fn read(db: &Connection, work: &Work, id: &str) -> Result<(Manifest, String)> {
    let (job, _) = context(db, work)?;
    if !capabilities::accessible(db, &job, id)? {
        return Err("tool set outside job authority".into());
    }
    crate::retirement::available(db, id)?;
    let (manifest, digest): (String, String) = db.query_row(
        "SELECT manifest,digest FROM compositions WHERE id=?",
        [id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    Ok((serde_json::from_str(&manifest)?, digest))
}

fn validate(db: &Mutex<Connection>, state: &Path, work: &Work) -> Result<()> {
    let Selection { tool_set } = serde_json::from_value(work.input.clone())?;
    let (manifest, digest) = {
        let db = db.lock().expect("database lock");
        let independent:bool=db.query_row("SELECT c.job<>p.job AND (j.owner IS NULL OR j.owner IS NOT o.owner)
            FROM calls c JOIN jobs j ON j.id=c.job JOIN calls p ON p.id=?2 JOIN jobs o ON o.id=p.job WHERE c.id=?1",
            params![work.id,tool_set],|r|r.get(0))?;
        if !independent {
            return Err("independent test job required".into());
        }
        read(&db, work, &tool_set)?
    };
    let mut outputs = BTreeMap::<String, Value>::new();
    for member in manifest.members {
        let (rev, tool, mut input, expected) = {
            let db = db.lock().expect("database lock");
            let rev = revisions::checked_revision(&db, &member.revision, work)?;
            let tool = revisions::recipe(&db, &rev.tool)?;
            let (input, expected): (String, String) = db
                .query_row(
                    "SELECT input,expected FROM tool_checks WHERE tool=?",
                    [&rev.tool],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?
                .ok_or("member is missing its owner check")?;
            (
                rev,
                tool,
                serde_json::from_str::<Value>(&input)?,
                serde_json::from_str::<Value>(&expected)?,
            )
        };
        for (field, link) in member.inputs {
            input[field] = outputs
                .get(&link.tool)
                .and_then(|v| v.pointer(&link.pointer))
                .ok_or("missing output at dependency pointer")?
                .clone();
        }
        capabilities::validate_input(&tool, &input)?;
        let input = crate::artifacts::input(db, state, &work.id, &tool, input)?;
        let (_, out) = crate::worker::execute_worktree(
            state,
            rev.repository,
            Some(rev.commit),
            &work.id,
            tool,
            input,
        )?;
        if out.as_ref() != Some(&expected) {
            return Err(format!("owner check failed for {}", rev.tool).into());
        }
        outputs.insert(rev.tool, expected);
    }
    let mut db = db.lock().expect("database lock");
    let tx = db.transaction()?;
    tx.execute(
        "INSERT INTO composition_validations VALUES (?,?)",
        params![work.id, tool_set],
    )?;
    revisions::completed(
        &tx,
        &work.id,
        &json!({"tool_set":tool_set,"manifest_sha256":digest,"members_checked":outputs.len()}),
    )?;
    tx.commit()?;
    Ok(())
}

fn activate(db: &Mutex<Connection>, state: &Path, work: &Work) -> Result<()> {
    let req: Approval = serde_json::from_value(work.input.clone())?;
    let generation = req
        .expected_generation
        .checked_add(1)
        .filter(|n| *n > 0)
        .ok_or("invalid generation")?;
    let (receiver, manifest, digest) = {
        let db = db.lock().expect("database lock");
        let (_, receiver) = context(&db, work)?;
        let (manifest, digest) = read(&db, work, &req.tool_set)?;
        (receiver, manifest, digest)
    };
    if receiver != "ascin.coordination" {
        return Err("named tool sets currently require the local coordination receiver".into());
    }
    let approval = json!({"action":work.tool.id,"invocation":work.id,"receiver":receiver,"tool_set":req.tool_set,"manifest_sha256":digest,"expected_generation":req.expected_generation});
    let signer = revisions::authorize(state, &work.id, &approval, &req.signature)?;
    let mut db = db.lock().expect("database lock");
    let tx = db.transaction()?;
    crate::retirement::available(&tx, &req.tool_set)?;
    let current: Option<(String, i64)> = tx
        .query_row(
            "SELECT composition,generation FROM composition_bindings WHERE receiver=? AND name=?",
            params![receiver, manifest.name],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    if current.as_ref().map_or(0, |b| b.1) != req.expected_generation {
        return Err("stale tool-set generation".into());
    }
    if !tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM composition_validations WHERE composition=?)",
        [&req.tool_set],
        |r| r.get::<_, bool>(0),
    )? {
        return Err("tool set has no successful validation".into());
    }
    for member in &manifest.members {
        let rev = revisions::checked_revision(&tx, &member.revision, work)?;
        if tx.query_row("SELECT EXISTS(SELECT 1 FROM composition_bindings b JOIN composition_members m ON m.composition=b.composition WHERE b.receiver=? AND b.name<>? AND m.tool=?)",params![receiver,manifest.name,rev.tool],|r|r.get::<_,bool>(0))?{return Err("tool already serves another group".into());}
        tx.execute("INSERT INTO tool_bindings VALUES (?1,?2,?3,1+coalesce((SELECT generation FROM removed_bindings WHERE receiver=?1 AND tool=?2),0),?4) ON CONFLICT(receiver,tool) DO UPDATE SET revision=excluded.revision,generation=tool_bindings.generation+1,activation=excluded.activation",params![receiver,rev.tool,rev.id,work.id])?;
    }
    if let Some((prior, _)) = current {
        tx.execute("DELETE FROM tool_bindings WHERE receiver=? AND tool IN (SELECT tool FROM composition_members WHERE composition=? EXCEPT SELECT tool FROM composition_members WHERE composition=?)",params![receiver,prior,req.tool_set])?;
    }
    tx.execute("INSERT INTO composition_bindings VALUES (?,?,?,?,?) ON CONFLICT(receiver,name) DO UPDATE SET composition=excluded.composition,generation=excluded.generation,activation=excluded.activation",params![receiver,manifest.name,req.tool_set,generation,work.id])?;
    revisions::completed(
        &tx,
        &work.id,
        &json!({"receiver":receiver,"tool_set":req.tool_set,"generation":generation,"signer_sha256":signer}),
    )?;
    tx.commit()?;
    Ok(())
}

pub fn run(db: &Mutex<Connection>, state: &Path, work: &Work) -> Result<()> {
    match work.tool.id.as_str() {
        "toolset.publish.v2" => publish(db, work),
        "toolset.validate.v2" => validate(db, state, work),
        "toolset.activate.v2" => activate(db, state, work),
        _ => Err("unknown tool-set operation".into()),
    }
}
