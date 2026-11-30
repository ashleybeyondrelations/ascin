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

fn serve(
    tx: &Connection,
    receiver: &str,
    name: &str,
    set: &str,
    generation: i64,
    activation: &str,
) -> Result<()> {
    let prior: Option<String> = tx
        .query_row(
            "SELECT composition FROM composition_bindings WHERE receiver=? AND name=?",
            params![receiver, name],
            |r| r.get(0),
        )
        .optional()?;
    let mut statement =
        tx.prepare("SELECT tool,revision FROM composition_members WHERE composition=?")?;
    let members = statement.query_map([set], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
    })?;
    for row in members {
        let (tool, revision) = row?;
        tx.execute("INSERT INTO tool_bindings VALUES (?1,?2,?3,
            1+coalesce((SELECT generation FROM removed_bindings WHERE receiver=?1 AND tool=?2),0),?4)
            ON CONFLICT(receiver,tool) DO UPDATE SET revision=excluded.revision,
                generation=tool_bindings.generation+1,activation=excluded.activation",params![receiver,tool,revision,activation])?;
    }
    if let Some(prior) = prior {
        tx.execute("DELETE FROM tool_bindings WHERE receiver=? AND tool IN (SELECT tool FROM composition_members WHERE composition=? EXCEPT SELECT tool FROM composition_members WHERE composition=?)",params![receiver,prior,set])?;
    }
    tx.execute("INSERT INTO composition_bindings VALUES (?,?,?,?,?) ON CONFLICT(receiver,name) DO UPDATE SET composition=excluded.composition,generation=excluded.generation,activation=excluded.activation",params![receiver,name,set,generation,activation])?;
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
    let approval = json!({"action":work.tool.id,"invocation":work.id,"receiver":receiver,"tool_set":req.tool_set,"manifest_sha256":digest,"expected_generation":req.expected_generation});
    let signer = revisions::authorize(state, &work.id, &approval, &req.signature)?;
    let mut db = db.lock().expect("database lock");
    let tx = db.transaction()?;
    crate::retirement::available(&tx, &req.tool_set)?;
    let serving: Option<(String, i64)> = tx
        .query_row(
            "SELECT composition,generation FROM composition_bindings WHERE receiver=? AND name=?",
            params![receiver, manifest.name],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let remote = receiver != "ascin.coordination";
    let intended = if remote {
        if !tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM receiver_credentials WHERE receiver=?)",
            [&receiver],
            |r| r.get::<_, bool>(0),
        )? {
            return Err("remote tool set requires an enrolled receiver".into());
        }
        let selection:Option<(i64,String)>=tx.query_row("SELECT i.generation,c.state FROM composition_intents i JOIN calls c ON c.id=i.confirmation
            WHERE i.receiver=? AND i.name=?",
            params![receiver,manifest.name],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
        if selection
            .as_ref()
            .is_some_and(|(_, state)| state == "remote-running")
        {
            return Err("receiver is already applying this tool set".into());
        }
        selection.map(|s| s.0)
    } else {
        None
    };
    if intended
        .or_else(|| serving.as_ref().map(|s| s.1))
        .unwrap_or(0)
        != req.expected_generation
    {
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
        revisions::checked_revision(&tx, &member.revision, work)?;
    }
    let overlap: bool = tx.query_row(
        "SELECT EXISTS(
            SELECT 1 FROM (SELECT receiver,name,composition FROM composition_bindings
                           UNION ALL SELECT receiver,name,composition FROM composition_intents) b
            JOIN composition_members prior ON prior.composition=b.composition
            JOIN composition_members new ON new.tool=prior.tool
            WHERE new.composition=? AND b.receiver=? AND b.name<>?)",
        params![req.tool_set, receiver, manifest.name],
        |r| r.get(0),
    )?;
    if overlap {
        return Err("tool already selected by another group".into());
    }
    let mut result = json!({"receiver":receiver,"tool_set":req.tool_set,"generation":generation,"signer_sha256":signer});
    if remote {
        tx.execute("UPDATE calls SET state='failed',detail='Superseded before receiver claim'
            WHERE state='remote-queued' AND id=(SELECT confirmation FROM composition_intents WHERE receiver=? AND name=?)",
            params![receiver,manifest.name])?;
        let confirmation = format!(
            "set-confirm-{}",
            &format!("{:x}", Sha256::digest(work.id.as_bytes()))[..48]
        );
        let (job, _) = context(&tx, work)?;
        let input = json!({"tool_set":req.tool_set,"generation":generation});
        if !matches!(
            crate::store::admit_linked(
                &tx,
                &confirmation,
                "toolset.confirm.v2",
                Some(&job),
                &input,
                None
            )?,
            crate::store::Admission::Accepted(_)
        ) {
            return Err("could not enqueue receiver confirmation".into());
        }
        tx.execute("INSERT INTO composition_intents VALUES(?,?,?,?,?,?) ON CONFLICT(receiver,name) DO UPDATE SET
            composition=excluded.composition,generation=excluded.generation,
            activation=excluded.activation,confirmation=excluded.confirmation",
            params![receiver,manifest.name,req.tool_set,generation,work.id,confirmation])?;
        result["confirmation"] = json!(confirmation);
    } else {
        serve(
            &tx,
            &receiver,
            &manifest.name,
            &req.tool_set,
            generation,
            &work.id,
        )?;
    }
    revisions::completed(&tx, &work.id, &result)?;
    tx.commit()?;
    Ok(())
}

pub fn binding(db: &Connection, receiver: &str, name: &str) -> Result<Option<Value>> {
    let row:Option<String>=db.query_row("SELECT json_object('name',i.name,'intended',i.composition,'generation',i.generation,'activation',i.activation,
        'confirmation',i.confirmation,'confirmation_state',c.state,'confirmed',b.composition,'confirmed_generation',b.generation)
        FROM composition_intents i JOIN calls c ON c.id=i.confirmation LEFT JOIN composition_bindings b USING(receiver,name)
        WHERE i.receiver=? AND i.name=?",params![receiver,name],|r|r.get(0)).optional()?;
    if let Some(raw) = row {
        return Ok(Some(serde_json::from_str(&raw)?));
    }
    let local=db.query_row("SELECT composition,generation,activation FROM composition_bindings WHERE receiver=? AND name=?",params![receiver,name],
        |r|Ok((r.get::<_,String>(0)?,r.get::<_,i64>(1)?,r.get::<_,String>(2)?))).optional()?;
    Ok(local.map(|(set,generation,activation)|json!({"name":name,"intended":set,"generation":generation,"activation":activation,"confirmed":set,"confirmed_generation":generation,"confirmation":null,"confirmation_state":"succeeded"})))
}

pub fn receiver_plan(db: &Connection, state: &Path, id: &str, receiver: &str) -> Result<Value> {
    let (set, raw, digest, generation): (String, String, String, i64) = db
        .query_row(
            "SELECT c.id,c.manifest,c.digest,i.generation FROM composition_intents i
         JOIN compositions c ON c.id=i.composition WHERE i.confirmation=? AND i.receiver=?",
            params![id, receiver],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()?
        .ok_or("intended selection changed")?;
    let manifest: Manifest = serde_json::from_str(&raw)?;
    let mut samples = BTreeMap::<String, Value>::new();
    let mut recipes = Vec::new();
    for member in &manifest.members {
        let rev =
            revisions::implementation(db, &member.revision)?.ok_or("missing published revision")?;
        let tool = revisions::recipe(db, &rev.tool)?;
        let (raw_input, raw_expected): (String, String) = db.query_row(
            "SELECT input,expected FROM tool_checks WHERE tool=?",
            [&rev.tool],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let input: Value = serde_json::from_str(&raw_input)?;
        let expected: Value = serde_json::from_str(&raw_expected)?;
        let mut artifacts = serde_json::Map::new();
        if let Some(field) = tool.artifact_field {
            let reference = match member.inputs.get(&field) {
                Some(link) => samples
                    .get(&link.tool)
                    .and_then(|s| s.pointer(&link.pointer))
                    .ok_or("missing artifact dependency")?,
                None => &input[&field],
            };
            artifacts.insert(
                field,
                json!(crate::artifacts::read(db, state, id, reference)?),
            );
        }
        recipes.push(json!({"revision":rev.id,"tool":rev.tool,"commit":rev.commit,"entry":tool.args[1],"input":input,"expected_json":raw_expected,"artifacts":artifacts}));
        samples.insert(rev.tool, expected);
    }
    Ok(
        json!({"tool_set":set,"manifest":manifest,"manifest_sha256":digest,"generation":generation,"recipes":recipes}),
    )
}

pub fn confirm(db: &Connection, id: &str, receiver: &str, outcome: &Value) -> Result<Value> {
    let (name, set, digest, generation, activation): (String, String, String, i64, String) = db
        .query_row(
            "SELECT i.name,c.id,c.digest,i.generation,i.activation FROM composition_intents i
         JOIN compositions c ON c.id=i.composition WHERE i.confirmation=? AND i.receiver=?",
            params![id, receiver],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .optional()?
        .ok_or("intended selection changed")?;
    if outcome["tool_set"] != set
        || outcome["manifest_sha256"] != digest
        || outcome["generation"] != generation
    {
        return Err("receiver proof differs from approved selection".into());
    }
    let observed = outcome["checked_sha256"]
        .as_object()
        .ok_or("missing member observations")?;
    let mut stmt=db.prepare("SELECT m.revision,c.expected FROM composition_members m JOIN tool_checks c USING(tool) WHERE m.composition=?")?;
    let mut count = 0;
    for row in stmt.query_map([&set], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
    })? {
        let (revision, expected) = row?;
        if observed.get(&revision).and_then(Value::as_str)
            != Some(format!("{:x}", Sha256::digest(expected.as_bytes())).as_str())
        {
            return Err("receiver member check differs".into());
        }
        count += 1;
    }
    if observed.len() != count {
        return Err("unexpected receiver members".into());
    }
    serve(db, receiver, &name, &set, generation, &activation)?;
    Ok(
        json!({"receiver":receiver,"tool_set":set,"generation":generation,"manifest_sha256":digest,"members_checked":count}),
    )
}

pub fn run(db: &Mutex<Connection>, state: &Path, work: &Work) -> Result<()> {
    match work.tool.id.as_str() {
        "toolset.publish.v2" => publish(db, work),
        "toolset.validate.v2" => validate(db, state, work),
        "toolset.activate.v2" => activate(db, state, work),
        _ => Err("unknown tool-set operation".into()),
    }
}
