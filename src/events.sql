CREATE TABLE packets(
    position INTEGER PRIMARY KEY, job TEXT NOT NULL REFERENCES jobs(id), id TEXT NOT NULL, topic TEXT NOT NULL,
    sender TEXT NOT NULL, sequence INTEGER, observed_ms INTEGER, body TEXT NOT NULL, cause TEXT REFERENCES calls(id),
    late INTEGER NOT NULL, UNIQUE(job,id)
);
CREATE INDEX packet_latest ON packets(job,topic,sender,sequence DESC,position DESC);
CREATE TABLE subscriptions(
    id TEXT PRIMARY KEY, job TEXT NOT NULL REFERENCES jobs(id), owner TEXT NOT NULL,
    topic TEXT NOT NULL, sender TEXT, tool TEXT NOT NULL REFERENCES tools(id), template TEXT NOT NULL,
    predicate TEXT, active INTEGER NOT NULL DEFAULT 1
);
CREATE INDEX subscriptions_topic ON subscriptions(job,topic) WHERE active=1;
CREATE TABLE deliveries(
    subscription TEXT NOT NULL REFERENCES subscriptions(id), packet INTEGER NOT NULL REFERENCES packets(position),
    invocation TEXT UNIQUE, outcome TEXT, PRIMARY KEY(subscription,packet)
);
CREATE INDEX pending_deliveries ON deliveries(packet) WHERE outcome IS NULL;
CREATE TRIGGER match_subscriptions AFTER INSERT ON packets BEGIN
 INSERT INTO deliveries(subscription,packet) SELECT id,new.position FROM subscriptions s
 WHERE job=new.job AND topic=new.topic AND active=1 AND (sender IS NULL OR sender=new.sender)
 AND NOT EXISTS(SELECT 1 FROM cancelled_jobs WHERE job=new.job); END;
CREATE TRIGGER invocation_packet AFTER UPDATE OF state ON calls
WHEN new.job IS NOT NULL AND new.state IN('succeeded','failed','expired','interrupted','cancelled') AND new.state<>old.state BEGIN
 INSERT INTO packets(job,id,topic,sender,body,cause,late)
 VALUES(new.job,'result:'||new.id,'result.'||new.tool,'coordination',
 json_object('state',new.state,'result',json(new.result),'invocation',new.id),new.id,0); END;
CREATE TABLE schedules(id TEXT PRIMARY KEY,job TEXT NOT NULL REFERENCES jobs(id),owner TEXT NOT NULL,tool TEXT NOT NULL REFERENCES tools(id),
 input TEXT NOT NULL,period_ms INTEGER NOT NULL,next_ms INTEGER NOT NULL,active INTEGER NOT NULL DEFAULT 1);
CREATE INDEX due_schedules ON schedules(next_ms) WHERE active=1;
PRAGMA user_version=15;