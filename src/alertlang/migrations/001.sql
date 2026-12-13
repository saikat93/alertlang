CREATE TABLE IF NOT EXISTS al_drafts (
 tenant TEXT NOT NULL, actor TEXT NOT NULL, token TEXT NOT NULL, digest TEXT NOT NULL,
 plan TEXT NOT NULL, expires BIGINT NOT NULL, request_key TEXT, result TEXT,
 PRIMARY KEY(tenant,actor,token), UNIQUE(tenant,actor,request_key)
);
CREATE TABLE IF NOT EXISTS al_rules (
 tenant TEXT NOT NULL, actor TEXT NOT NULL, id TEXT NOT NULL, revision INTEGER NOT NULL,
 status TEXT NOT NULL, due BIGINT NOT NULL, cadence INTEGER NOT NULL,
 owner TEXT, generation BIGINT NOT NULL DEFAULT 0, expiry BIGINT NOT NULL DEFAULT 0,
 PRIMARY KEY(tenant,id)
);
CREATE INDEX IF NOT EXISTS al_due ON al_rules(due,tenant,id) WHERE status='active';
CREATE INDEX IF NOT EXISTS al_scope ON al_rules(tenant,actor,id);
CREATE TABLE IF NOT EXISTS al_revisions (
 tenant TEXT NOT NULL, id TEXT NOT NULL, revision INTEGER NOT NULL, body TEXT NOT NULL,
 PRIMARY KEY(tenant,id,revision), FOREIGN KEY(tenant,id) REFERENCES al_rules(tenant,id)
);
CREATE TABLE IF NOT EXISTS al_state (
 tenant TEXT NOT NULL, id TEXT NOT NULL, revision INTEGER NOT NULL,
 slot BIGINT, incident TEXT, last_notice BIGINT,
 PRIMARY KEY(tenant,id,revision), FOREIGN KEY(tenant,id,revision) REFERENCES al_revisions(tenant,id,revision)
);
CREATE TABLE IF NOT EXISTS al_evaluations (
 tenant TEXT NOT NULL, id TEXT NOT NULL, revision INTEGER NOT NULL, slot BIGINT NOT NULL,
 outcome TEXT NOT NULL, observed TEXT, baseline TEXT, skipped BIGINT NOT NULL, completed BIGINT NOT NULL,
 PRIMARY KEY(tenant,id,revision,slot), FOREIGN KEY(tenant,id,revision) REFERENCES al_revisions(tenant,id,revision)
);
CREATE INDEX IF NOT EXISTS al_history ON al_evaluations(tenant,id,slot);
CREATE TABLE IF NOT EXISTS al_outbox (
 tenant TEXT NOT NULL, id TEXT NOT NULL, revision INTEGER NOT NULL, slot BIGINT NOT NULL,
 event_id TEXT NOT NULL, body TEXT NOT NULL, status TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
 due BIGINT NOT NULL, expiry BIGINT NOT NULL DEFAULT 0, generation BIGINT NOT NULL DEFAULT 0,
 PRIMARY KEY(tenant,event_id), UNIQUE(tenant,id,revision,slot),
 FOREIGN KEY(tenant,id,revision,slot) REFERENCES al_evaluations(tenant,id,revision,slot)
);
CREATE INDEX IF NOT EXISTS al_delivery ON al_outbox(due,tenant,event_id) WHERE status='pending';
CREATE INDEX IF NOT EXISTS al_pending ON al_outbox(tenant,id,slot) WHERE status IN ('pending','review');
CREATE TABLE IF NOT EXISTS al_audit (
 tenant TEXT NOT NULL, actor TEXT NOT NULL, id TEXT NOT NULL, revision INTEGER NOT NULL,
 operation TEXT NOT NULL, recorded BIGINT NOT NULL, FOREIGN KEY(tenant,id,revision) REFERENCES al_revisions(tenant,id,revision)
);
CREATE INDEX IF NOT EXISTS al_audit_scope ON al_audit(tenant,id,recorded);
