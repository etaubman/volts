pub const MIGRATION_001: &str = r#"
PRAGMA foreign_keys = ON;
CREATE TABLE IF NOT EXISTS meta (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS route (
  route_id TEXT PRIMARY KEY,
  incarnation TEXT NOT NULL,
  contract_major INTEGER NOT NULL,
  config_hash TEXT NOT NULL,
  active_revision INTEGER NOT NULL,
  owner_epoch INTEGER NOT NULL,
  lease_status TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS lane (
  route_id TEXT NOT NULL,
  source_generation TEXT NOT NULL,
  lane_id TEXT NOT NULL,
  assignment_epoch INTEGER NOT NULL,
  admitted_ordinal INTEGER NOT NULL,
  safe_ordinal INTEGER NOT NULL,
  safe_token TEXT NOT NULL,
  source_confirmed TEXT NOT NULL,
  oldest_open INTEGER,
  PRIMARY KEY (route_id, source_generation, lane_id)
);
CREATE TABLE IF NOT EXISTS event (
  route_id TEXT NOT NULL,
  source_generation TEXT NOT NULL,
  lane_id TEXT NOT NULL,
  ordinal INTEGER NOT NULL,
  origin_tuple TEXT NOT NULL UNIQUE,
  digest TEXT NOT NULL,
  schema_ref TEXT NOT NULL,
  admission_time INTEGER NOT NULL,
  state TEXT NOT NULL,
  plan_fingerprint TEXT NOT NULL,
  mapped_bytes BLOB NOT NULL,
  PRIMARY KEY (route_id, source_generation, lane_id, ordinal)
);
CREATE TABLE IF NOT EXISTS leg (
  route_id TEXT NOT NULL,
  source_generation TEXT NOT NULL,
  lane_id TEXT NOT NULL,
  ordinal INTEGER NOT NULL,
  destination TEXT NOT NULL,
  leg_index INTEGER NOT NULL,
  producer_id TEXT NOT NULL,
  producer_seq INTEGER NOT NULL,
  body BLOB NOT NULL,
  content_hash TEXT NOT NULL,
  target_generation TEXT NOT NULL,
  status TEXT NOT NULL,
  external_receipt TEXT,
  PRIMARY KEY (route_id, source_generation, lane_id, ordinal, destination, leg_index),
  UNIQUE (producer_id, producer_seq, destination)
);
CREATE TABLE IF NOT EXISTS producer (
  target TEXT NOT NULL,
  lane_id TEXT NOT NULL,
  producer_id TEXT NOT NULL,
  last_reserved INTEGER NOT NULL,
  last_sent INTEGER NOT NULL,
  version INTEGER NOT NULL,
  PRIMARY KEY (target, lane_id, producer_id)
);
CREATE TABLE IF NOT EXISTS segment (
  revision INTEGER NOT NULL,
  segment_id TEXT NOT NULL,
  range_vector TEXT NOT NULL,
  path TEXT NOT NULL,
  bytes INTEGER NOT NULL,
  checksum TEXT NOT NULL,
  schema_ref TEXT NOT NULL,
  publish_state TEXT NOT NULL,
  PRIMARY KEY (revision, segment_id)
);
CREATE TABLE IF NOT EXISTS snapshot (
  dataset TEXT NOT NULL,
  revision INTEGER NOT NULL,
  generation TEXT NOT NULL,
  cut TEXT NOT NULL,
  row_count INTEGER NOT NULL,
  checksum TEXT NOT NULL,
  visibility TEXT NOT NULL,
  PRIMARY KEY (dataset, revision)
);
CREATE TABLE IF NOT EXISTS audit (
  command_id TEXT NOT NULL,
  transition TEXT NOT NULL,
  principal TEXT NOT NULL,
  expected_revision INTEGER NOT NULL,
  before_state TEXT NOT NULL,
  after_state TEXT NOT NULL,
  reason TEXT NOT NULL,
  timestamp INTEGER NOT NULL,
  PRIMARY KEY (command_id, transition)
);
"#;
