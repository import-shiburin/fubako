-- +goose Up

-- Same tables as the sqlite schema; see migrations/sqlite/0001_init.sql.

CREATE TABLE accounts (
  id TEXT PRIMARY KEY,
  last_uid_validity BIGINT NOT NULL DEFAULT 0,
  changed_at BIGINT NOT NULL DEFAULT 0,
  structure_changed_at BIGINT NOT NULL DEFAULT 0,
  snapshot_at BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE mailboxes (
  account_id TEXT NOT NULL,
  id TEXT NOT NULL,
  name TEXT NOT NULL,
  uid_validity BIGINT NOT NULL,
  uid_next BIGINT NOT NULL DEFAULT 1,
  highest_modseq BIGINT NOT NULL DEFAULT 1,
  special_use TEXT NOT NULL DEFAULT '',
  virtual TEXT NOT NULL DEFAULT '',
  import_uid_next BIGINT NOT NULL DEFAULT 0,
  PRIMARY KEY (account_id, id),
  UNIQUE (account_id, name)
);

CREATE TABLE subscriptions (
  account_id TEXT NOT NULL,
  name TEXT NOT NULL,
  PRIMARY KEY (account_id, name)
);

CREATE TABLE messages (
  account_id TEXT NOT NULL,
  mailbox_id TEXT NOT NULL,
  uid BIGINT NOT NULL,
  blob_key TEXT NOT NULL,
  modseq BIGINT NOT NULL,
  flags TEXT NOT NULL DEFAULT '',
  internal_date BIGINT NOT NULL,
  saved_at BIGINT NOT NULL,
  size BIGINT NOT NULL,
  header BYTEA NOT NULL,
  body_structure BYTEA NOT NULL,
  PRIMARY KEY (account_id, mailbox_id, uid)
);
CREATE INDEX messages_by_modseq ON messages (account_id, mailbox_id, modseq);
CREATE UNIQUE INDEX messages_by_blob ON messages (account_id, blob_key);

CREATE TABLE message_text (
  account_id TEXT NOT NULL,
  blob_key TEXT NOT NULL,
  body TEXT NOT NULL,
  PRIMARY KEY (account_id, blob_key)
);

CREATE TABLE virtual_members (
  account_id TEXT NOT NULL,
  mailbox_id TEXT NOT NULL,
  uid BIGINT NOT NULL,
  modseq BIGINT NOT NULL,
  src_mailbox_id TEXT NOT NULL,
  src_uid BIGINT NOT NULL,
  PRIMARY KEY (account_id, mailbox_id, uid),
  UNIQUE (account_id, mailbox_id, src_mailbox_id, src_uid)
);
CREATE INDEX virtual_members_by_src ON virtual_members (account_id, src_mailbox_id, src_uid);
CREATE INDEX virtual_members_by_modseq ON virtual_members (account_id, mailbox_id, modseq);

CREATE TABLE expunged (
  account_id TEXT NOT NULL,
  mailbox_id TEXT NOT NULL,
  uid BIGINT NOT NULL,
  modseq BIGINT NOT NULL,
  expunged_at BIGINT NOT NULL,
  PRIMARY KEY (account_id, mailbox_id, uid)
);
CREATE INDEX expunged_by_modseq ON expunged (account_id, mailbox_id, modseq);

CREATE TABLE sieve_scripts (
  account_id TEXT NOT NULL,
  name TEXT NOT NULL,
  content BYTEA NOT NULL,
  active BOOLEAN NOT NULL DEFAULT false,
  PRIMARY KEY (account_id, name)
);

CREATE TABLE outbox (
  id TEXT PRIMARY KEY,
  account_id TEXT NOT NULL,
  op TEXT NOT NULL,
  blob_key TEXT NOT NULL,
  meta TEXT NOT NULL DEFAULT '',
  due_at BIGINT NOT NULL,
  attempts INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX outbox_by_due ON outbox (due_at);
CREATE INDEX outbox_by_key ON outbox (account_id, blob_key);
