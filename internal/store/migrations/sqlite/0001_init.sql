-- +goose Up

-- Every primary key leads with account_id, so an account's rows form one key
-- range that can be copied to another shard. Times are unix seconds.

CREATE TABLE accounts (
  id TEXT PRIMARY KEY,
  last_uid_validity INTEGER NOT NULL DEFAULT 0,
  changed_at INTEGER NOT NULL DEFAULT 0,
  structure_changed_at INTEGER NOT NULL DEFAULT 0,
  snapshot_at INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE mailboxes (
  account_id TEXT NOT NULL,
  id TEXT NOT NULL,
  name TEXT NOT NULL,
  uid_validity INTEGER NOT NULL,
  uid_next INTEGER NOT NULL DEFAULT 1,
  highest_modseq INTEGER NOT NULL DEFAULT 1,
  special_use TEXT NOT NULL DEFAULT '',
  virtual TEXT NOT NULL DEFAULT '',
  -- UIDNEXT as import-maildir left the mailbox. A higher uid_next means fubako
  -- saved messages there itself, which a later import must not touch.
  import_uid_next INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (account_id, id),
  UNIQUE (account_id, name)
);

-- Names rather than mailboxes: DELETE and RENAME leave them alone, and they
-- can outlive the mailbox (RFC 9051 §6.3.7).
CREATE TABLE subscriptions (
  account_id TEXT NOT NULL,
  name TEXT NOT NULL,
  PRIMARY KEY (account_id, name)
);

CREATE TABLE messages (
  account_id TEXT NOT NULL,
  mailbox_id TEXT NOT NULL,
  uid INTEGER NOT NULL,
  blob_key TEXT NOT NULL,
  modseq INTEGER NOT NULL,
  flags TEXT NOT NULL DEFAULT '',
  internal_date INTEGER NOT NULL,
  saved_at INTEGER NOT NULL,
  size INTEGER NOT NULL,
  header BLOB NOT NULL,
  body_structure BLOB NOT NULL,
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
  uid INTEGER NOT NULL,
  modseq INTEGER NOT NULL,
  src_mailbox_id TEXT NOT NULL,
  src_uid INTEGER NOT NULL,
  PRIMARY KEY (account_id, mailbox_id, uid),
  UNIQUE (account_id, mailbox_id, src_mailbox_id, src_uid)
);
CREATE INDEX virtual_members_by_src ON virtual_members (account_id, src_mailbox_id, src_uid);
CREATE INDEX virtual_members_by_modseq ON virtual_members (account_id, mailbox_id, modseq);

CREATE TABLE expunged (
  account_id TEXT NOT NULL,
  mailbox_id TEXT NOT NULL,
  uid INTEGER NOT NULL,
  modseq INTEGER NOT NULL,
  expunged_at INTEGER NOT NULL,
  PRIMARY KEY (account_id, mailbox_id, uid)
);
CREATE INDEX expunged_by_modseq ON expunged (account_id, mailbox_id, modseq);

CREATE TABLE sieve_scripts (
  account_id TEXT NOT NULL,
  name TEXT NOT NULL,
  content BLOB NOT NULL,
  active INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (account_id, name)
);

-- Object-store work that must happen after a commit: metadata rewrites on
-- MOVE and deletes on EXPUNGE.
CREATE TABLE outbox (
  id TEXT PRIMARY KEY,
  account_id TEXT NOT NULL,
  op TEXT NOT NULL,
  blob_key TEXT NOT NULL,
  meta TEXT NOT NULL DEFAULT '',
  due_at INTEGER NOT NULL,
  attempts INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX outbox_by_due ON outbox (due_at);
CREATE INDEX outbox_by_key ON outbox (account_id, blob_key);
