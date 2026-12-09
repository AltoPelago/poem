use std::{path::Path, time::Duration};

use rusqlite::{Connection, Error, OpenFlags, TransactionBehavior};

/// The sample file-backed counter. Revisions become visible to callers after COMMIT.
pub struct CounterStore(Connection);

impl CounterStore {
    pub fn open(path: impl AsRef<Path>) -> rusqlite::Result<Self> {
        let db = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE,
        )?;
        if db.path().is_none_or(str::is_empty) {
            return Err(Error::InvalidQuery);
        }
        db.busy_timeout(Duration::from_millis(100))?;
        let mode: String = db.query_row("PRAGMA journal_mode = DELETE", [], |row| row.get(0))?;
        if mode != "delete" {
            return Err(Error::InvalidQuery);
        }
        db.execute_batch("PRAGMA synchronous = EXTRA; PRAGMA fullfsync = ON;")?;
        let synchronous: i64 = db.query_row("PRAGMA synchronous", [], |row| row.get(0))?;
        let fullfsync: i64 = db.query_row("PRAGMA fullfsync", [], |row| row.get(0))?;
        if (synchronous, fullfsync) != (3, 1) {
            return Err(Error::InvalidQuery);
        }
        db.execute_batch(
            "CREATE TABLE IF NOT EXISTS poem_counter (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                revision INTEGER NOT NULL CHECK (revision >= 0)
            ) STRICT;
            INSERT INTO poem_counter (id, revision) VALUES (1, 0) ON CONFLICT (id) DO NOTHING;",
        )?;
        Ok(Self(db))
    }

    pub fn read(&self) -> rusqlite::Result<i64> {
        if !self.0.is_autocommit() {
            return Err(Error::InvalidQuery);
        }
        read_revision(&self.0)
    }

    pub fn increment(&mut self) -> rusqlite::Result<i64> {
        let tx = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "UPDATE poem_counter SET revision = revision + 1 WHERE id = 1",
            [],
        )?;
        let revision = read_revision(&tx)?;
        tx.commit()?;
        Ok(revision)
    }
}

fn read_revision(db: &Connection) -> rusqlite::Result<i64> {
    let revision = db.query_row(
        "SELECT revision FROM poem_counter WHERE id = 1",
        [],
        |row| row.get(0),
    )?;
    if revision < 0 {
        return Err(Error::InvalidQuery);
    }
    Ok(revision)
}
