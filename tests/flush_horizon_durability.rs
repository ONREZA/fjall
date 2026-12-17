use fjall::{Database, KeyspaceCreateOptions};
use std::process::Command;

// A flush of just one keyspace must never persist half a buffered batch.
// Exiting without destructors discards any journal bytes still in BufWriter.
#[test]
fn buffered_batch_survives_partial_flush() -> fjall::Result<()> {
    const CHILD: &str = "FJALL_TEST_PARTIAL_FLUSH_CHILD";
    const DONE: i32 = 73;
    if let Some(path) = std::env::var_os(CHILD) {
        let db = Database::builder(std::path::PathBuf::from(path))
            .worker_threads_unchecked(0)
            .manual_journal_persist(true)
            .open()?;
        let a = db.keyspace("a", KeyspaceCreateOptions::default)?;
        let b = db.keyspace("b", KeyspaceCreateOptions::default)?;
        let write = |key: &str| {
            let mut batch = db.batch();
            batch.insert(&a, key, "left");
            batch.insert(&b, key, "right");
            batch.commit()
        };
        if std::env::var_os("FJALL_TEST_INGEST_CHILD").is_some() {
            write("first")?;
            write("later")?;
            let mut ingestion = a.start_ingestion()?;
            ingestion.write("other", "value")?;
            ingestion.finish()?;
        } else {
            write("first")?;
            let horizon = a.capture_flush_horizon()?;
            write("later")?;
            assert!(a.rotate_memtable()?);
            horizon.wait()?;
        }
        assert!(a.table_count() > 0);
        assert_eq!(a.sealed_memtable_count(), 0);
        assert_eq!(b.table_count(), 0);
        std::process::exit(DONE);
    }

    for ingest in [false, true] {
        let dir = tempfile::tempdir()?;
        let mut child = Command::new(std::env::current_exe()?);
        child
            .args(["--exact", "buffered_batch_survives_partial_flush"])
            .env(CHILD, dir.path());
        if ingest {
            child.env("FJALL_TEST_INGEST_CHILD", "1");
        }
        let status = child.status()?;
        assert_eq!(status.code(), Some(DONE));
        let db = Database::builder(dir.path()).open()?;
        let a = db.keyspace("a", KeyspaceCreateOptions::default)?;
        let b = db.keyspace("b", KeyspaceCreateOptions::default)?;
        for key in ["first", "later"] {
            assert_eq!(a.get(key)?.as_deref(), Some(b"left".as_slice()));
            assert_eq!(b.get(key)?.as_deref(), Some(b"right".as_slice()));
        }
    }
    Ok(())
}

#[test]
fn failed_rotation_stops_writes() -> fjall::Result<()> {
    let dir = tempfile::tempdir()?;
    let db = Database::builder(dir.path()).open()?;
    let a = db.keyspace("a", KeyspaceCreateOptions::default)?;
    a.insert("before", "ok")?;
    std::fs::create_dir(dir.path().join("1.jnl"))?;
    assert!(db.seal_active_journal_if(1).is_err());
    assert!(matches!(
        a.insert("after", "no"),
        Err(fjall::Error::Poisoned)
    ));
    assert!(matches!(
        db.seal_active_journal_if(1),
        Err(fjall::Error::Poisoned)
    ));
    Ok(())
}
