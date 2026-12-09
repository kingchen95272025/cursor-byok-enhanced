//! Initializes and configures SQLite storage.
use std::{str::FromStr, time::Duration};

use sqlx::{
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous},
    SqlitePool,
};

use crate::Result;

use super::{migrations, writer::WriteCoordinator};

#[derive(Clone)]
pub struct Store {
    pub(crate) pool: SqlitePool,
    pub(crate) writes: WriteCoordinator,
}

impl Store {
    pub async fn connect(database_url: &str) -> Result<Self> {
        Self::connect_mode(database_url, false).await
    }

    /// Lite mode keeps the whole database in process memory. The schema,
    /// migrations and every query stay identical; only the backing store
    /// changes, so no session data or call log reaches disk.
    pub async fn connect_lite() -> Result<Self> {
        Self::connect_mode("sqlite::memory:", true).await
    }

    async fn connect_mode(database_url: &str, in_memory: bool) -> Result<Self> {
        let mut options = SqliteConnectOptions::from_str(database_url)?
            .foreign_keys(true)
            .busy_timeout(Duration::from_secs(5));
        let mut pool = SqlitePoolOptions::new().max_connections(8);
        if in_memory {
            // A shared-cache in-memory database exists only while a connection
            // is open. Keep one connection for the life of the process and
            // never recycle it, otherwise an idle bridge would wake up to an
            // empty database with no schema.
            options = options
                .create_if_missing(false)
                .journal_mode(SqliteJournalMode::Memory)
                .synchronous(SqliteSynchronous::Normal)
                .shared_cache(true);
            pool = pool
                .min_connections(1)
                .idle_timeout(None::<Duration>)
                .max_lifetime(None::<Duration>);
        } else {
            options = options
                .create_if_missing(true)
                .journal_mode(SqliteJournalMode::Wal)
                .synchronous(SqliteSynchronous::Normal)
                .pragma("cache_size", "-8192")
                .pragma("mmap_size", "67108864");
        }
        let database_path = options.get_filename().to_owned();
        let pool = pool.connect_with(options).await?;
        migrations::run(&pool, &database_path).await?;
        Ok(Self {
            pool,
            writes: WriteCoordinator::default(),
        })
    }

    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }
}

pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}
