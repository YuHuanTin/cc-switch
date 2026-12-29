//! 数据库模块 - SQLite 数据持久化
//!
//! 此模块提供应用的核心数据存储功能，包括：
//! - 供应商配置管理
//! - MCP 服务器配置
//! - 提示词管理
//! - Skills 管理
//! - 通用设置存储
//!
//! ## 架构设计
//!
//! ```text
//! database/
//! ├── mod.rs        - Database 结构体 + 初始化
//! ├── schema.rs     - 表结构定义 + Schema 迁移
//! ├── backup.rs     - SQL 导入导出 + 快照备份入口（子模块位于 backup/）
//! ├── migration.rs  - JSON → SQLite 数据迁移
//! ├── read_cache.rs - 只读查询缓存
//! ├── tests.rs      - 数据库单元测试
//! └── dao/          - 数据访问对象
//!     ├── custom_icons.rs
//!     ├── failover.rs
//!     ├── mcp.rs
//!     ├── profiles.rs
//!     ├── prompts.rs
//!     ├── providers.rs
//!     ├── providers_seed.rs
//!     ├── proxy.rs
//!     ├── settings.rs
//!     ├── skills.rs
//!     ├── stream_check.rs
//!     ├── universal_providers.rs
//!     └── usage_rollup.rs
//! ```

pub(crate) mod backup;
mod dao;
mod migration;
mod read_cache;
mod schema;

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) use dao::providers_seed::is_official_account_card_id;

// DAO 类型导出供外部使用
pub use dao::custom_icons::{CustomIconEntry, CUSTOM_ICONS_KEY};
pub(crate) use dao::providers_seed::{
    is_official_seed_id, official_seed_for_app, CLAUDE_DESKTOP_OFFICIAL_PROVIDER_ID,
    CODEX_OFFICIAL_PROVIDER_ID, GROKBUILD_OFFICIAL_PROVIDER_ID, OFFICIAL_ACCOUNT_CARD_INFIX,
};
pub(crate) use dao::proxy::{PRICING_SOURCE_REQUEST, PRICING_SOURCE_RESPONSE};
pub use dao::FailoverQueueItem;
pub use dao::Profile;
pub use dao::UnreadableEntry;

use crate::app_config::AppType;
use crate::config::get_app_config_dir;
use crate::error::AppError;
use rusqlite::{hooks::Action, Connection};
use serde::Serialize;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

// DAO 方法通过 impl Database 提供，无需额外导出

/// 当前 Schema 版本号
/// 每次修改表结构时递增，并在 schema.rs 中添加相应的迁移逻辑
pub(crate) const SCHEMA_VERSION: i32 = 32;

// 默认 4 KiB 页大小下，每批最多回收 2 MiB。
const VACUUM_BATCH_PAGES: u32 = 512;

/// 独立日志数据库的版本号。
///
/// 日志库从当前完整结构开始创建，不复用配置库的历史迁移版本，避免
/// 配置库的 user_version 因日志结构变化再次增长。
pub(crate) const LOG_SCHEMA_VERSION: i32 = 2;

/// 安全地序列化 JSON，避免 unwrap panic
pub(crate) fn to_json_string<T: Serialize>(value: &T) -> Result<String, AppError> {
    serde_json::to_string(value)
        .map_err(|e| AppError::Config(format!("JSON serialization failed: {e}")))
}

/// 获取数据库的锁，锁中毒时清理后继续使用，见 [`lock_recovering`]。
macro_rules! lock_conn {
    ($mutex:expr) => {
        $crate::database::lock_recovering(&$mutex)?
    };
}

// 导出宏供子模块使用
pub(crate) use lock_conn;

/// 安全地获取日志数据库连接锁。
macro_rules! lock_logs_conn {
    ($mutex:expr) => {
        $crate::database::lock_recovering(&$mutex)?
    };
}

pub(crate) use lock_logs_conn;

/// 持锁的任务 panic 后 `Mutex` 会中毒，之后每次 `lock()` 都失败。整个应用共用一条
/// 数据库连接，中毒后托盘、供应商切换、退出时写回直连全都失败，只能重启进程。
/// 这里取回锁内的值，清理成功后清除中毒标记照常返回；清理失败则保持中毒并报错。
pub(crate) fn lock_recovering<T: RecoverPoisoned>(
    mutex: &Mutex<T>,
) -> Result<MutexGuard<'_, T>, AppError> {
    mutex.lock().or_else(|poisoned| {
        let mut guard = poisoned.into_inner();
        guard.recover_poisoned()?;
        mutex.clear_poison();
        log::warn!("数据库锁因持锁任务 panic 而中毒，已清理后继续使用");
        Ok(guard)
    })
}

/// 锁中毒后、继续使用锁内的值之前要做的清理。
pub(crate) trait RecoverPoisoned {
    fn recover_poisoned(&mut self) -> Result<(), AppError>;
}

impl RecoverPoisoned for Connection {
    /// rusqlite 的 `Transaction` 在 panic 展开时会自己回滚；这里兜底手写 `BEGIN` 等还停在
    /// 事务里的情况，否则之后的写入都会落进一个永远不会提交的事务。
    fn recover_poisoned(&mut self) -> Result<(), AppError> {
        if !self.is_autocommit() {
            if let Err(e) = self.execute_batch("ROLLBACK") {
                log::error!("数据库锁中毒后回滚未完成的事务失败: {e}");
            }
        }
        if self.is_autocommit() {
            Ok(())
        } else {
            Err(AppError::Database(
                "Mutex lock failed: connection is still in a transaction after poisoning".into(),
            ))
        }
    }
}

impl RecoverPoisoned for Option<crate::services::usage_stats::LogCountCache> {
    /// 只是加速用的缓存，清空后下次查询重新统计。
    fn recover_poisoned(&mut self) -> Result<(), AppError> {
        *self = None;
        Ok(())
    }
}

/// 数据库连接封装
///
/// 使用 Mutex 包装 Connection 以支持在多线程环境（如 Tauri State）中共享。
/// rusqlite::Connection 本身不是 Sync 的，因此需要这层包装。
#[derive(Clone)]
pub struct Database {
    pub(crate) conn: Arc<Mutex<Connection>>,
    pub(crate) read_cache: Arc<read_cache::ProxyReadCache>,
    // 不看启用：只是按应用个数定数组长度
    pub(crate) route_revisions: Arc<[AtomicU64; AppType::ALL.len()]>,
    pub(crate) logs_conn: Arc<Mutex<Connection>>,
    /// 请求日志总数缓存，见 `services::usage_stats::LogCountCache`
    pub(crate) log_count_cache: Arc<Mutex<Option<crate::services::usage_stats::LogCountCache>>>,
}

fn register_db_change_hook(conn: &Connection, cache: Arc<read_cache::ProxyReadCache>) {
    // DELETE without WHERE normally skips row hooks. Disable only that optimization
    // for cached tables, including when a prepared DELETE statement is reused.
    let ddl_cache = cache.clone();
    let mut dropping_table = None;
    conn.authorizer(Some(
        move |context: rusqlite::hooks::AuthContext<'_>| match context.action {
            rusqlite::hooks::AuthAction::DropTable { table_name }
            | rusqlite::hooks::AuthAction::DropTempTable { table_name } => {
                ddl_cache.invalidate_table(table_name);
                dropping_table = Some(table_name.to_owned());
                rusqlite::hooks::Authorization::Allow
            }
            // SQLite also authorizes DELETE as part of DROP TABLE. IGNORE there
            // would silently skip the DROP and break table-rebuilding migrations.
            rusqlite::hooks::AuthAction::Delete { table_name }
                if dropping_table.as_deref() == Some(table_name) =>
            {
                dropping_table = None;
                rusqlite::hooks::Authorization::Allow
            }
            rusqlite::hooks::AuthAction::Delete {
                table_name:
                    "settings"
                        | "proxy_config"
                        | "model_pricing"
                        | "providers"
                        | "provider_endpoints",
            } => rusqlite::hooks::Authorization::Ignore,
            _ => rusqlite::hooks::Authorization::Allow,
        },
    ));
    let rollback_cache = cache.clone();
    conn.rollback_hook(Some(move || rollback_cache.invalidate_all()));
    conn.update_hook(Some(
        move |action: Action, _database: &str, table: &str, _row_id: i64| match action {
            Action::SQLITE_INSERT | Action::SQLITE_UPDATE | Action::SQLITE_DELETE => {
                cache.invalidate_table(table);
                use crate::services::{auto_sync, s3_auto_sync, webdav_auto_sync};
                auto_sync::notify_db_changed::<webdav_auto_sync::WebDavAutoSync>(table);
                auto_sync::notify_db_changed::<s3_auto_sync::S3AutoSync>(table);
            }
            _ => {}
        },
    ));
}

impl Database {
    /// Requests capture this before reading routing policy so an overlapping
    /// policy change cannot stamp an old selection with the new revision.
    pub(crate) fn route_revision(&self, app: &AppType) -> u64 {
        self.route_revisions[app.clone() as usize].load(Ordering::Acquire)
    }

    pub(crate) fn advance_route_revision(&self, app: &AppType) {
        self.route_revisions[app.clone() as usize].fetch_add(1, Ordering::AcqRel);
    }

    fn configure_connection(conn: &Connection) -> Result<(), AppError> {
        conn.execute_batch(
            "PRAGMA busy_timeout = 5000;
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;
            PRAGMA temp_store = MEMORY;
            PRAGMA cache_size = -16000;",
        )
        .map_err(|e| AppError::Database(format!("Configure SQLite connection: {e}")))
    }

    /// Run synchronous SQLite/file work away from async executor workers.
    pub(crate) async fn run_blocking<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Database) -> Result<T, AppError> + Send + 'static,
    ) -> Result<T, AppError> {
        let db = self.clone();
        // Startup also calls these async DAOs through futures::executor::block_on
        // before entering Tokio. Tauri provides a runtime for that synchronous caller.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime
                .spawn_blocking(move || work(&db))
                .await
                .map_err(|e| AppError::Database(format!("Database worker failed: {e}")))?
        } else {
            tauri::async_runtime::spawn_blocking(move || work(&db))
                .await
                .map_err(|e| AppError::Database(format!("Database worker failed: {e}")))?
        }
    }

    /// Call after stopping proxy writes, before explicit process exit/restart.
    pub fn checkpoint_wal(&self) -> Result<(), AppError> {
        let conn = lock_conn!(self.conn);
        let busy: i64 = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))?;
        if busy != 0 {
            return Err(AppError::Database("WAL checkpoint is busy".into()));
        }
        Ok(())
    }

    /// 释放 SQLite 页缓存里不再活跃的冷页（如全量扫描、定期维护或进入轻量模式后），
    /// 避免 16 MiB 页缓存常驻物理内存。热路径配置读写已有 `ProxyReadCache` 兜底。
    pub fn shrink_memory(&self) {
        if let Ok(conn) = lock_recovering(&self.conn) {
            if let Err(e) = conn.execute_batch("PRAGMA shrink_memory;") {
                log::debug!("PRAGMA shrink_memory 失败: {e}");
            }
        }
    }

    /// 初始化数据库连接并创建表
    ///
    /// 数据库文件位于 `~/.cc-switch/cc-switch.db`。升级已有库前必须先备份成功，
    /// 否则返回 [`AppError::PreMigrationBackup`]，库保持原样。
    pub fn init() -> Result<Self, AppError> {
        Self::init_inner(true)
    }

    /// 同 [`Self::init`]，但升级前备份失败时只记日志、继续升级。只在用户明确选择后调用。
    pub(crate) fn init_allowing_failed_backup() -> Result<Self, AppError> {
        Self::init_inner(false)
    }

    fn init_inner(require_backup: bool) -> Result<Self, AppError> {
        let db_path = get_app_config_dir().join("cc-switch.db");
        let db_exists = db_path.exists();
        let logs_path = get_app_config_dir().join("cc-switch-logs.db");
        let logs_exists = logs_path.exists();

        // 确保父目录存在
        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| AppError::io(parent, e))?;
        }

        let conn = Connection::open(&db_path).map_err(|e| AppError::Database(e.to_string()))?;

        // 启用外键约束
        conn.execute("PRAGMA foreign_keys = ON;", [])
            .map_err(|e| AppError::Database(e.to_string()))?;
        if !db_exists {
            // For a brand-new database, configure incremental auto-vacuum
            // before creating any tables so no rebuild is needed later.
            conn.execute("PRAGMA auto_vacuum = INCREMENTAL;", [])
                .map_err(|e| AppError::Database(e.to_string()))?;
        }

        let logs_conn = Connection::open(&logs_path)
            .map_err(|e| AppError::Database(format!("打开日志数据库失败: {e}")))?;
        logs_conn
            .execute("PRAGMA foreign_keys = ON;", [])
            .map_err(|e| AppError::Database(format!("启用日志库外键约束失败: {e}")))?;
        if !logs_exists {
            logs_conn
                .execute("PRAGMA auto_vacuum = INCREMENTAL;", [])
                .map_err(|e| AppError::Database(format!("配置日志库 auto_vacuum 失败: {e}")))?;
        }
        // Keep credentials and request history private on Unix.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            for path in [&db_path, &logs_path] {
                if let Err(error) =
                    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
                {
                    log::warn!(
                        "Failed to restrict permissions on {}: {error}",
                        path.display()
                    );
                }
            }
        }
        Self::configure_connection(&logs_conn)?;
        Self::configure_connection(&conn)?;
        let read_cache = Arc::new(read_cache::ProxyReadCache {
            failover_reader: Some(Mutex::new(dao::failover::FailoverReader::open(&db_path)?)),
            ..Default::default()
        });
        register_db_change_hook(&conn, read_cache.clone());

        let db = Self {
            conn: Arc::new(Mutex::new(conn)),
            log_count_cache: Arc::new(Mutex::new(None)),
            read_cache,
            route_revisions: Arc::default(),
            logs_conn: Arc::new(Mutex::new(logs_conn)),
        };

        // Read the existing schema version and legacy log table status before any
        // table creation or compatibility changes: the original file must remain
        // recoverable if the mandatory pre-migration backup cannot be created.
        let config_version = {
            let conn = lock_conn!(db.conn);
            Self::get_user_version(&conn)?
        };
        let has_legacy_logs = {
            let conn = lock_conn!(db.conn);
            Self::has_legacy_log_tables(&conn)?
        };

        // Reject a DB produced by a newer app before create_tables performs
        // any DDL. The UI preflight is not a substitute for this guard.
        if config_version > SCHEMA_VERSION {
            return Err(AppError::Database(format!(
                "数据库版本过新（{config_version}），当前应用仅支持 {SCHEMA_VERSION}，请升级应用后再尝试。"
            )));
        }

        // An existing SQLite file may contain legacy user data even when
        // PRAGMA user_version is 0. Back it up before any schema writes;
        // only genuinely new installs may skip this safety gate.
        if db_exists && (config_version < SCHEMA_VERSION || has_legacy_logs) {
            if has_legacy_logs {
                log::info!(
                    "Creating pre-split database backup (v{config_version} → split log database)"
                );
            } else {
                log::info!(
                    "Creating pre-migration database backup (v{config_version} → v{SCHEMA_VERSION})"
                );
            }
            match db.backup_database_file() {
                Ok(Some(backup_path)) => {
                    log::info!(
                        "Pre-migration database backup created at {}",
                        backup_path.display()
                    );
                }
                Ok(None) if has_legacy_logs => {
                    let msg = "拆分日志表前未能创建数据库备份";
                    if require_backup {
                        return Err(AppError::PreMigrationBackup(msg.to_string()));
                    }
                    log::warn!("{msg}，按用户选择继续升级");
                }
                Ok(None) => {}
                Err(e) => {
                    if require_backup {
                        return Err(AppError::PreMigrationBackup(e.to_string()));
                    }
                    log::warn!(
                        "Pre-migration backup failed, continuing at the user's request: {e}"
                    );
                }
            }
        }

        if has_legacy_logs {
            // 先用原有完整 schema 迁移逻辑把旧库升级到当前结构，再拆出日志表。
            // 这样历史 v1-v19 数据迁移不会被新库的独立版本号打断。
            let conn = lock_conn!(db.conn);
            Self::create_tables_on_conn(&conn)?;
            Self::apply_schema_migrations_on_conn(&conn)?;
        } else {
            let conn = lock_conn!(db.conn);
            Self::create_config_tables_on_conn(&conn)?;
            if config_version < SCHEMA_VERSION {
                // 仅存在配置表但版本较旧的极端旧库仍复用历史迁移逻辑；临时补上日志表
                // 是为了兼容其中引用旧日志表的迁移步骤，迁移完成后立即删除。
                Self::create_log_tables_on_conn(&conn)?;
                Self::apply_schema_migrations_on_conn(&conn)?;
                Self::drop_legacy_log_tables(&conn)?;
            }
            if config_version == 0 {
                Self::set_user_version(&conn, SCHEMA_VERSION)?;
            }
        }

        {
            let logs_conn = lock_logs_conn!(db.logs_conn);
            Self::apply_log_schema_migrations_on_conn(&logs_conn)?;
        }

        if has_legacy_logs {
            db.migrate_legacy_log_tables(&db_path)?;
        }
        db.refresh_provider_catalog_cache()?;
        if let Err(e) = db.ensure_incremental_auto_vacuum() {
            log::warn!("Failed to ensure incremental auto-vacuum: {e}");
        }
        db.ensure_model_pricing_seeded()?;
        if let Err(e) = crate::services::model_pricing::sync_local_model_pricing(&db) {
            log::warn!("Failed to sync local model pricing file: {e}");
        }

        // Log rollup/pruning and vacuum (of both the config and the log database)
        // run in periodic_backup_if_needed after startup recovery, on a blocking
        // worker. Doing them here holds up the main window and repeats the same
        // maintenance during startup.

        Ok(db)
    }

    /// 读取磁盘上数据库的 `user_version`；仅当它比应用支持的 [`SCHEMA_VERSION`]
    /// 更新时返回 `Some(version)`。
    ///
    /// 用于初始化失败后判断是否为「数据库版本过新（应用过旧，需升级应用）」的可恢复
    /// 场景——此时不应反复弹出无效的重试对话框，而应引导用户在应用内升级。
    pub fn stored_user_version_exceeds_supported(
        db_path: &std::path::Path,
    ) -> Result<Option<i32>, AppError> {
        if !db_path.exists() {
            return Ok(None);
        }
        let conn = Connection::open(db_path).map_err(|e| AppError::Database(e.to_string()))?;
        let version = Self::get_user_version(&conn)?;
        Ok((version > SCHEMA_VERSION).then_some(version))
    }

    /// 创建内存数据库（用于测试）
    pub fn memory() -> Result<Self, AppError> {
        let conn = Connection::open_in_memory().map_err(|e| AppError::Database(e.to_string()))?;
        let logs_conn =
            Connection::open_in_memory().map_err(|e| AppError::Database(e.to_string()))?;

        // 启用外键约束
        conn.execute("PRAGMA foreign_keys = ON;", [])
            .map_err(|e| AppError::Database(e.to_string()))?;
        conn.execute("PRAGMA auto_vacuum = INCREMENTAL;", [])
            .map_err(|e| AppError::Database(e.to_string()))?;
        logs_conn
            .execute("PRAGMA foreign_keys = ON;", [])
            .map_err(|e| AppError::Database(e.to_string()))?;
        Self::configure_connection(&logs_conn)?;
        Self::configure_connection(&conn)?;
        let read_cache = Arc::new(read_cache::ProxyReadCache::default());
        register_db_change_hook(&conn, read_cache.clone());

        let db = Self {
            conn: Arc::new(Mutex::new(conn)),
            log_count_cache: Arc::new(Mutex::new(None)),
            read_cache,
            route_revisions: Arc::default(),
            logs_conn: Arc::new(Mutex::new(logs_conn)),
        };
        db.create_tables()?;
        {
            let conn = lock_conn!(db.conn);
            Self::set_user_version(&conn, SCHEMA_VERSION)?;
            register_db_change_hook(&conn, db.read_cache.clone());
        }
        {
            let logs_conn = lock_logs_conn!(db.logs_conn);
            Self::set_user_version(&logs_conn, LOG_SCHEMA_VERSION)?;
        }
        db.refresh_provider_catalog_cache()?;
        db.ensure_model_pricing_seeded()?;

        Ok(db)
    }

    fn has_legacy_log_tables(conn: &Connection) -> Result<bool, AppError> {
        for table in [
            "proxy_request_logs",
            "usage_daily_rollups",
            "stream_check_logs",
            "provider_health",
            "session_log_sync",
            "session_usage_dedup",
        ] {
            if Self::table_exists(conn, table)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn drop_legacy_log_tables(conn: &Connection) -> Result<(), AppError> {
        for table in [
            "provider_health",
            "proxy_request_logs",
            "stream_check_logs",
            "usage_daily_rollups",
            "session_log_sync",
            "session_usage_dedup",
            "provider_catalog_cache",
        ] {
            conn.execute(&format!("DROP TABLE IF EXISTS {table}"), [])
                .map_err(|e| AppError::Database(format!("删除旧日志表 {table} 失败: {e}")))?;
        }
        Ok(())
    }

    fn migrate_legacy_log_tables(&self, legacy_path: &Path) -> Result<(), AppError> {
        let conn = lock_conn!(self.conn);
        let logs_conn = lock_logs_conn!(self.logs_conn);

        logs_conn
            .execute(
                "ATTACH DATABASE ?1 AS legacy",
                [legacy_path.to_string_lossy().as_ref()],
            )
            .map_err(|e| AppError::Database(format!("挂载旧配置数据库失败: {e}")))?;

        let tables = [
            (
                "provider_health",
                "provider_id, app_type, is_healthy, consecutive_failures, last_success_at, last_failure_at, last_error, updated_at",
            ),
            (
                "proxy_request_logs",
                "request_id, provider_id, app_type, model, request_model, pricing_model, reasoning_effort, pricing_tier, input_tokens, output_tokens, cache_read_tokens, cache_creation_tokens, input_token_semantics, input_cost_usd, output_cost_usd, cache_read_cost_usd, cache_creation_cost_usd, total_cost_usd, latency_ms, first_token_ms, duration_ms, status_code, error_message, session_id, provider_type, is_streaming, cost_multiplier, created_at, data_source",
            ),
            (
                "stream_check_logs",
                "id, provider_id, provider_name, app_type, status, success, message, response_time_ms, http_status, model_used, retry_count, tested_at",
            ),
            (
                "usage_daily_rollups",
                "date, app_type, provider_id, model, request_model, pricing_model, request_count, success_count, input_tokens, output_tokens, cache_read_tokens, cache_creation_tokens, input_token_semantics, total_cost_usd, avg_latency_ms",
            ),
            (
                "session_log_sync",
                "file_path, last_modified, last_line_offset, last_synced_at, last_byte_offset, last_tail_fingerprint, parser_state, reasoning_effort_synced",
            ),
            (
                "session_usage_dedup",
                "data_source, request_id, semantic_id, has_entry_id",
            ),
        ];

        for (table, columns) in tables {
            if !Self::table_exists(&conn, table)? {
                continue;
            }
            let sql = format!(
                "INSERT OR REPLACE INTO {table} ({columns}) SELECT {columns} FROM legacy.{table}"
            );
            logs_conn
                .execute(&sql, [])
                .map_err(|e| AppError::Database(format!("迁移日志表 {table} 失败: {e}")))?;

            let source_count: i64 =
                conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                    row.get(0)
                })?;
            let target_count: i64 =
                logs_conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                    row.get(0)
                })?;
            if target_count < source_count {
                return Err(AppError::Database(format!(
                    "迁移日志表 {table} 校验失败：源 {source_count} 行，目标 {target_count} 行"
                )));
            }
        }

        let integrity: String = logs_conn
            .query_row("PRAGMA main.integrity_check", [], |row| row.get(0))
            .map_err(|e| AppError::Database(format!("校验日志数据库失败: {e}")))?;
        if integrity != "ok" {
            return Err(AppError::Database(format!(
                "日志数据库完整性校验失败: {integrity}"
            )));
        }

        logs_conn
            .execute_batch("DETACH DATABASE legacy;")
            .map_err(|e| AppError::Database(format!("卸载旧配置数据库失败: {e}")))?;
        Self::drop_legacy_log_tables(&conn)?;
        conn.execute_batch("VACUUM;")
            .map_err(|e| AppError::Database(format!("压缩配置数据库失败: {e}")))?;
        Ok(())
    }

    /// Refresh the tiny provider-name projection used by log-side statistics.
    /// The request/usage tables remain exclusively in `logs_conn`; this cache
    /// only avoids cross-connection joins between SQLite connections.
    pub(crate) fn refresh_provider_catalog_cache(&self) -> Result<(), AppError> {
        let providers = {
            let conn = lock_conn!(self.conn);
            let mut stmt = conn
                .prepare("SELECT id, app_type, name FROM providers")
                .map_err(|e| AppError::Database(format!("读取供应商目录失败: {e}")))?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| AppError::Database(format!("读取供应商目录失败: {e}")))?;
            rows
        };

        let logs_conn = lock_logs_conn!(self.logs_conn);
        let tx = logs_conn
            .unchecked_transaction()
            .map_err(|e| AppError::Database(format!("刷新供应商目录失败: {e}")))?;
        tx.execute("DELETE FROM provider_catalog_cache", [])
            .map_err(|e| AppError::Database(format!("清理供应商目录缓存失败: {e}")))?;
        {
            let mut stmt = tx
                .prepare(
                    "INSERT INTO provider_catalog_cache (provider_id, app_type, name)
                     VALUES (?1, ?2, ?3)",
                )
                .map_err(|e| AppError::Database(format!("准备供应商目录缓存失败: {e}")))?;
            for (id, app_type, name) in providers {
                stmt.execute(rusqlite::params![id, app_type, name])
                    .map_err(|e| AppError::Database(format!("写入供应商目录缓存失败: {e}")))?;
            }
        }
        tx.commit()
            .map_err(|e| AppError::Database(format!("提交供应商目录缓存失败: {e}")))?;
        Ok(())
    }

    pub(crate) fn get_auto_vacuum_mode(conn: &Connection) -> Result<i32, AppError> {
        conn.query_row("PRAGMA auto_vacuum;", [], |row| row.get(0))
            .map_err(|e| AppError::Database(format!("读取 auto_vacuum 失败: {e}")))
    }

    /// 每批独立提交并释放连接锁，前台查询不必等待整个空闲页列表清空。
    /// 用启动本轮时的空闲页数确定批数上限，避免并发删除让维护一直跑下去。
    /// 如果中途退出，下次启动按剩余空闲页继续。
    fn incremental_vacuum_in_batches(
        connection: &Mutex<Connection>,
        mut between_batches: impl FnMut(),
    ) -> Result<(), AppError> {
        let pages: u32 =
            lock_recovering(connection)?
                .query_row("PRAGMA freelist_count", [], |row| row.get(0))?;
        let sql = format!("PRAGMA incremental_vacuum({VACUUM_BATCH_PAGES})");
        for batch in 0..pages.div_ceil(VACUUM_BATCH_PAGES) {
            if batch > 0 {
                between_batches();
            }
            let conn = lock_recovering(connection)?;
            let mut stmt = conn.prepare(&sql)?;
            let mut rows = stmt.query([])?;
            // 每释放一页产出一行；execute_batch 只 step 一次，只能回收 1 页。
            let mut reclaimed = 0;
            while rows.next()?.is_some() {
                reclaimed += 1;
            }
            if reclaimed < VACUUM_BATCH_PAGES {
                break;
            }
        }
        Ok(())
    }

    fn has_user_tables(conn: &Connection) -> Result<bool, AppError> {
        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
                [],
                |row| row.get(0),
            )
            .map_err(|e| AppError::Database(format!("读取表数量失败: {e}")))?;
        Ok(count > 0)
    }

    pub(crate) fn ensure_incremental_auto_vacuum_on_conn(
        conn: &Connection,
    ) -> Result<bool, AppError> {
        let mode = Self::get_auto_vacuum_mode(conn)?;
        if mode == 2 {
            return Ok(false);
        }

        let has_tables = Self::has_user_tables(conn)?;
        conn.execute("PRAGMA auto_vacuum = INCREMENTAL;", [])
            .map_err(|e| AppError::Database(format!("设置 auto_vacuum 失败: {e}")))?;

        if !has_tables {
            return Ok(false);
        }

        conn.execute("VACUUM;", [])
            .map_err(|e| AppError::Database(format!("执行 VACUUM 失败: {e}")))?;
        conn.execute("PRAGMA foreign_keys = ON;", [])
            .map_err(|e| AppError::Database(format!("恢复 foreign_keys 失败: {e}")))?;
        Ok(true)
    }

    pub(crate) fn ensure_incremental_auto_vacuum(&self) -> Result<bool, AppError> {
        let mode = {
            let conn = lock_conn!(self.conn);
            Self::get_auto_vacuum_mode(&conn)?
        };
        if mode == 2 {
            return Ok(false);
        }

        let has_tables = {
            let conn = lock_conn!(self.conn);
            Self::has_user_tables(&conn)?
        };
        if has_tables {
            log::info!(
                "Detected auto_vacuum={mode}, rebuilding database to enable incremental vacuum"
            );
            self.backup_database_file()?;
        }

        let rebuilt = {
            let conn = lock_conn!(self.conn);
            Self::ensure_incremental_auto_vacuum_on_conn(&conn)?
        };

        if rebuilt {
            log::info!("Incremental auto-vacuum enabled after database rebuild");
        } else {
            log::info!("Incremental auto-vacuum configured for new database");
        }

        Ok(rebuilt)
    }

    /// 检查 MCP 服务器表是否为空
    pub fn is_mcp_table_empty(&self) -> Result<bool, AppError> {
        let conn = lock_conn!(self.conn);
        let count: i64 = conn
            .query_row("SELECT COUNT(*) FROM mcp_servers", [], |row| row.get(0))
            .map_err(|e| AppError::Database(e.to_string()))?;
        Ok(count == 0)
    }

    /// 检查提示词表是否为空
    pub fn is_prompts_table_empty(&self) -> Result<bool, AppError> {
        let conn = lock_conn!(self.conn);
        let count: i64 = conn
            .query_row("SELECT COUNT(*) FROM prompts", [], |row| row.get(0))
            .map_err(|e| AppError::Database(e.to_string()))?;
        Ok(count == 0)
    }
}

#[cfg(all(test, unix))]
mod permission_tests {
    use super::Database;
    use crate::test_support::TempUserHome;
    use serial_test::serial;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    #[serial]
    fn database_init_restricts_db_file_to_0600_on_unix() {
        let _home = TempUserHome::new();
        let _db = Database::init().expect("Database::init");
        let db_path = crate::config::get_app_config_dir().join("cc-switch.db");
        let mode = std::fs::metadata(&db_path)
            .expect("db metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(
            mode, 0o600,
            "cc-switch.db contains credentials and must be 0600 on Unix, got {mode:o}"
        );
    }
}
