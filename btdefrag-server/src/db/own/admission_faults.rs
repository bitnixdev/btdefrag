//! SQLite failure points for the admission model. Triggers run after the
//! network/selection checks and before the transaction can be committed.
use super::OwnDb;
use crate::bep::bep_0044::MutableItem;
use anyhow::Result;

impl OwnDb {
    pub(crate) async fn block_cursor(&self) -> Result<()> {
        sqlx::query("CREATE TRIGGER interrupt_feed BEFORE INSERT ON settings
                        WHEN NEW.key LIKE 'bep39:%' BEGIN SELECT RAISE(ABORT,'blocked cursor'); END")
            .execute(&self.pool).await?;
        Ok(())
    }

    pub(crate) async fn supersede_on_insert(&self, item: &MutableItem) -> Result<()> {
        // A trigger's replacement is rolled back along with a refused file.
        let sql = format!(
            "CREATE TRIGGER interrupt_feed BEFORE INSERT ON downloads BEGIN
            UPDATE torrent_updates SET sequence={}, signature=X'{}', value=X'{}'
                WHERE public_key=X'{}' AND salt=X'{}'; END",
            item.sequence(),
            hex::encode(item.signature()),
            hex::encode(item.as_ref()),
            hex::encode(item.public_key()),
            hex::encode(item.salt())
        );
        sqlx::query(&sql).execute(&self.pool).await?;
        Ok(())
    }

    pub(crate) async fn clear_interruption(&self) -> Result<()> {
        sqlx::query("DROP TRIGGER interrupt_feed")
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}
