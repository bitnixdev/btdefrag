use anyhow::{Context, Result};
use log::{debug, info};
use std::collections::HashMap;
use tokio_postgres::{Client, NoTls};

/// Read-only connection to the bitmagnet PostgreSQL database.
pub struct BitmagnetDb {
    client: Client,
}

/// A torrent candidate matched by file size.
#[derive(Debug, Clone)]
pub struct SizeMatchCandidate {
    pub info_hash: Vec<u8>,
    pub path: String,
    pub size: i64,
    pub file_index: i32,
}

/// Seeder information for a torrent.
#[derive(Debug, Clone, Copy)]
pub struct SeederInfo {
    pub seeders: i32,
    pub leechers: i32,
}

/// Piece data for a torrent.
#[derive(Debug, Clone)]
pub struct PieceData {
    pub piece_length: i64,
    pub pieces: Vec<u8>,
}

impl BitmagnetDb {
    /// Connect to the bitmagnet database.
    pub async fn connect(db_url: &str) -> Result<Self> {
        info!("connecting to bitmagnet PostgreSQL");
        let (client, connection) = tokio_postgres::connect(db_url, NoTls)
            .await
            .context("failed to connect to bitmagnet PostgreSQL")?;

        // Spawn the connection handler
        tokio::spawn(async move {
            if let Err(e) = connection.await {
                log::error!("bitmagnet database connection error: {}", e);
            }
        });

        info!("connected to bitmagnet PostgreSQL");
        Ok(Self { client })
    }

    /// Check if the connection is alive.
    pub async fn ping(&self) -> Result<()> {
        self.client
            .simple_query("SELECT 1")
            .await
            .context("bitmagnet ping failed")?;
        Ok(())
    }

    /// Find torrents containing a file of the given size, excluding a specific info_hash.
    pub async fn find_size_matches(
        &self,
        size: i64,
        exclude_info_hash: &[u8],
    ) -> Result<Vec<SizeMatchCandidate>> {
        let rows = self
            .client
            .query(
                "SELECT DISTINCT tf.info_hash, tf.path, tf.size, tf.index
                 FROM torrent_files tf
                 WHERE tf.size = $1 AND tf.info_hash != $2",
                &[&size, &exclude_info_hash],
            )
            .await
            .context("query torrent_files by size failed")?;

        Ok(rows
            .iter()
            .map(|row| SizeMatchCandidate {
                info_hash: row.get(0),
                path: row.get(1),
                size: row.get(2),
                file_index: row.get(3),
            })
            .collect())
    }

    /// Get seeder counts from torrent_contents for a set of info_hashes.
    pub async fn get_seeders(
        &self,
        info_hashes: &[Vec<u8>],
        min_seeders: i32,
    ) -> Result<HashMap<Vec<u8>, SeederInfo>> {
        let rows = self
            .client
            .query(
                "SELECT tc.info_hash, COALESCE(tc.seeders, 0) as seeders,
                        COALESCE(tc.leechers, 0) as leechers
                 FROM torrent_contents tc
                 WHERE tc.info_hash = ANY($1) AND COALESCE(tc.seeders, 0) >= $2",
                &[&info_hashes, &min_seeders],
            )
            .await
            .context("query torrent_contents for seeders failed")?;

        let mut map = HashMap::new();
        for row in &rows {
            let ih: Vec<u8> = row.get(0);
            map.insert(
                ih,
                SeederInfo {
                    seeders: row.get(1),
                    leechers: row.get(2),
                },
            );
        }
        debug!(
            "{} candidates have seeders from torrent_contents",
            map.len()
        );

        // Fallback: torrents_torrent_sources for any not found
        let missing: Vec<Vec<u8>> = info_hashes
            .iter()
            .filter(|h| !map.contains_key(*h))
            .cloned()
            .collect();

        if !missing.is_empty() {
            debug!(
                "querying torrents_torrent_sources fallback for {} candidates",
                missing.len()
            );
            let fallback_rows = self
                .client
                .query(
                    "SELECT tts.info_hash, MAX(COALESCE(tts.seeders, 0)) as seeders,
                            MAX(COALESCE(tts.leechers, 0)) as leechers
                     FROM torrents_torrent_sources tts
                     WHERE tts.info_hash = ANY($1)
                     GROUP BY tts.info_hash
                     HAVING MAX(COALESCE(tts.seeders, 0)) >= $2",
                    &[&missing, &min_seeders],
                )
                .await
                .context("query torrents_torrent_sources fallback failed")?;

            for row in &fallback_rows {
                let ih: Vec<u8> = row.get(0);
                map.insert(
                    ih,
                    SeederInfo {
                        seeders: row.get(1),
                        leechers: row.get(2),
                    },
                );
            }
        }

        Ok(map)
    }

    /// Get torrent names for a set of info_hashes.
    pub async fn get_torrent_names(
        &self,
        info_hashes: &[Vec<u8>],
    ) -> Result<HashMap<Vec<u8>, String>> {
        let rows = self
            .client
            .query(
                "SELECT t.info_hash, t.name FROM torrents t WHERE t.info_hash = ANY($1)",
                &[&info_hashes],
            )
            .await
            .context("query torrents for names failed")?;

        Ok(rows
            .iter()
            .map(|row| {
                let ih: Vec<u8> = row.get(0);
                let name: String = row.get(1);
                (ih, name)
            })
            .collect())
    }

    /// Get piece data for a set of info_hashes.
    pub async fn get_piece_data(
        &self,
        info_hashes: &[Vec<u8>],
    ) -> Result<HashMap<Vec<u8>, PieceData>> {
        let rows = self
            .client
            .query(
                "SELECT tp.info_hash, tp.piece_length, tp.pieces
                 FROM torrent_pieces tp
                 WHERE tp.info_hash = ANY($1)",
                &[&info_hashes],
            )
            .await
            .context("query torrent_pieces failed")?;

        Ok(rows
            .iter()
            .map(|row| {
                let ih: Vec<u8> = row.get(0);
                let piece_length: i64 = row.get(1);
                let pieces: Vec<u8> = row.get(2);
                (
                    ih,
                    PieceData {
                        piece_length,
                        pieces,
                    },
                )
            })
            .collect())
    }

    /// Get file lists for torrents, ordered by index.
    pub async fn get_torrent_files(
        &self,
        info_hashes: &[Vec<u8>],
    ) -> Result<HashMap<Vec<u8>, Vec<(i32, String, i64)>>> {
        let rows = self
            .client
            .query(
                "SELECT tf.info_hash, tf.index, tf.path, tf.size
                 FROM torrent_files tf
                 WHERE tf.info_hash = ANY($1)
                 ORDER BY tf.info_hash, tf.index",
                &[&info_hashes],
            )
            .await
            .context("query torrent_files for file lists failed")?;

        let mut map: HashMap<Vec<u8>, Vec<(i32, String, i64)>> = HashMap::new();
        for row in &rows {
            let ih: Vec<u8> = row.get(0);
            let idx: i32 = row.get(1);
            let path: String = row.get(2);
            let size: i64 = row.get(3);
            map.entry(ih).or_default().push((idx, path, size));
        }
        Ok(map)
    }

    /// Search for files by name patterns and/or exact sizes.
    pub async fn search_files(
        &self,
        file_names: &[String],
        file_sizes: &[i64],
    ) -> Result<Vec<SizeMatchCandidate>> {
        if file_names.is_empty() && file_sizes.is_empty() {
            anyhow::bail!("at least one of file_names or file_sizes is required");
        }

        let rows = if !file_names.is_empty() && !file_sizes.is_empty() {
            let patterns: Vec<String> = file_names.iter().map(|n| format!("%{}%", n)).collect();
            // Build dynamic query
            let name_clauses: Vec<String> = (1..=patterns.len())
                .map(|i| format!("tf.path ILIKE ${}", i))
                .collect();
            let query = format!(
                "SELECT DISTINCT tf.info_hash, tf.path, tf.size, tf.index
                 FROM torrent_files tf
                 WHERE ({}) AND tf.size = ANY(${})",
                name_clauses.join(" OR "),
                patterns.len() + 1
            );
            let mut params: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = Vec::new();
            for p in &patterns {
                params.push(p);
            }
            params.push(&file_sizes);
            self.client.query(&query, &params).await?
        } else if !file_names.is_empty() {
            let patterns: Vec<String> = file_names.iter().map(|n| format!("%{}%", n)).collect();
            let name_clauses: Vec<String> = (1..=patterns.len())
                .map(|i| format!("tf.path ILIKE ${}", i))
                .collect();
            let query = format!(
                "SELECT DISTINCT tf.info_hash, tf.path, tf.size, tf.index
                 FROM torrent_files tf
                 WHERE {}",
                name_clauses.join(" OR ")
            );
            let mut params: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = Vec::new();
            for p in &patterns {
                params.push(p);
            }
            self.client.query(&query, &params).await?
        } else {
            self.client
                .query(
                    "SELECT DISTINCT tf.info_hash, tf.path, tf.size, tf.index
                     FROM torrent_files tf
                     WHERE tf.size = ANY($1)",
                    &[&file_sizes],
                )
                .await?
        };

        Ok(rows
            .iter()
            .map(|row| SizeMatchCandidate {
                info_hash: row.get(0),
                path: row.get(1),
                size: row.get(2),
                file_index: row.get(3),
            })
            .collect())
    }
}
