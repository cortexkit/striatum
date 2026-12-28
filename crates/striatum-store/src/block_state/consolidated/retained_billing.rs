use super::{Connection, Shards, StoredBlock};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Evidence {
    pub(super) evidence_at: i64,
    pub(super) cleared_at: i64,
    pub(super) fingerprint: Option<String>,
}

impl Evidence {
    pub(super) fn from_block(row: &StoredBlock) -> Option<Self> {
        if row.source_present || !row.is_origin() || !is_billing_origin(&row.block.kind) {
            return None;
        }
        Some(Self {
            evidence_at: row.block.evidence_at,
            cleared_at: row.cleared_at?,
            fingerprint: row.listing_fingerprint.clone(),
        })
    }
}

pub(super) fn is_billing_origin(kind: &str) -> bool {
    matches!(kind, "credential" | "pool_billing")
}

/// Inactive rows stay out of the live block index. Track their SQLite rowids
/// so an ordinary capture can discard the evidence on deletion or reactivation.
#[derive(Clone, Default, PartialEq, Eq)]
pub(super) struct RetainedBilling {
    rowids: Shards<i64, String>,
    entries: Shards<String, (i64, Evidence)>,
}

impl RetainedBilling {
    pub(super) fn load(conn: &Connection) -> rusqlite::Result<Self> {
        let mut billing = Self::default();
        let mut query = conn.prepare(&format!(
            "{} SELECT rowid,kind,origin_key,evidence_at,cleared_at,listing_fingerprint
             FROM block WHERE kind IN ('credential','pool_billing') AND is_origin=1
               AND source_present=0 AND cleared_at IS NOT NULL",
            super::super::MAINTENANCE_READ,
        ))?;
        let mut rows = query.query([])?;
        while let Some(row) = rows.next()? {
            let key =
                serde_json::json!([row.get::<_, String>(1)?, row.get::<_, String>(2)?]).to_string();
            billing.replace(
                row.get(0)?,
                &key,
                Some(Evidence {
                    evidence_at: row.get(3)?,
                    cleared_at: row.get(4)?,
                    fingerprint: row.get(5)?,
                }),
            );
        }
        Ok(billing)
    }

    pub(super) fn get(&self, key: &String) -> Option<&Evidence> {
        self.entries.get(key).map(|(_, evidence)| evidence)
    }

    pub(super) fn replace(&mut self, rowid: i64, key: &String, evidence: Option<Evidence>) {
        if let Some(old_key) = self.rowids.remove(&rowid) {
            self.entries.remove(&old_key);
        }
        if let Some(evidence) = evidence {
            if let Some((old_id, _)) = self.entries.get(key) {
                self.rowids.remove(old_id);
            }
            self.rowids.insert(rowid, key.clone());
            self.entries.insert(key.clone(), (rowid, evidence));
        }
    }
}
