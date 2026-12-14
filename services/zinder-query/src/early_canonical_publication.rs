//! Early canonical publication for chain-only reads.
//!
//! The wallet-serving pair publisher catches each candidate generation's
//! canonical secondary up before its wallet secondary. Once that canonical
//! secondary admits the writer's fence, it already serves every chain-only
//! read at the new tip; only the wallet half is still behind. With early
//! publication on, the publisher shares that same secondary, read-only, as an
//! early canonical view, and stops catching it up until the pair it belongs to
//! is published. No second store handle and no second block cache exist: the
//! view is the candidate generation's own canonical secondary, on the
//! publisher's shared cache.
//!
//! The view only ever moves forward. A view is replaced only by one at a newer
//! chain epoch, and it is withdrawn only once the publisher publishes a pair at
//! that epoch or a newer one, which serves at least the same tip unless the
//! chain reorganized. A chain-only answer therefore never falls back from the
//! early view to an older pair.

use std::sync::Arc;

use parking_lot::Mutex;
use zinder_core::ChainEpoch;

use crate::RocksDbCanonicalReader;

/// The canonical view the pair publisher publishes ahead of its pair.
#[derive(Clone)]
pub struct EarlyCanonical {
    reader: Arc<RocksDbCanonicalReader>,
    chain_epoch: ChainEpoch,
}

impl EarlyCanonical {
    /// The reader of the candidate generation's canonical secondary.
    #[must_use]
    pub fn reader(&self) -> &Arc<RocksDbCanonicalReader> {
        &self.reader
    }

    /// The chain epoch the view serves.
    #[must_use]
    pub const fn chain_epoch(&self) -> ChainEpoch {
        self.chain_epoch
    }
}

impl std::fmt::Debug for EarlyCanonical {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EarlyCanonical")
            .field("chain_epoch", &self.chain_epoch)
            .finish_non_exhaustive()
    }
}

/// Shared handle to the early canonical view of one pair publisher.
///
/// Clones share one view. The publisher offers views and withdraws them; the
/// serving adapter reads the current one.
#[derive(Clone, Debug, Default)]
pub struct EarlyCanonicalPublication {
    current: Arc<Mutex<Option<EarlyCanonical>>>,
}

impl EarlyCanonicalPublication {
    /// Creates a handle with no view.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The view chain-only reads may use now, if any.
    #[must_use]
    pub fn current(&self) -> Option<EarlyCanonical> {
        self.current.lock().clone()
    }

    /// Publishes `reader` at `chain_epoch` unless the current view is at that
    /// epoch or a newer one, and returns whether it did. The pair publisher
    /// calls it; it is public so adapters can be tested against a view.
    #[must_use]
    pub fn offer(&self, reader: Arc<RocksDbCanonicalReader>, chain_epoch: ChainEpoch) -> bool {
        let mut current = self.current.lock();
        let newer = current
            .as_ref()
            .is_none_or(|view| chain_epoch.id > view.chain_epoch.id);
        if newer {
            *current = Some(EarlyCanonical {
                reader,
                chain_epoch,
            });
        }
        drop(current);
        newer
    }

    /// Withdraws the view once a pair at `pair_epoch` serves it: the pair's
    /// epoch is the view's or a newer one. Returns whether it withdrew one.
    #[must_use]
    pub fn supersede(&self, pair_epoch: &ChainEpoch) -> bool {
        let mut current = self.current.lock();
        let withdraw = current
            .as_ref()
            .is_some_and(|view| pair_epoch.id >= view.chain_epoch.id);
        if withdraw {
            *current = None;
        }
        drop(current);
        withdraw
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use zinder_core::{ChainEpochId, Network};
    use zinder_store::RawBlobRetention;
    use zinder_testkit::{
        ChainFixture, WalletServingStoreFixture, sample_regtest_upgrade_activations,
    };

    use super::EarlyCanonicalPublication;
    use crate::{CanonicalReader as _, RocksDbCanonicalReader};

    fn reader() -> eyre::Result<(WalletServingStoreFixture, Arc<RocksDbCanonicalReader>)> {
        let chain = ChainFixture::new(Network::ZcashRegtest)
            .with_raw_blob_retention(RawBlobRetention::None)
            .extend_blocks(3);
        let mut store =
            WalletServingStoreFixture::from_chain(&chain, &sample_regtest_upgrade_activations())?;
        let (canonical, _wallet) = store.take_readers()?;
        Ok((store, Arc::new(RocksDbCanonicalReader::new(canonical)?)))
    }

    #[test]
    fn a_view_only_moves_to_newer_epochs() -> eyre::Result<()> {
        let (_store, reader) = reader()?;
        let mut epoch = reader.chain_epoch();
        let early = EarlyCanonicalPublication::new();
        epoch.id = ChainEpochId::new(5);
        assert!(early.offer(Arc::clone(&reader), epoch));
        let mut older = epoch;
        older.id = ChainEpochId::new(4);
        assert!(!early.offer(Arc::clone(&reader), older));
        assert!(!early.offer(Arc::clone(&reader), epoch));
        assert_eq!(
            early.current().map(|view| view.chain_epoch().id),
            Some(epoch.id)
        );
        let mut newer = epoch;
        newer.id = ChainEpochId::new(6);
        assert!(early.offer(reader, newer));
        assert_eq!(
            early.current().map(|view| view.chain_epoch().id),
            Some(newer.id)
        );
        Ok(())
    }

    #[test]
    fn only_a_pair_at_the_views_epoch_or_newer_withdraws_it() -> eyre::Result<()> {
        let (_store, reader) = reader()?;
        let mut epoch = reader.chain_epoch();
        epoch.id = ChainEpochId::new(5);
        let early = EarlyCanonicalPublication::new();
        assert!(early.offer(reader, epoch));
        let mut older_pair = epoch;
        older_pair.id = ChainEpochId::new(4);
        assert!(!early.supersede(&older_pair));
        assert!(
            early.current().is_some(),
            "an older pair never withdraws the view"
        );
        assert!(early.supersede(&epoch));
        assert!(early.current().is_none());
        Ok(())
    }
}
