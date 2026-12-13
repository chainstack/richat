use {
    crate::{channel::ParsedMessage, metrics},
    ::metrics::gauge,
    foldhash::quality::RandomState,
    futures::future::TryFutureExt,
    richat_proto::geyser::{CommitmentLevel as CommitmentLevelProto, SlotStatus},
    solana_clock::{MAX_PROCESSING_AGE, Slot},
    std::{collections::HashMap, future::Future, sync::Arc},
    tokio::sync::{mpsc, oneshot},
    tonic::Status,
};

#[derive(Debug, Default, Clone)]
pub struct BlockMeta {
    pub slot: Slot,
    pub blockhash: Arc<String>,
    pub block_height: Slot,

    processed: bool, // flag, means that we received block meta message
    confirmed: bool,
    finalized: bool,
}

#[derive(Debug, Default)]
struct BlockStatus {
    last_valid_block_height: Slot,

    processed: bool, // flag, means that we received block meta message
    confirmed: bool,
    finalized: bool,
}

#[derive(Debug, Clone)]
pub struct BlockMetaStorage {
    messages_tx: mpsc::UnboundedSender<ParsedMessage>,
    requests_tx: mpsc::Sender<Request>,
}

impl BlockMetaStorage {
    pub fn new(request_queue_size: usize) -> (Self, impl Future<Output = anyhow::Result<()>>) {
        let (messages_tx, messages_rx) = mpsc::unbounded_channel();
        let (requests_tx, requests_rx) = mpsc::channel(request_queue_size);

        let me = Self {
            messages_tx,
            requests_tx,
        };
        let fut = tokio::spawn(Self::work(messages_rx, requests_rx)).map_err(anyhow::Error::new);

        (me, fut)
    }

    async fn work(
        mut messages_rx: mpsc::UnboundedReceiver<ParsedMessage>,
        mut requests_rx: mpsc::Receiver<Request>,
    ) {
        let mut blocks = HashMap::<Slot, BlockMeta, RandomState>::default();
        let mut blockhashes = HashMap::<Arc<String>, BlockStatus, RandomState>::default();
        let mut processed = 0;
        let mut confirmed = 0;
        let mut finalized = 0;

        loop {
            tokio::select! {
                biased;
                message = messages_rx.recv() => match message {
                    Some(ParsedMessage::Slot(msg)) => {
                        let slot = msg.slot();
                        let status = msg.status();
                        if status == SlotStatus::SlotConfirmed {
                            let entry = blocks.entry(slot).or_default();
                            entry.confirmed = true;
                            blockhashes.entry(Arc::clone(&entry.blockhash)).or_default().confirmed = true;
                            // Only a block whose meta arrived can answer a query,
                            // so the pointer moves to one only when it can. A
                            // status whose meta never comes -- every slot between
                            // the finalized and processed tips at startup, and
                            // every slot skipped after a lag -- would otherwise
                            // park the pointer on a slot with nothing to serve and
                            // hold it there until the next status that does have a
                            // meta, about thirteen seconds for finalized.
                            if entry.processed {
                                confirmed = confirmed.max(slot);
                                gauge!(metrics::GRPC_BLOCK_META_SLOT, "commitment" => "confirmed").set(confirmed as f64);
                            }
                        } else if status == SlotStatus::SlotFinalized {
                            let entry = blocks.entry(slot).or_default();
                            entry.finalized = true;
                            blockhashes.entry(Arc::clone(&entry.blockhash)).or_default().finalized = true;
                            if entry.processed {
                                finalized = finalized.max(slot);
                                gauge!(metrics::GRPC_BLOCK_META_SLOT, "commitment" => "finalized").set(finalized as f64);
                            }

                            // Cleanup, measured from the block finalized actually
                            // names rather than from this status, so the block the
                            // pointer still serves is never the one deleted.
                            if let Some(block_height) =
                                blocks.get(&finalized).map(|block| block.block_height)
                            {
                                blockhashes.retain(|_blockhash, bentry| bentry.last_valid_block_height >= block_height);
                                blocks.retain(|bslot, _block| *bslot >= finalized);
                            }
                        }
                    }
                    Some(ParsedMessage::BlockMeta(msg)) => {
                        let slot = msg.slot();
                        let entry = blocks.entry(slot).or_default();
                        entry.slot = slot;
                        entry.blockhash = Arc::new(msg.blockhash().to_owned());
                        entry.block_height = msg.block_height();
                        entry.processed = true;
                        // The status can arrive before the meta. When it did, this
                        // is the point at which the block becomes answerable, so
                        // the pointer it was held back from moves now.
                        if entry.confirmed {
                            confirmed = confirmed.max(slot);
                            gauge!(metrics::GRPC_BLOCK_META_SLOT, "commitment" => "confirmed").set(confirmed as f64);
                        }
                        if entry.finalized {
                            finalized = finalized.max(slot);
                            gauge!(metrics::GRPC_BLOCK_META_SLOT, "commitment" => "finalized").set(finalized as f64);
                        }
                        let bentry = blockhashes.entry(Arc::clone(&entry.blockhash)).or_default();
                        bentry.last_valid_block_height =
                            entry.block_height.saturating_add(MAX_PROCESSING_AGE as u64);
                        bentry.processed = true;
                        processed = processed.max(slot);
                        gauge!(metrics::GRPC_BLOCK_META_SLOT, "commitment" => "processed").set(processed as f64);
                    }
                    Some(_) => {}
                    None => break,
                },
                request = requests_rx.recv() => {
                    gauge!(metrics::GRPC_BLOCK_META_QUEUE_SIZE).decrement(1);
                    match request {
                        Some(Request::GetBlock(tx, commitment)) => {
                            let slot = match commitment {
                                CommitmentLevelProto::Processed => processed,
                                CommitmentLevelProto::Confirmed => confirmed,
                                CommitmentLevelProto::Finalized => finalized,
                            };
                            // A slot status creates the entry, so an entry can
                            // exist with none of a block's fields set. `processed`
                            // is what says the block meta arrived and filled them
                            // in; without it the answer is a block of zeros, and a
                            // client cannot tell that from a real one. `None` is
                            // the not-ready answer, and the caller turns it into an
                            // error.
                            let block = blocks
                                .get(&slot)
                                .filter(|block| block.processed)
                                .cloned();
                            let _ = tx.send(block);
                        }
                        Some(Request::IsBlockhashValid(tx, blockhash, commitment)) => {
                            let slot = match commitment {
                                CommitmentLevelProto::Processed => processed,
                                CommitmentLevelProto::Confirmed => confirmed,
                                CommitmentLevelProto::Finalized => finalized,
                            };
                            // A node answers `false` for a blockhash it has never
                            // seen and for one that has expired, rather than failing
                            // the call. Expired entries are dropped here to bound the
                            // map, so the two are indistinguishable by query time
                            // anyway. `None` is reserved for having no block at this
                            // commitment yet, which is a real not-ready condition.
                            let value = blocks.get(&slot).filter(|block| block.processed).map(|block| {
                                let valid = blockhashes.get(&blockhash).is_some_and(|entry| {
                                    block.block_height <= entry.last_valid_block_height
                                });
                                (valid, block.slot)
                            });
                            let _ = tx.send(value);
                        }
                        None => break,
                    }
                }
            };
        }
    }

    pub fn push(&self, message: ParsedMessage) {
        let _ = self.messages_tx.send(message);
    }

    async fn send_request<T>(
        &self,
        request: Request,
        rx: oneshot::Receiver<Option<T>>,
    ) -> tonic::Result<T> {
        if self.requests_tx.try_send(request).is_err() {
            return Err(tonic::Status::resource_exhausted("queue channel is full"));
        }

        gauge!(metrics::GRPC_BLOCK_META_QUEUE_SIZE).increment(1);
        match rx.await {
            Ok(Some(block)) => Ok(block),
            Ok(None) => Err(Status::aborted("failed to get result")),
            Err(_) => Err(Status::aborted("failed to wait response")),
        }
    }

    pub async fn get_block(&self, commitment: CommitmentLevelProto) -> tonic::Result<BlockMeta> {
        let (tx, rx) = oneshot::channel();
        let request = Request::GetBlock(tx, commitment);
        self.send_request(request, rx).await
    }

    pub async fn is_blockhash_valid(
        &self,
        blockhash: String,
        commitment: CommitmentLevelProto,
    ) -> tonic::Result<(bool, Slot)> {
        let (tx, rx) = oneshot::channel();
        let request = Request::IsBlockhashValid(tx, blockhash, commitment);
        self.send_request(request, rx).await
    }
}

enum Request {
    GetBlock(oneshot::Sender<Option<BlockMeta>>, CommitmentLevelProto),
    IsBlockhashValid(
        oneshot::Sender<Option<(bool, Slot)>>,
        String,
        CommitmentLevelProto,
    ),
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        richat_filter::message::{MessageBlockMeta, MessageSlot},
        richat_proto::geyser::SubscribeUpdateBlockMeta,
        std::time::Duration,
    };

    fn slot_message(slot: Slot, status: SlotStatus) -> ParsedMessage {
        ParsedMessage::Slot(Arc::new(MessageSlot::Prost {
            bank_id: None,
            slot,
            parent: None,
            status,
            dead_error: None,
            created_at: Default::default(),
            size: 1,
        }))
    }

    fn block_meta_message(slot: Slot, blockhash: &str, block_height: Slot) -> ParsedMessage {
        ParsedMessage::BlockMeta(Arc::new(MessageBlockMeta::Prost {
            block_meta: SubscribeUpdateBlockMeta {
                slot,
                blockhash: blockhash.to_owned(),
                block_height: Some(richat_proto::convert_to::create_block_height(block_height)),
                ..Default::default()
            },
            block_height,
            created_at: Default::default(),
            size: 1,
        }))
    }

    /// `push` is fire and forget, so wait for the worker to reach a known slot
    /// instead of assuming it has drained the message channel.
    async fn wait_for_slot(
        storage: &BlockMetaStorage,
        commitment: CommitmentLevelProto,
        slot: Slot,
    ) -> BlockMeta {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(block) = storage.get_block(commitment).await
                    && block.slot == slot
                {
                    return block;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("worker never reported slot {slot} at {commitment:?}"))
    }

    // Regression guard for the channel type this worker reads requests from.
    //
    // The worker reads messages and requests in one `tokio::select!`. `select!` drops the
    // future of every branch that does not finish, so the request receiver is cancelled on
    // any iteration a message wins. A receiver whose `recv()` is cancel safe leaves the
    // value in the channel; one that is not discards a value it has already taken. The
    // request then never reaches the worker, its `oneshot` sender dies, the caller gets
    // `aborted("failed to wait response")`, and GRPC_BLOCK_META_QUEUE_SIZE leaks by one.
    //
    // `tokio::sync::mpsc::recv` is documented cancel safe. `kanal` 0.1.1 is not: its
    // `ReceiveFuture::drop` calls `drop_local_data()` on a value the sender already handed
    // over. This test fails if anyone swaps mpsc back for kanal.
    //
    // This asserts the property directly rather than racing the worker. Reproducing the
    // interleaving is timing dependent and so makes a flaky test; cancelling the future by
    // hand is the same operation `select!` performs, and is deterministic.
    #[tokio::test]
    async fn request_channel_recv_is_cancel_safe() {
        let (tx, mut rx) = mpsc::channel::<Request>(4);

        let mut recv = Box::pin(rx.recv());
        assert!(
            futures::poll!(recv.as_mut()).is_pending(),
            "recv() should park while the channel is empty"
        );

        let (block_tx, _block_rx) = oneshot::channel();
        tx.send(Request::GetBlock(block_tx, CommitmentLevelProto::Processed))
            .await
            .expect("worker receiver is alive");

        // Exactly what `select!` does to the losing branch.
        drop(recv);

        let request = rx
            .recv()
            .await
            .expect("cancelling a parked recv() must not consume the request");
        assert!(matches!(request, Request::GetBlock(_, _)));
    }

    #[tokio::test]
    async fn get_block_tracks_each_commitment_level() {
        let (storage, _worker) = BlockMetaStorage::new(16);

        storage.push(block_meta_message(10, "hash-10", 100));
        let processed = wait_for_slot(&storage, CommitmentLevelProto::Processed, 10).await;
        assert_eq!(processed.blockhash.as_str(), "hash-10");
        assert_eq!(processed.block_height, 100);

        // A block is only confirmed once its slot status says so, not when its
        // meta arrives.
        storage.push(slot_message(10, SlotStatus::SlotConfirmed));
        let confirmed = wait_for_slot(&storage, CommitmentLevelProto::Confirmed, 10).await;
        assert_eq!(confirmed.blockhash.as_str(), "hash-10");

        // Processed advances ahead of confirmed rather than moving with it.
        storage.push(block_meta_message(11, "hash-11", 101));
        let processed = wait_for_slot(&storage, CommitmentLevelProto::Processed, 11).await;
        assert_eq!(processed.blockhash.as_str(), "hash-11");
        assert_eq!(
            storage
                .get_block(CommitmentLevelProto::Confirmed)
                .await
                .expect("confirmed block still available")
                .slot,
            10,
            "confirmed must not follow processed"
        );
    }

    // A slot status creates the map entry, so a confirmed or finalized status
    // that arrives before its block meta left an entry with every block field
    // still at its default, and that was served as a successful answer: slot 0,
    // an empty blockhash, block height 0, and so a `lastValidBlockHeight` of
    // 150. A client has no way to tell that from a real block.
    //
    // The commitment now holds at the last block that can actually answer. A
    // status whose meta never arrives is a gap, and a gap is not a reason to
    // start answering with zeros or to stop answering at all.
    #[tokio::test]
    async fn a_commitment_holds_at_the_last_block_that_can_answer() {
        let (storage, _worker) = BlockMetaStorage::new(16);

        storage.push(block_meta_message(10, "hash-10", 100));
        storage.push(slot_message(10, SlotStatus::SlotConfirmed));
        wait_for_slot(&storage, CommitmentLevelProto::Confirmed, 10).await;

        // Confirmed for 11, whose meta never arrives.
        storage.push(slot_message(11, SlotStatus::SlotConfirmed));

        // Give the worker every chance to act on it, then hold it to the
        // contract: 10 is the newest block it can answer with, so 10 is the
        // only answer. Never a block of zeros, and never a failure, because a
        // complete block is still there to serve.
        for _ in 0..200 {
            let block = storage
                .get_block(CommitmentLevelProto::Confirmed)
                .await
                .expect("a complete block is available, so the call must not fail");
            assert_eq!(
                block.slot, 10,
                "served a block whose meta never arrived: {block:?}"
            );
            assert_eq!(block.blockhash.as_str(), "hash-10");
            tokio::task::yield_now().await;
        }

        // And the blockhash check answers from that same block.
        assert_eq!(
            storage
                .is_blockhash_valid("hash-10".to_owned(), CommitmentLevelProto::Confirmed)
                .await
                .expect("a complete block is available"),
            (true, 10)
        );
    }

    // The usual ordering: the status arrives first and the meta follows. The
    // commitment is held back at the status and has to move when the meta lands,
    // or it never moves again on a stream where the meta always arrives second.
    #[tokio::test]
    async fn a_commitment_advances_when_the_meta_arrives_after_the_status() {
        let (storage, _worker) = BlockMetaStorage::new(16);

        storage.push(block_meta_message(10, "hash-10", 100));
        storage.push(slot_message(10, SlotStatus::SlotConfirmed));
        wait_for_slot(&storage, CommitmentLevelProto::Confirmed, 10).await;

        // Status first for both commitments, meta second.
        storage.push(slot_message(11, SlotStatus::SlotConfirmed));
        storage.push(slot_message(11, SlotStatus::SlotFinalized));
        storage.push(block_meta_message(11, "hash-11", 101));

        let confirmed = wait_for_slot(&storage, CommitmentLevelProto::Confirmed, 11).await;
        assert_eq!(confirmed.blockhash.as_str(), "hash-11");
        let finalized = wait_for_slot(&storage, CommitmentLevelProto::Finalized, 11).await;
        assert_eq!(finalized.blockhash.as_str(), "hash-11");
    }

    // With no complete block at a commitment there is nothing to hold at, and
    // the call fails rather than inventing one. This is the first seconds after
    // a start, where the finalized tip trails the point the worker joined at.
    #[tokio::test]
    async fn a_commitment_with_no_complete_block_fails_rather_than_answering() {
        let (storage, _worker) = BlockMetaStorage::new(16);

        storage.push(block_meta_message(10, "hash-10", 100));
        storage.push(slot_message(10, SlotStatus::SlotConfirmed));
        wait_for_slot(&storage, CommitmentLevelProto::Confirmed, 10).await;

        // Processed and confirmed have a block; finalized has never had one.
        assert!(
            storage
                .get_block(CommitmentLevelProto::Finalized)
                .await
                .is_err(),
            "no finalized block has been seen, so the call must fail"
        );
        assert!(
            storage
                .is_blockhash_valid("hash-10".to_owned(), CommitmentLevelProto::Finalized)
                .await
                .is_err(),
            "a blockhash check needs a block to measure against"
        );
    }

    #[tokio::test]
    async fn is_blockhash_valid_separates_known_from_unknown() {
        let (storage, _worker) = BlockMetaStorage::new(16);

        storage.push(block_meta_message(20, "hash-20", 200));
        storage.push(slot_message(20, SlotStatus::SlotConfirmed));
        wait_for_slot(&storage, CommitmentLevelProto::Confirmed, 20).await;

        let (valid, slot) = storage
            .is_blockhash_valid("hash-20".to_owned(), CommitmentLevelProto::Confirmed)
            .await
            .expect("known blockhash answered");
        assert!(valid, "a blockhash the worker has seen must be valid");
        assert_eq!(slot, 20);

        // A node answers an unknown blockhash with `false`; it does not fail the
        // call. Agave's `is_blockhash_valid` RPC returns `Ok(new_response(&bank,
        // is_valid))` for every parseable hash, known or not.
        let (valid, slot) = storage
            .is_blockhash_valid(
                "not-a-blockhash".to_owned(),
                CommitmentLevelProto::Confirmed,
            )
            .await
            .expect("an unknown blockhash is answered, not failed");
        assert!(!valid, "a blockhash the worker has never seen is not valid");
        assert_eq!(slot, 20);
    }

    // A finalized slot triggers the only cleanup pass over `blockhashes`, and the
    // pass has to agree exactly with the validity test it feeds.
    //
    // Agave treats a blockhash as usable while the chain has not passed its last
    // valid block height, inclusive: `BlockhashQueue::is_hash_index_valid` is
    // `last_hash_index - hash_index <= max_age`, and `getLatestBlockhash` reports
    // `last_valid_block_height = block_height + MAX_PROCESSING_AGE`. So a blockhash
    // is still valid at exactly that height, and only dies above it.
    //
    // That boundary has to hold in both places at once. The cleanup keeps entries
    // with `last_valid_block_height >= block_height`, and the query answers
    // `block_height <= last_valid_block_height`. Weakening either one alone makes
    // richat disagree with the `last_valid_block_height` it handed the client.
    #[tokio::test]
    async fn blockhash_validity_follows_agave_at_the_boundary() {
        let (storage, _worker) = BlockMetaStorage::new(16);

        // `hash-10` is the hash of the block at height 100, so a node would report
        // it valid through height 100 + MAX_PROCESSING_AGE and no further.
        let boundary_height = 100 + MAX_PROCESSING_AGE as u64;
        storage.push(block_meta_message(10, "hash-10", 100));
        storage.push(block_meta_message(11, "hash-11", 101));
        storage.push(slot_message(11, SlotStatus::SlotFinalized));
        wait_for_slot(&storage, CommitmentLevelProto::Finalized, 11).await;

        let (valid, slot) = storage
            .is_blockhash_valid("hash-10".to_owned(), CommitmentLevelProto::Finalized)
            .await
            .expect("a reference block exists, so the call is answered");
        assert!(valid, "height 101 is well inside the window");
        assert_eq!(slot, 11);

        // Exactly on the last valid height: still valid. This is the case that
        // separates `<=` from `<` in the query, and `>=` from `>` in the cleanup --
        // either one alone being strict evicts or rejects a blockhash a client was
        // told it could still use.
        storage.push(block_meta_message(12, "hash-12", boundary_height));
        storage.push(slot_message(12, SlotStatus::SlotFinalized));
        wait_for_slot(&storage, CommitmentLevelProto::Finalized, 12).await;

        let (valid, slot) = storage
            .is_blockhash_valid("hash-10".to_owned(), CommitmentLevelProto::Finalized)
            .await
            .expect("a reference block exists, so the call is answered");
        assert!(
            valid,
            "a blockhash is still valid at exactly its last valid block height"
        );
        assert_eq!(slot, 12);

        // One height past it: no longer valid, and dropped from the map.
        storage.push(block_meta_message(13, "hash-13", boundary_height + 1));
        storage.push(slot_message(13, SlotStatus::SlotFinalized));
        wait_for_slot(&storage, CommitmentLevelProto::Finalized, 13).await;

        let (valid, slot) = storage
            .is_blockhash_valid("hash-10".to_owned(), CommitmentLevelProto::Finalized)
            .await
            .expect("an expired blockhash is answered with false, not an error");
        assert!(!valid, "one height past the window the blockhash is dead");
        assert_eq!(slot, 13);

        // The blockhash of the block just finalized survives its own cleanup pass.
        let (valid, _slot) = storage
            .is_blockhash_valid("hash-13".to_owned(), CommitmentLevelProto::Finalized)
            .await
            .expect("a reference block exists, so the call is answered");
        assert!(
            valid,
            "a block is always within MAX_PROCESSING_AGE of itself"
        );
    }
}
