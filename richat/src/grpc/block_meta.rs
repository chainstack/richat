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
                            confirmed = slot;
                            gauge!(metrics::GRPC_BLOCK_META_SLOT, "commitment" => "confirmed").set(slot as f64);
                        } else if status == SlotStatus::SlotFinalized {
                            let entry = blocks.entry(slot).or_default();
                            entry.finalized = true;
                            blockhashes.entry(Arc::clone(&entry.blockhash)).or_default().finalized = true;
                            finalized = slot;
                            gauge!(metrics::GRPC_BLOCK_META_SLOT, "commitment" => "finalized").set(slot as f64);

                            // cleanup
                            blockhashes.retain(|_blockhash, bentry| bentry.last_valid_block_height > entry.block_height);
                            blocks.retain(|bslot, _block| *bslot >= slot);
                        }
                    }
                    Some(ParsedMessage::BlockMeta(msg)) => {
                        let slot = msg.slot();
                        let entry = blocks.entry(slot).or_default();
                        entry.slot = slot;
                        entry.blockhash = Arc::new(msg.blockhash().to_owned());
                        entry.block_height = msg.block_height();
                        entry.processed = true;
                        let bentry = blockhashes.entry(Arc::clone(&entry.blockhash)).or_default();
                        bentry.last_valid_block_height = entry.block_height + MAX_PROCESSING_AGE as u64;
                        bentry.processed = true;
                        processed = processed.max(slot);
                        gauge!(metrics::GRPC_BLOCK_META_SLOT, "commitment" => "processed").set(slot as f64);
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
                            let block = blocks.get(&slot).cloned();
                            let _ = tx.send(block);
                        }
                        Some(Request::IsBlockhashValid(tx, blockhash, commitment)) => {
                            let slot = match commitment {
                                CommitmentLevelProto::Processed => processed,
                                CommitmentLevelProto::Confirmed => confirmed,
                                CommitmentLevelProto::Finalized => finalized,
                            };
                            let block = blocks.get(&slot).cloned();
                            let value = if let (Some(block), Some(entry)) = (block, blockhashes.get(&blockhash)) {
                                let valid = block.block_height < entry.last_valid_block_height;
                                Some((valid, block.slot))
                            } else {
                                None
                            };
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

        let status = storage
            .is_blockhash_valid(
                "not-a-blockhash".to_owned(),
                CommitmentLevelProto::Confirmed,
            )
            .await
            .expect_err("an unseen blockhash has no entry, so the worker sends None");
        assert_eq!(status.code(), tonic::Code::Aborted);
    }

    // A finalized slot triggers the only cleanup pass over `blockhashes`. `retain` keeps the
    // entries its predicate returns true for, so the predicate must describe a blockhash that
    // is still usable: one whose `last_valid_block_height` is still ahead of the chain.
    //
    // An inverted predicate fails in both directions at once. It evicts every live blockhash,
    // so `IsBlockhashValid` answers `Aborted` for a blockhash a client just received, and it
    // keeps every expired one, so the map grows for as long as the process runs.
    #[tokio::test]
    async fn finalize_keeps_live_blockhashes_and_drops_expired_ones() {
        let (storage, _worker) = BlockMetaStorage::new(16);

        // `hash-10` stays valid until block height 100 + MAX_PROCESSING_AGE.
        storage.push(block_meta_message(10, "hash-10", 100));
        storage.push(block_meta_message(11, "hash-11", 101));
        storage.push(slot_message(11, SlotStatus::SlotFinalized));
        wait_for_slot(&storage, CommitmentLevelProto::Finalized, 11).await;

        let (valid, slot) = storage
            .is_blockhash_valid("hash-10".to_owned(), CommitmentLevelProto::Finalized)
            .await
            .expect("cleanup must keep a blockhash that is still within MAX_PROCESSING_AGE");
        assert!(
            valid,
            "block height 101 is still below 100 + MAX_PROCESSING_AGE"
        );
        assert_eq!(slot, 11);

        // Finalizing past 100 + MAX_PROCESSING_AGE puts `hash-10` out of range for good.
        let expired_height = 100 + MAX_PROCESSING_AGE as u64 + 1;
        storage.push(block_meta_message(12, "hash-12", expired_height));
        storage.push(slot_message(12, SlotStatus::SlotFinalized));
        wait_for_slot(&storage, CommitmentLevelProto::Finalized, 12).await;

        let status = storage
            .is_blockhash_valid("hash-10".to_owned(), CommitmentLevelProto::Finalized)
            .await
            .expect_err("cleanup must drop a blockhash that can never be valid again");
        assert_eq!(status.code(), tonic::Code::Aborted);

        // `hash-11` expires exactly on the height just finalized. Validity is
        // `block_height < last_valid_block_height`, so a blockhash whose limit
        // equals the current height is already invalid and can never recover.
        // The pass must drop it. This is the case that tells `>` from `>=`.
        assert_eq!(expired_height, 101 + MAX_PROCESSING_AGE as u64);
        let status = storage
            .is_blockhash_valid("hash-11".to_owned(), CommitmentLevelProto::Finalized)
            .await
            .expect_err("a blockhash expiring exactly on this height is already invalid");
        assert_eq!(status.code(), tonic::Code::Aborted);

        let (valid, _slot) = storage
            .is_blockhash_valid("hash-12".to_owned(), CommitmentLevelProto::Finalized)
            .await
            .expect("the blockhash of the finalized block survives its own cleanup pass");
        assert!(
            valid,
            "a block is always within MAX_PROCESSING_AGE of itself"
        );
    }
}
