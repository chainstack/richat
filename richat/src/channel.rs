use {
    crate::{
        config::ConfigChannelInner, grpc::server::SubscribeClient, metrics, storage::Storage,
        util::SpawnedThreads,
    },
    ::metrics::{Gauge, counter, gauge},
    foldhash::quality::RandomState,
    futures::stream::{Stream, StreamExt},
    richat_filter::{
        filter::FilteredUpdate,
        message::{
            Message, MessageAccount, MessageBlock, MessageBlockMeta, MessageEntry,
            MessageParserEncoding, MessageRef, MessageSlot, MessageTransaction,
        },
    },
    richat_proto::{geyser::SlotStatus, richat::RichatFilter},
    richat_shared::{
        mutex_lock,
        transports::{RecvError, RecvItem, RecvStream, Subscribe, SubscribeError},
    },
    smallvec::SmallVec,
    solana_clock::Slot,
    solana_commitment_config::CommitmentLevel,
    solana_nohash_hasher::IntSet,
    solana_pubkey::Pubkey,
    solana_signature::Signature,
    std::{
        collections::{
            BTreeMap, HashMap, HashSet, btree_map::Entry as BTreeMapEntry,
            hash_map::Entry as HashMapEntry,
        },
        fmt,
        hash::{BuildHasher, Hash, Hasher},
        path::PathBuf,
        pin::Pin,
        sync::{
            Arc, Mutex, MutexGuard,
            atomic::{AtomicU64, Ordering},
        },
        task::{Context, Poll, Waker},
        time::Duration,
    },
    tokio_util::sync::CancellationToken,
    tracing::debug,
};

#[derive(Debug, Clone)]
pub struct GlobalReplayFromSlot {
    inner: Arc<Mutex<GlobalReplayFromSlotInner>>,
}

#[derive(Debug)]
struct GlobalReplayFromSlotInner {
    value: Option<Slot>,
    sources_replay_failed: HashSet<&'static str>,
    sources_total: usize,
}

impl GlobalReplayFromSlot {
    fn new(value: Option<Slot>, sources_total: usize) -> Self {
        Self {
            inner: Arc::new(Mutex::new(GlobalReplayFromSlotInner {
                value,
                sources_replay_failed: HashSet::new(),
                sources_total,
            })),
        }
    }

    pub fn load(&self) -> Option<Slot> {
        mutex_lock(&self.inner).value
    }

    pub fn store(&self, slot: Slot) {
        let mut locked = mutex_lock(&self.inner);
        locked.value = Some(locked.value.unwrap_or(slot).max(slot));
    }

    /// Reports that a source failed to replay. Returns `true` if all sources
    /// have now reported failure.
    pub fn report_replay_failed(&self, source_name: &'static str) -> bool {
        let mut locked = mutex_lock(&self.inner);
        locked.sources_replay_failed.insert(source_name);
        locked.sources_replay_failed.len() >= locked.sources_total
    }

    /// Update sources_total and clear failed sources set.
    pub fn update_sources(&self, new_total: usize) {
        let mut locked = mutex_lock(&self.inner);
        locked.sources_total = new_total;
        locked.sources_replay_failed.clear();
    }
}

#[derive(Debug, Clone)]
pub enum ParsedMessage {
    Slot(Arc<MessageSlot>),
    Account(Arc<MessageAccount>),
    Transaction(Arc<MessageTransaction>),
    Entry(Arc<MessageEntry>),
    BlockMeta(Arc<MessageBlockMeta>),
    Block(Arc<MessageBlock>),
}

impl From<Message> for ParsedMessage {
    fn from(message: Message) -> Self {
        match message {
            Message::Slot(msg) => Self::Slot(Arc::new(msg)),
            Message::Account(msg) => Self::Account(Arc::new(msg)),
            Message::Transaction(msg) => Self::Transaction(Arc::new(msg)),
            Message::Entry(msg) => Self::Entry(Arc::new(msg)),
            Message::BlockMeta(msg) => Self::BlockMeta(Arc::new(msg)),
            Message::Block(msg) => Self::Block(Arc::new(msg)),
        }
    }
}

impl<'a> From<&'a ParsedMessage> for MessageRef<'a> {
    fn from(message: &'a ParsedMessage) -> Self {
        match message {
            ParsedMessage::Slot(msg) => Self::Slot(msg.as_ref()),
            ParsedMessage::Account(msg) => Self::Account(msg.as_ref()),
            ParsedMessage::Transaction(msg) => Self::Transaction(msg.as_ref()),
            ParsedMessage::Entry(msg) => Self::Entry(msg.as_ref()),
            ParsedMessage::BlockMeta(msg) => Self::BlockMeta(msg.as_ref()),
            ParsedMessage::Block(msg) => Self::Block(msg.as_ref()),
        }
    }
}

impl ParsedMessage {
    pub const fn as_str_type(&self) -> &'static str {
        match self {
            Self::Slot(_msg) => "slot",
            Self::Account(_msg) => "account",
            Self::Transaction(_msg) => "transaction",
            Self::Entry(_msg) => "entry",
            Self::BlockMeta(_msg) => "blockmeta",
            Self::Block(_msg) => "block",
        }
    }

    pub fn slot(&self) -> Slot {
        match self {
            Self::Slot(msg) => msg.slot(),
            Self::Account(msg) => msg.slot(),
            Self::Transaction(msg) => msg.slot(),
            Self::Entry(msg) => msg.slot(),
            Self::BlockMeta(msg) => msg.slot(),
            Self::Block(msg) => msg.slot(),
        }
    }

    pub fn size(&self) -> usize {
        match self {
            Self::Slot(msg) => msg.size(),
            Self::Account(msg) => msg.size(),
            Self::Transaction(msg) => msg.size(),
            Self::Entry(msg) => msg.size(),
            Self::BlockMeta(msg) => msg.size(),
            Self::Block(msg) => msg.size(),
        }
    }

    fn get_account(&self) -> Option<Arc<MessageAccount>> {
        if let Self::Account(msg) = self {
            Some(Arc::clone(msg))
        } else {
            None
        }
    }

    fn get_transaction(&self) -> Option<Arc<MessageTransaction>> {
        if let Self::Transaction(msg) = self {
            Some(Arc::clone(msg))
        } else {
            None
        }
    }

    fn get_entry(&self) -> Option<Arc<MessageEntry>> {
        if let Self::Entry(msg) = self {
            Some(Arc::clone(msg))
        } else {
            None
        }
    }

    fn get_id<H: Hasher>(&self, mut state: H) -> u64 {
        match self {
            ParsedMessage::Slot(msg) => {
                state.write_u8(0);
                state.write_u64(msg.slot());
                msg.status().hash(&mut state);
            }
            ParsedMessage::Account(msg) => {
                state.write_u8(1);
                state.write_u64(msg.slot());
                state.write(msg.pubkey().as_ref());
                // signature doesn't exist for block reward and system account updates
                if let Some(signature) = msg.txn_signature() {
                    state.write(signature);
                }
            }
            ParsedMessage::Transaction(msg) => {
                state.write_u8(2);
                state.write_u64(msg.slot());
                state.write(msg.signature_ref());
            }
            ParsedMessage::Entry(msg) => {
                state.write_u8(3);
                state.write_u64(msg.slot());
                state.write_u64(msg.index());
            }
            ParsedMessage::BlockMeta(msg) => {
                state.write_u8(4);
                state.write_u64(msg.slot());
            }
            ParsedMessage::Block(msg) => {
                state.write_u8(5);
                state.write_u64(msg.slot());
            }
        }
        state.finish()
    }
}

#[derive(Debug, Clone, Copy)]
pub enum IndexLocation {
    Unknown,
    Storage(u64),
    Memory(u64),
}

#[derive(Debug, Clone)]
pub struct Messages {
    shared_processed: Arc<SharedChannel>,
    shared_confirmed: Option<Arc<SharedChannel>>,
    shared_finalized: Option<Arc<SharedChannel>>,
    max_messages: usize,
    max_bytes: usize,
    max_unfinalized_bytes: usize,
    parser: MessageParserEncoding,
    storage: Option<Storage>,
    storage_max_slots: usize,
    replay_info: Option<Arc<Mutex<BTreeMap<Slot, ReplayInfo>>>>,
}

impl Messages {
    pub fn new(
        parser: MessageParserEncoding,
        config: ConfigChannelInner,
        richat: bool,
        grpc: bool,
        pubsub: bool,
        shutdown: CancellationToken,
    ) -> anyhow::Result<(Self, SpawnedThreads)> {
        let max_unfinalized_bytes = config.max_unfinalized_bytes();
        let storage_max_slots = config
            .storage
            .as_ref()
            .map(|config| config.max_slots)
            .unwrap_or_default();
        let (storage, threads) = match config
            .storage
            .map(|config| Storage::open(config, parser, shutdown))
            .transpose()?
        {
            Some((storage, threads)) => (Some(storage), threads),
            None => (None, vec![]),
        };

        let max_messages = config.max_messages.next_power_of_two();
        set_optional_slot_gauge(metrics::CHANNEL_MEMORY_FIRST_SLOT, None);
        set_optional_slot_gauge(metrics::CHANNEL_MEMORY_LAST_SLOT, None);
        set_optional_slot_gauge(metrics::CHANNEL_STORAGE_FIRST_SLOT, None);
        set_optional_slot_gauge(metrics::CHANNEL_STORAGE_LAST_SLOT, None);
        let messages = Self {
            shared_processed: Arc::new(SharedChannel::new(max_messages, richat)),
            shared_confirmed: (grpc || pubsub)
                .then(|| Arc::new(SharedChannel::new(max_messages, richat))),
            shared_finalized: (grpc || pubsub)
                .then(|| Arc::new(SharedChannel::new(max_messages, richat))),
            max_messages,
            max_bytes: config.max_bytes,
            max_unfinalized_bytes,
            parser,
            storage,
            storage_max_slots,
            replay_info: None,
        };
        Ok((messages, threads))
    }

    pub fn to_sender(
        &mut self,
        sources_total: usize,
    ) -> anyhow::Result<(Sender, GlobalReplayFromSlot)> {
        let mut slot_finalized = 0;
        let hasher = RandomState::default();
        let mut replay_from_slot = None;
        let mut replay = BTreeMap::new();
        let mut index = 0;
        if let Some(storage) = &self.storage {
            let slots = storage.read_slots();

            for (slot, item) in slots.iter() {
                replay.insert(*slot, ReplayInfo::new(item.head));
            }
            gauge!(metrics::CHANNEL_STORAGE_SLOTS_TOTAL).set(replay.len() as f64);
            update_storage_slot_metrics(&replay);

            if let Some(finalized_slot) = slots
                .iter()
                .filter(|(_slot, value)| value.finalized)
                .map(|(slot, _value)| *slot)
                .max()
            {
                slot_finalized = finalized_slot;
                let Some(replay_index) = slots.get(&(finalized_slot + 1)).map(|item| item.head)
                else {
                    anyhow::bail!("failed to get replay index to load messages");
                };
                for chunk_result in storage.read_messages_from_index(replay_index, self.parser) {
                    let mut chunk = chunk_result?;
                    for result in &mut chunk {
                        let (msg_index, msg) = result?;
                        if msg.slot() <= finalized_slot {
                            continue;
                        }

                        let Some(replay) = replay.get_mut(&msg.slot()) else {
                            anyhow::bail!(
                                "failed to get replay info for existed message, slot#{}",
                                msg.slot()
                            );
                        };
                        let messages = replay.messages.get_or_insert_default();
                        messages.insert(msg.get_id(hasher.build_hasher()));
                        index = msg_index + 1;
                    }
                }
                replay_from_slot = Some(finalized_slot + 1);
            } else {
                anyhow::ensure!(slots.is_empty(), "no finalized slot in existed db");
            }
        }

        let replay = Arc::new(Mutex::new(replay));
        self.replay_info = Some(Arc::clone(&replay));

        let global_replay_from_slot = GlobalReplayFromSlot::new(replay_from_slot, sources_total);
        let sender = Sender {
            slots: BTreeMap::new(),
            slots_bytes: 0,
            max_unfinalized_bytes: self.max_unfinalized_bytes,
            slot_evicted: 0,
            dedup: BTreeMap::new(),
            processed: SenderShared::new(&self.shared_processed, self.max_messages, self.max_bytes),
            confirmed: self
                .shared_confirmed
                .as_ref()
                .map(|shared| SenderShared::new(shared, self.max_messages, self.max_bytes)),
            finalized: self
                .shared_finalized
                .as_ref()
                .map(|shared| SenderShared::new(shared, self.max_messages, self.max_bytes)),
            slot_confirmed: 0,
            slot_finalized,
            global_replay_from_slot: global_replay_from_slot.clone(),
            storage: self.storage.clone(),
            storage_max_slots: self.storage_max_slots,
            hasher,
            replay,
            index,
        };
        Ok((sender, global_replay_from_slot))
    }

    pub fn to_receiver(&self) -> ReceiverSync {
        ReceiverSync {
            shared_processed: Arc::clone(&self.shared_processed),
            shared_confirmed: self.shared_confirmed.as_ref().map(Arc::clone),
            shared_finalized: self.shared_finalized.as_ref().map(Arc::clone),
        }
    }

    const fn get_shared(&self, commitment: CommitmentLevel) -> &Arc<SharedChannel> {
        match commitment {
            CommitmentLevel::Processed => &self.shared_processed,
            CommitmentLevel::Confirmed => {
                self.shared_confirmed.as_ref().expect("should be defined")
            }
            CommitmentLevel::Finalized => {
                self.shared_finalized.as_ref().expect("should be defined")
            }
        }
    }

    pub fn get_current_tail(&self, commitment: CommitmentLevel) -> u64 {
        self.get_shared(commitment).tail.load(Ordering::Relaxed)
    }

    /// The oldest position still readable: everything below it has been
    /// overwritten. A reader that lagged resumes here to keep what survives.
    pub fn get_current_head(&self, commitment: CommitmentLevel) -> u64 {
        self.get_shared(commitment).head.load(Ordering::Relaxed)
    }

    pub fn get_current_tail_with_replay(
        &self,
        commitment: CommitmentLevel,
        replay_from_slot: Option<Slot>,
    ) -> Result<IndexLocation, String> {
        if let Some(replay_from_slot) = replay_from_slot {
            if commitment == CommitmentLevel::Processed {
                if let Some(index) = self
                    .get_shared(commitment)
                    .slots_lock()
                    .get(&replay_from_slot)
                    .map(|obj| obj.head)
                {
                    Ok(IndexLocation::Memory(index))
                } else if let Some(index) = self
                    .replay_info
                    .as_deref()
                    .map(mutex_lock)
                    .and_then(|replay| replay.get(&replay_from_slot).map(|obj| obj.head))
                {
                    Ok(IndexLocation::Storage(index))
                } else {
                    Err(format!(
                        "failed to get replay position for slot {replay_from_slot}"
                    ))
                }
            } else {
                Err("replay `from_slot` available only for `processed` commitment".to_owned())
            }
        } else {
            let index = self.get_shared(commitment).tail.load(Ordering::Relaxed);
            Ok(IndexLocation::Memory(index))
        }
    }

    pub fn get_first_available_slot(&self) -> Option<Slot> {
        let slot_replay = self
            .replay_info
            .as_deref()
            .map(mutex_lock)
            .and_then(|replay| replay.first_key_value().map(|(slot, _info)| *slot));

        let slot_processed = self
            .shared_processed
            .slots_lock()
            .first_key_value()
            .map(|(slot, _head)| *slot);

        match (slot_replay, slot_processed) {
            (Some(slot_replay), Some(slot_processed)) => Some(slot_replay.min(slot_processed)),
            _ => slot_replay.or(slot_processed),
        }
    }

    pub fn storage_disk_size_poll_config(&self) -> Option<(PathBuf, PathBuf, Duration)> {
        self.storage.as_ref().map(|s| s.disk_size_poll_config())
    }

    pub fn replay_from_storage(
        &self,
        client: SubscribeClient,
        metric_cpu_usage: Gauge,
    ) -> Result<(), &'static str> {
        self.storage
            .as_ref()
            .ok_or("storage should exists to replay messages")?
            .replay(client, Arc::clone(&self.shared_processed), metric_cpu_usage)
    }
}

impl Subscribe for Messages {
    fn subscribe(
        &self,
        replay_from_slot: Option<Slot>,
        filter: Option<RichatFilter>,
    ) -> Result<RecvStream, SubscribeError> {
        let head = if let Some(replay_from_slot) = replay_from_slot {
            let state = self.shared_processed.slots_lock();
            match state.get(&replay_from_slot) {
                Some(obj) => obj.head,
                None => {
                    return Err(match state.keys().min().copied() {
                        Some(first_available) => {
                            SubscribeError::SlotNotAvailable { first_available }
                        }
                        None => SubscribeError::NotInitialized,
                    });
                }
            }
        } else {
            self.shared_processed.tail.load(Ordering::Relaxed)
        };

        let filter = filter.unwrap_or_default();

        Ok(ReceiverAsync {
            shared: Arc::clone(&self.shared_processed),
            head,
            finished: false,
            enable_notifications_accounts: !filter.disable_accounts,
            enable_notifications_transactions: !filter.disable_transactions,
            enable_notifications_entries: !filter.disable_entries,
        }
        .boxed())
    }
}

#[derive(Debug)]
pub struct Sender {
    slots: BTreeMap<Slot, SlotInfo>,
    /// Size of the messages held across every entry of `slots`.
    slots_bytes: usize,
    max_unfinalized_bytes: usize,
    /// Highest slot dropped to stay under `max_unfinalized_bytes`. A dropped slot
    /// is finished with, exactly as a finalized one is, and must not come back:
    /// re-entering would start it over with an empty message set and a second
    /// storage index, so what it had already collected would be lost twice over.
    slot_evicted: Slot,
    dedup: BTreeMap<Slot, DedupInfo>,
    processed: SenderShared,
    confirmed: Option<SenderShared>,
    finalized: Option<SenderShared>,
    slot_confirmed: Slot,
    slot_finalized: Slot,
    global_replay_from_slot: GlobalReplayFromSlot,
    storage: Option<Storage>,
    storage_max_slots: usize,
    index: u64,
    hasher: RandomState,
    replay: Arc<Mutex<BTreeMap<Slot, ReplayInfo>>>,
}

impl Sender {
    pub fn push(&mut self, dedup_required: bool, source_name: &'static str, message: Message) {
        let slot = message.slot();

        // early return, probably nothing can be received after finalized slot status?
        //
        // The watermark only ever rises, and it rises to whatever slot a source
        // calls finalized. A single message naming a slot far in the future
        // therefore sends every later message through this return and no data
        // reaches any client, while the process stays up and connected. Counting
        // the drops makes that visible without guessing at what a plausible slot
        // is: in normal operation this barely moves, and under that failure it
        // runs at the full inbound rate while CHANNEL_EVENTS_RECEIVED flatlines.
        if slot <= self.slot_finalized {
            counter!(metrics::CHANNEL_SLOT_BEHIND_FINALIZED_TOTAL, "source" => source_name)
                .increment(1);
            return;
        }

        // A slot dropped under memory pressure is finished with on the same terms,
        // and gets its own counter because the two say different things: this one
        // only moves while the cap is biting, and it measures how much late data a
        // drop actually cost.
        if slot <= self.slot_evicted {
            counter!(metrics::CHANNEL_SLOT_BEHIND_EVICTED_TOTAL, "source" => source_name)
                .increment(1);
            return;
        }

        // get or create slot info
        let mut messages = SmallVec::<[ParsedMessage; 4]>::new();
        if dedup_required {
            // dedup info
            let dedup = self.dedup.entry(slot).or_default();

            match message {
                Message::Slot(msg) => {
                    let index = msg.status() as i32 as usize;
                    if !dedup.slots[index] {
                        dedup.slots[index] = true;
                        messages.push(ParsedMessage::Slot(Arc::new(msg)));
                    }
                }
                Message::Account(mut msg) => {
                    let key = DedupInfoAccountTransactionKey::from(&msg);
                    if dedup.accounts_updates.insert(key) {
                        if let Some(signature) = key.signature {
                            match dedup.transactions.entry(signature) {
                                HashMapEntry::Occupied(mut entry) => match entry.get_mut() {
                                    DedupInfoTransactionIndex::Index(index) => {
                                        msg.update_write_version(*index as u64);
                                        messages.push(ParsedMessage::Account(Arc::new(msg)));
                                    }
                                    DedupInfoTransactionIndex::Accounts(vec) => {
                                        vec.push(msg);
                                    }
                                },
                                HashMapEntry::Vacant(entry) => {
                                    entry.insert(DedupInfoTransactionIndex::Accounts(vec![msg]));
                                }
                            }
                        } else {
                            let index = dedup.accounts_updates_phantom_index;
                            dedup.accounts_updates_phantom_index += 1;
                            msg.update_write_version(index);
                            messages.push(ParsedMessage::Account(Arc::new(msg)));
                        }
                    }
                }
                Message::Transaction(msg) => {
                    // we keep some space for account updates without signature
                    let index = (msg.index() as usize).saturating_add(1_000);
                    // The prost parser does not check the signature length, so this
                    // is upstream data. It cannot key the dedup map, but passing the
                    // message through costs at worst a duplicate, where the previous
                    // `expect` cost the whole process.
                    if let Some(signature) = msg.signature_checked() {
                        match dedup.transactions.entry(signature) {
                            HashMapEntry::Occupied(mut entry) => {
                                let entry = entry.get_mut();
                                if let DedupInfoTransactionIndex::Accounts(vec) = entry {
                                    for mut msg in vec.drain(..) {
                                        msg.update_write_version(index as u64);
                                        messages.push(ParsedMessage::Account(Arc::new(msg)));
                                    }

                                    *entry = DedupInfoTransactionIndex::Index(index);
                                    messages.push(ParsedMessage::Transaction(Arc::new(msg)));
                                }
                            }
                            HashMapEntry::Vacant(entry) => {
                                entry.insert(DedupInfoTransactionIndex::Index(index));
                                messages.push(ParsedMessage::Transaction(Arc::new(msg)));
                            }
                        }
                    } else {
                        counter!(metrics::CHANNEL_INVALID_MESSAGE_TOTAL, "reason" => "transaction_signature")
                            .increment(1);
                        messages.push(ParsedMessage::Transaction(Arc::new(msg)));
                    }
                }
                Message::Entry(msg) => {
                    let index = msg.index() as usize;
                    if index >= DEDUP_ENTRY_INDEX_MAX {
                        // The index is unvalidated wire data and it sizes the
                        // allocation below, so an implausible one must never reach
                        // it: a large value asks for gigabytes, and one past
                        // `usize::MAX / 2` wraps `next_power_of_two` to zero, which
                        // leaves the index out of bounds on the line after.
                        counter!(metrics::CHANNEL_INVALID_MESSAGE_TOTAL, "reason" => "entry_index")
                            .increment(1);
                        messages.push(ParsedMessage::Entry(Arc::new(msg)));
                    } else {
                        if dedup.entries.len() <= index {
                            // `index + 1`, because `next_power_of_two` of a power of two
                            // is itself: resizing to `index` leaves `entries[index]` one
                            // past the end.
                            dedup.entries.resize(
                                (index + 1).next_power_of_two().max(dedup.entries.len() * 2),
                                false,
                            );
                        }
                        if !dedup.entries[index] {
                            dedup.entries[index] = true;
                            messages.push(ParsedMessage::Entry(Arc::new(msg)));
                        }
                    }
                }
                Message::BlockMeta(msg) => {
                    if !dedup.block_meta {
                        dedup.block_meta = true;
                        messages.push(ParsedMessage::BlockMeta(Arc::new(msg)));
                    }
                }
                // richat never subscribes to Block, and the limited parser rejects
                // it outright, but the prost parser builds it, so an upstream can
                // still send one. Drop it here so both `unreachable!` arms on the
                // `ParsedMessage::Block` path stay genuinely unreachable.
                Message::Block(_) => {
                    counter!(metrics::CHANNEL_INVALID_MESSAGE_TOTAL, "reason" => "block_unsupported")
                        .increment(1);
                }
            };
        } else if matches!(message, Message::Block(_)) {
            counter!(metrics::CHANNEL_INVALID_MESSAGE_TOTAL, "reason" => "block_unsupported")
                .increment(1);
        } else {
            messages.push(message.into());
        }

        // push messages
        let mut replay_lock = mutex_lock(&self.replay);
        let (replay, replay_inserted) = match replay_lock.entry(slot) {
            BTreeMapEntry::Vacant(entry) => (entry.insert(ReplayInfo::new(self.index)), true),
            BTreeMapEntry::Occupied(entry) => (entry.into_mut(), false),
        };
        let mut clean_after_finalized = false;
        for message in messages {
            counter!(
                metrics::CHANNEL_EVENTS_RECEIVED,
                "source" => source_name,
                "type" => message.as_str_type()
            )
            .increment(1);

            let mut slot_init = false;
            let slot_info = self.slots.entry(slot).or_insert_with(|| {
                slot_init = true;
                SlotInfo::new(slot, self.index)
            });
            let slot_index_head = slot_info.index;
            let bytes_before = slot_info.bytes;
            let block_message = slot_info.get_block_message(&message);
            self.slots_bytes = self.slots_bytes + slot_info.bytes - bytes_before;

            for message in [Some(message), block_message].into_iter().flatten() {
                if let Some(messages) = &mut replay.messages
                    && !messages.insert(message.get_id(self.hasher.build_hasher()))
                {
                    continue;
                }

                // update metrics, push messages to confirmed / finalized
                if let ParsedMessage::Slot(msg) = &message {
                    // update metrics
                    if let Some(commitment) = match msg.status() {
                        SlotStatus::SlotProcessed => Some("processed"),
                        SlotStatus::SlotConfirmed => Some("confirmed"),
                        SlotStatus::SlotFinalized => Some("finalized"),
                        _ => None,
                    } {
                        gauge!(metrics::CHANNEL_SLOT, "commitment" => commitment)
                            .set(msg.slot() as f64)
                    }
                    if msg.status() == SlotStatus::SlotProcessed {
                        let processed_slots_len = self.processed.shared.slots_lock().len();
                        debug!(
                            "new processed {slot} / {} messages / {} slots / {} bytes",
                            self.processed.tail - self.processed.head,
                            processed_slots_len,
                            self.processed.bytes_total
                        );

                        gauge!(metrics::CHANNEL_MESSAGES_TOTAL)
                            .set((self.processed.tail - self.processed.head) as f64);
                        gauge!(metrics::CHANNEL_SLOTS_TOTAL).set(processed_slots_len as f64);
                        gauge!(metrics::CHANNEL_BYTES_TOTAL).set(self.processed.bytes_total as f64);
                    }

                    // push slot message to confirmed / finalized
                    if let Some(shared) = self.confirmed.as_mut() {
                        shared.push(slot, message.clone(), None);
                    }
                    if let Some(shared) = self.finalized.as_mut() {
                        shared.push(slot, message.clone(), None);
                    }

                    // push messages to confirmed
                    if msg.status() == SlotStatus::SlotConfirmed {
                        self.slot_confirmed = slot;
                        if let Some(shared) = self.confirmed.as_mut()
                            && let Some(slot_info) = self.slots.get(&slot)
                        {
                            for message in slot_info.get_messages_cloned() {
                                shared.push(slot, message, None);
                            }
                        }
                    }

                    // push messages to finalized
                    if msg.status() == SlotStatus::SlotFinalized {
                        clean_after_finalized = true;
                        self.slot_finalized = slot;
                        self.global_replay_from_slot.store(slot.saturating_add(1));
                        if let Some(shared) = self.finalized.as_mut()
                            && let Some(mut slot_info) = self.slots.remove(&slot)
                        {
                            self.slots_bytes -= slot_info.bytes;
                            for message in slot_info.get_messages_owned() {
                                shared.push(slot, message, None);
                            }
                        }
                    }
                } else {
                    // push to confirmed (if we received SlotStatus or message after it)
                    if slot <= self.slot_confirmed
                        && let Some(shared) = self.confirmed.as_mut()
                    {
                        shared.push(slot, message.clone(), None);
                    }
                }

                // push to storage
                let mut replay_index = None;
                if let Some(storage) = &self.storage {
                    // Every ring entry carries the current index; only a stored
                    // message advances it. A Block is never written to storage, but
                    // it still takes a position in the ring between two messages
                    // that are, so it gets the index the next stored message will
                    // take. That keeps the index non-decreasing along the ring,
                    // which is what lets a reader stitching storage to memory binary
                    // search it.
                    replay_index = Some(self.index);
                    if !matches!(&message, ParsedMessage::Block(_)) {
                        storage.push_message(
                            slot_init,
                            slot,
                            slot_index_head,
                            self.index,
                            message.clone(),
                        );
                        slot_init = false;
                        self.index += 1;
                    }
                }

                // push to processed
                self.processed.push(slot, message, replay_index);
            }
        }

        if clean_after_finalized {
            loop {
                match self.slots.keys().next().copied() {
                    Some(slot_min) if slot_min <= self.slot_finalized => {
                        if let Some(slot_info) = self.slots.remove(&slot_min) {
                            self.slots_bytes -= slot_info.bytes;
                        }
                    }
                    _ => break,
                }
            }
            loop {
                match self.dedup.keys().next().copied() {
                    Some(slot_min) if slot_min < self.slot_finalized => {
                        self.dedup.remove(&slot_min);
                    }
                    _ => break,
                }
            }
            while replay_lock.len() > self.storage_max_slots {
                if let Some((slot, _replay)) = replay_lock.pop_first()
                    && let Some(storage) = &self.storage
                {
                    let until = replay_lock
                        .values()
                        .take(300)
                        .map(|replay| replay.head)
                        .min();

                    storage.trim_messages(slot, until);
                }
            }
        }
        if replay_inserted || clean_after_finalized {
            gauge!(metrics::CHANNEL_STORAGE_SLOTS_TOTAL).set(replay_lock.len() as f64);
            update_storage_slot_metrics(&replay_lock);
        }
        // The bookkeeping above is freed only when a slot is finalized. If finality
        // stops reaching this channel -- the chain stalls, or every source stops
        // sending the status -- nothing frees it and the process grows until it is
        // killed, which is the worst moment to lose an aggregator. Past the cap,
        // drop the oldest slot instead and raise the watermark past it, so the rest
        // of this type treats it exactly as it treats a finalized slot. Dropping it
        // costs its Block, which is never assembled, and its place in the finalized
        // channel, which it never reaches; raising the watermark is what keeps that
        // cost to the slot itself rather than letting it start over empty.
        while self.slots_bytes > self.max_unfinalized_bytes {
            let Some((slot_min, slot_info)) = self.slots.pop_first() else {
                break;
            };
            self.slots_bytes -= slot_info.bytes;
            self.slot_evicted = self.slot_evicted.max(slot_min);
            counter!(metrics::CHANNEL_UNFINALIZED_EVICTED_TOTAL).increment(1);
        }
        // A slot can hold a dedup table and no messages, when every account it has
        // seen so far is still waiting on the transaction that names it. Nothing
        // above reaches those, so drain by watermark rather than by what was popped.
        loop {
            match self.dedup.keys().next().copied() {
                Some(slot_min) if slot_min <= self.slot_evicted => {
                    self.dedup.remove(&slot_min);
                }
                _ => break,
            }
        }
        gauge!(metrics::CHANNEL_UNFINALIZED_SLOTS_TOTAL).set(self.slots.len() as f64);
        gauge!(metrics::CHANNEL_UNFINALIZED_BYTES_TOTAL).set(self.slots_bytes as f64);

        update_memory_slot_metrics(&self.processed.shared.slots_lock());

        if let Some(mut wakers) = self.processed.shared.wakers_lock() {
            for waker in wakers.drain(..) {
                waker.wake();
            }
        }
    }
}

#[derive(Debug)]
struct SenderShared {
    shared: Arc<SharedChannel>,
    head: u64,
    tail: u64,
    bytes_total: usize,
    bytes_max: usize,
}

impl SenderShared {
    fn new(shared: &Arc<SharedChannel>, max_messages: usize, max_bytes: usize) -> Self {
        Self {
            shared: Arc::clone(shared),
            head: max_messages as u64 + 1,
            tail: max_messages as u64,
            bytes_total: 0,
            bytes_max: max_bytes,
        }
    }

    fn push(&mut self, slot: Slot, message: ParsedMessage, replay_index: Option<u64>) {
        let mut removed_max_slot = None;

        let mut slots_lock = self.shared.slots_lock();

        // bump current tail
        self.tail = self.tail.wrapping_add(1);

        // lock and update item
        self.bytes_total += message.size();
        let idx = self.shared.get_idx(self.tail);
        let mut item = self.shared.buffer_idx(idx);
        if let Some(message) = item.data.take() {
            self.head = self.head.wrapping_add(1);
            self.bytes_total -= message.size();
            removed_max_slot = Some(item.slot);
        }
        item.replay_index = replay_index.unwrap_or(u64::MAX);
        item.pos = self.tail;
        item.slot = slot;
        item.data = Some(message);
        drop(item);

        // drop messages by extra bytes
        while self.bytes_total >= self.bytes_max && self.head < self.tail {
            let idx = self.shared.get_idx(self.head);
            let mut item = self.shared.buffer_idx(idx);
            let Some(message) = item.data.take() else {
                panic!("nothing to remove to keep bytes under limit")
            };

            self.head = self.head.wrapping_add(1);
            self.bytes_total -= message.size();
            removed_max_slot = Some(match removed_max_slot {
                Some(slot) => item.slot.max(slot),
                None => item.slot,
            });
        }

        // store new position for receivers
        self.shared.tail.store(self.tail, Ordering::Relaxed);
        self.shared.head.store(self.head, Ordering::Relaxed);

        // update slot head info
        slots_lock
            .entry(slot)
            .or_insert_with(|| SlotHead { head: self.tail });

        // remove not-complete slots
        if let Some(remove_upto) = removed_max_slot {
            loop {
                match slots_lock.first_key_value() {
                    Some((slot, _)) if *slot <= remove_upto => {
                        let slot = *slot;
                        slots_lock.remove(&slot);
                    }
                    _ => break,
                }
            }
        }
    }
}

#[derive(Debug)]
pub struct ReceiverAsync {
    shared: Arc<SharedChannel>,
    head: u64,
    finished: bool,
    enable_notifications_accounts: bool,
    enable_notifications_transactions: bool,
    enable_notifications_entries: bool,
}

impl ReceiverAsync {
    fn recv_ref(&mut self, waker: &Waker) -> Result<Option<RecvItem>, RecvError> {
        let tail = self.shared.tail.load(Ordering::Relaxed);
        while self.head <= tail {
            let idx = self.shared.get_idx(self.head);
            let item = self.shared.buffer_idx(idx);
            if item.pos != self.head {
                return Err(RecvError::Lagged);
            }
            self.head = self.head.wrapping_add(1);

            let item = item.data.as_ref().ok_or(RecvError::Lagged)?;
            match item {
                ParsedMessage::Account(_) if !self.enable_notifications_accounts => continue,
                ParsedMessage::Transaction(_) if !self.enable_notifications_transactions => {
                    continue;
                }
                ParsedMessage::Entry(_) if !self.enable_notifications_entries => continue,
                ParsedMessage::Block(_) => continue,
                _ => {}
            }

            let data = FilteredUpdate {
                filters: SmallVec::new_const(),
                filtered_update: MessageRef::from(item).into(),
            }
            .encode_to_vec();
            return Ok(Some(Arc::new(data)));
        }

        if let Some(mut wakers) = self.shared.wakers_lock() {
            wakers.push(waker.clone());
        }
        Ok(None)
    }
}

impl Stream for ReceiverAsync {
    type Item = Result<RecvItem, RecvError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let me = self.get_mut();
        if me.finished {
            return Poll::Ready(None);
        }

        match me.recv_ref(cx.waker()) {
            Ok(Some(value)) => Poll::Ready(Some(Ok(value))),
            Ok(None) => Poll::Pending,
            Err(error) => {
                me.finished = true;
                Poll::Ready(Some(Err(error)))
            }
        }
    }
}

#[derive(Debug)]
pub struct ReceiverSync {
    shared_processed: Arc<SharedChannel>,
    shared_confirmed: Option<Arc<SharedChannel>>,
    shared_finalized: Option<Arc<SharedChannel>>,
}

impl ReceiverSync {
    pub fn try_recv(
        &self,
        commitment: CommitmentLevel,
        head: u64,
    ) -> Result<Option<ParsedMessage>, RecvError> {
        let Some(shared) = (match commitment {
            CommitmentLevel::Processed => Some(&self.shared_processed),
            CommitmentLevel::Confirmed => self.shared_confirmed.as_ref(),
            CommitmentLevel::Finalized => self.shared_finalized.as_ref(),
        }) else {
            return Err(RecvError::Closed);
        };

        let tail = shared.tail.load(Ordering::Relaxed);
        if head < tail {
            let idx = shared.get_idx(head);
            let item = shared.buffer_idx(idx);
            if item.pos != head {
                return Err(RecvError::Lagged);
            }

            return item.data.clone().ok_or(RecvError::Lagged).map(Some);
        }

        Ok(None)
    }

    /// True when the writer has already discarded the message at `head`.
    ///
    /// `try_recv` reports the same condition as `RecvError::Lagged`, but it is only
    /// reached while the subscriber is still being served. A subscriber parked behind
    /// a full outbound queue stops calling `try_recv` entirely, so this is the only
    /// way to notice that its position can no longer be served.
    pub fn is_lagged(&self, commitment: CommitmentLevel, head: u64) -> bool {
        let Some(shared) = (match commitment {
            CommitmentLevel::Processed => Some(&self.shared_processed),
            CommitmentLevel::Confirmed => self.shared_confirmed.as_ref(),
            CommitmentLevel::Finalized => self.shared_finalized.as_ref(),
        }) else {
            return false;
        };

        head < shared.head.load(Ordering::Relaxed)
    }
}

pub struct SharedChannel {
    tail: AtomicU64,
    head: AtomicU64,
    mask: u64,
    buffer: Box<[Mutex<Item>]>,
    slots: Mutex<BTreeMap<Slot, SlotHead>>,
    wakers: Option<Mutex<Vec<Waker>>>,
}

impl fmt::Debug for SharedChannel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Shared").field("mask", &self.mask).finish()
    }
}

impl SharedChannel {
    fn new(max_messages: usize, richat: bool) -> Self {
        let mut buffer = Vec::with_capacity(max_messages);
        for i in 0..max_messages {
            buffer.push(Mutex::new(Item {
                replay_index: u64::MAX,
                pos: i as u64,
                slot: 0,
                data: None,
            }));
        }

        Self {
            tail: AtomicU64::new(max_messages as u64),
            head: AtomicU64::new(max_messages as u64 + 1),
            mask: (max_messages - 1) as u64,
            buffer: buffer.into_boxed_slice(),
            slots: Mutex::default(),
            wakers: richat.then_some(Mutex::default()),
        }
    }

    pub fn get_head_by_replay_index(&self, replay_index: u64) -> Option<u64> {
        let tail = self.tail.load(Ordering::Relaxed);
        // The eviction frontier is stored on every push, so read it rather than
        // probing for it. A probe cannot tell an evicted entry from one that was
        // never written, and before the ring has wrapped once every entry below
        // the frontier is the second kind.
        let head = self.head.load(Ordering::Relaxed);
        if head > tail {
            return None;
        }

        // `replay_index` never decreases from `head` to `tail`, so this is a
        // plain lower bound: the first position that is not behind the target.
        let (mut lo, mut hi) = (head, tail);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let item = self.buffer_idx(self.get_idx(mid));
            if item.pos != mid {
                // Overwritten while we searched; what was asked for is gone.
                return None;
            }
            if item.replay_index < replay_index {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }

        let item = self.buffer_idx(self.get_idx(lo));
        (item.pos == lo && item.replay_index == replay_index).then_some(lo)
    }

    #[inline]
    const fn get_idx(&self, pos: u64) -> usize {
        (pos & self.mask) as usize
    }

    #[inline]
    fn buffer_idx(&self, idx: usize) -> MutexGuard<'_, Item> {
        mutex_lock(&self.buffer[idx])
    }

    #[inline]
    fn slots_lock(&self) -> MutexGuard<'_, BTreeMap<Slot, SlotHead>> {
        mutex_lock(&self.slots)
    }

    #[inline]
    fn wakers_lock(&self) -> Option<MutexGuard<'_, Vec<Waker>>> {
        self.wakers.as_ref().map(mutex_lock)
    }
}

fn update_memory_slot_metrics(slots: &BTreeMap<Slot, SlotHead>) {
    set_optional_slot_gauge(
        metrics::CHANNEL_MEMORY_FIRST_SLOT,
        slots.first_key_value().map(|(slot, _head)| *slot),
    );
    set_optional_slot_gauge(
        metrics::CHANNEL_MEMORY_LAST_SLOT,
        slots.last_key_value().map(|(slot, _head)| *slot),
    );
}

fn update_storage_slot_metrics(slots: &BTreeMap<Slot, ReplayInfo>) {
    set_optional_slot_gauge(
        metrics::CHANNEL_STORAGE_FIRST_SLOT,
        slots.first_key_value().map(|(slot, _info)| *slot),
    );
    set_optional_slot_gauge(
        metrics::CHANNEL_STORAGE_LAST_SLOT,
        slots.last_key_value().map(|(slot, _info)| *slot),
    );
}

fn set_optional_slot_gauge(metric: &'static str, slot: Option<Slot>) {
    gauge!(metric).set(optional_slot_gauge_value(slot));
}

fn optional_slot_gauge_value(slot: Option<Slot>) -> f64 {
    slot.map(|slot| slot as f64).unwrap_or(-1.0)
}

#[derive(Debug)]
struct Item {
    replay_index: u64,
    pos: u64,
    slot: Slot,
    data: Option<ParsedMessage>,
}

#[derive(Debug, Clone, Copy)]
struct SlotHead {
    head: u64,
}

#[derive(Debug, Default)]
struct SlotInfo {
    slot: Slot,
    block_created: bool,
    failed: bool,
    landed: bool,
    messages: Vec<Option<ParsedMessage>>,
    /// Size of the messages currently held in `messages`, kept so the owner can
    /// bound the bookkeeping it holds for slots that are not finalized yet.
    bytes: usize,
    accounts_dedup: HashMap<Pubkey, (u64, usize), RandomState>,
    transactions_count: usize,
    entries_count: usize,
    block_meta: Option<Arc<MessageBlockMeta>>,
    index: u64,
}

impl Drop for SlotInfo {
    fn drop(&mut self) {
        if !self.block_created && !self.failed && self.landed {
            let mut reasons = vec![];
            if let Some(block_meta) = &self.block_meta {
                let executed_transaction_count = block_meta.executed_transaction_count() as usize;
                if executed_transaction_count != self.transactions_count {
                    reasons.push(metrics::BlockMessageFailedReason::MismatchTransactions {
                        actual: self.transactions_count,
                        expected: executed_transaction_count,
                    });
                }
                let entries_count = block_meta.entries_count() as usize;
                if entries_count != self.entries_count {
                    reasons.push(metrics::BlockMessageFailedReason::MismatchEntries {
                        actual: self.entries_count,
                        expected: entries_count,
                    });
                }
            } else {
                reasons.push(metrics::BlockMessageFailedReason::MissedBlockMeta);
            }

            metrics::block_message_failed_inc(self.slot, &reasons);
        }
    }
}

impl SlotInfo {
    fn new(slot: Slot, index: u64) -> Self {
        Self {
            slot,
            block_created: false,
            failed: false,
            landed: false,
            messages: Vec::with_capacity(16_384),
            bytes: 0,
            accounts_dedup: HashMap::default(),
            transactions_count: 0,
            entries_count: 0,
            block_meta: None,
            index,
        }
    }

    fn get_block_message(&mut self, message: &ParsedMessage) -> Option<ParsedMessage> {
        // mark as landed
        if let ParsedMessage::Slot(message) = message
            && matches!(
                message.status(),
                SlotStatus::SlotConfirmed | SlotStatus::SlotFinalized
            )
        {
            self.landed = true;
        }

        // report error if block already created
        if self.block_created {
            if !self.failed {
                self.failed = true;
                let mut reasons = vec![];
                match message {
                    ParsedMessage::Slot(_) => {}
                    ParsedMessage::Account(_) => {
                        reasons.push(metrics::BlockMessageFailedReason::ExtraAccount);
                    }
                    ParsedMessage::Transaction(_) => {
                        reasons.push(metrics::BlockMessageFailedReason::ExtraTransaction);
                    }
                    ParsedMessage::Entry(_) => {
                        reasons.push(metrics::BlockMessageFailedReason::ExtraEntry);
                    }
                    ParsedMessage::BlockMeta(_) => {
                        reasons.push(metrics::BlockMessageFailedReason::ExtraBlockMeta);
                    }
                    ParsedMessage::Block(_) => {}
                }
                metrics::block_message_failed_inc(self.slot, &reasons);
            }
            return None;
        }

        // store message
        match message {
            ParsedMessage::Account(message) => {
                let idx_new = self.messages.len();
                let item = ParsedMessage::Account(Arc::clone(message));
                self.bytes += item.size();
                self.messages.push(Some(item));

                let pubkey = message.pubkey();
                let write_version = message.write_version();
                if let Some(entry) = self.accounts_dedup.get_mut(pubkey) {
                    if entry.0 < write_version {
                        if let Some(superseded) = self.messages[entry.1].take() {
                            self.bytes -= superseded.size();
                        }
                        *entry = (write_version, idx_new);
                    }
                } else {
                    self.accounts_dedup
                        .insert(*pubkey, (write_version, idx_new));
                }
            }
            ParsedMessage::Slot(_message) => {}
            ParsedMessage::Transaction(message) => {
                let item = ParsedMessage::Transaction(Arc::clone(message));
                self.bytes += item.size();
                self.messages.push(Some(item));
                self.transactions_count += 1;
            }
            ParsedMessage::Entry(message) => {
                let item = ParsedMessage::Entry(Arc::clone(message));
                self.bytes += item.size();
                self.messages.push(Some(item));
                self.entries_count += 1
            }
            ParsedMessage::BlockMeta(message) => {
                let item = ParsedMessage::BlockMeta(Arc::clone(message));
                self.bytes += item.size();
                self.messages.push(Some(item));
                self.block_meta = Some(Arc::clone(message));
            }
            ParsedMessage::Block(_message) => unreachable!(),
        }

        //  attempt to create Block
        if let Some(block_meta) = &self.block_meta
            && block_meta.executed_transaction_count() as usize == self.transactions_count
            && block_meta.entries_count() as usize == self.entries_count
        {
            self.block_created = true;

            let accounts = self
                .messages
                .iter()
                .filter_map(|item| item.as_ref().and_then(|item| item.get_account()))
                .collect();
            let transactions = self
                .messages
                .iter()
                .filter_map(|item| item.as_ref().and_then(|item| item.get_transaction()))
                .collect();
            let entries = self
                .messages
                .iter()
                .filter_map(|item| item.as_ref().and_then(|item| item.get_entry()))
                .collect();
            let block = ParsedMessage::Block(Arc::new(Message::unchecked_create_block(
                accounts,
                transactions,
                entries,
                Arc::clone(block_meta),
                block_meta.created_at(),
            )));
            self.messages.push(Some(block.clone()));

            return Some(block);
        }

        None
    }

    fn get_messages_cloned(&self) -> impl Iterator<Item = ParsedMessage> + '_ {
        self.messages
            .iter()
            .filter_map(|item| item.as_ref().cloned())
    }

    fn get_messages_owned(&mut self) -> impl Iterator<Item = ParsedMessage> + '_ {
        self.messages.drain(..).flatten()
    }
}

#[derive(Debug)]
struct ReplayInfo {
    head: u64,
    messages: Option<IntSet<u64>>,
}

impl ReplayInfo {
    const fn new(head: u64) -> Self {
        Self {
            head,
            messages: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use {
        super::{
            Arc, CancellationToken, CommitmentLevel, ConfigChannelInner,
            DedupInfoAccountTransactionKey, Message, MessageAccount, MessageBlock,
            MessageBlockMeta, MessageEntry, MessageParserEncoding, MessageSlot, MessageTransaction,
            Messages, Ordering, ParsedMessage, Pubkey, ReceiverSync, RecvError, Sender,
            SenderShared, SharedChannel, Signature, SlotStatus, optional_slot_gauge_value,
            update_storage_slot_metrics,
        },
        richat_filter::message::MessageBlockCreatedAt,
        richat_proto::geyser::{
            SubscribeUpdateAccountInfo, SubscribeUpdateBlockMeta, SubscribeUpdateEntry,
            SubscribeUpdateTransactionInfo,
        },
        std::collections::BTreeMap,
    };

    const RING: usize = 4;

    // The dedup key is built for every account update from every source. The
    // prost parser passes a transaction signature through at whatever length it
    // arrived, so a source that sends a malformed one reaches this conversion.
    // Converting it with `expect` panicked the process, which drops every
    // connected client at once and does so on both replicas, since they read the
    // same upstreams.
    //
    // Absent is the right answer: block rewards and system writes already have no
    // signature, so the dedup path handles `None` as an ordinary case.
    #[test]
    fn dedup_key_treats_a_malformed_signature_as_absent() {
        fn account(txn_signature: Option<Vec<u8>>) -> MessageAccount {
            MessageAccount::Prost {
                bank_id: None,
                pubkey: Pubkey::new_from_array([7; 32]),
                owner: Pubkey::new_from_array([8; 32]),
                account: SubscribeUpdateAccountInfo {
                    pubkey: vec![7; 32],
                    owner: vec![8; 32],
                    txn_signature,
                    ..Default::default()
                },
                slot: 1,
                is_startup: false,
                created_at: Default::default(),
                size: 1,
            }
        }

        for len in [0, 1, 5, 63, 65, 128] {
            let msg = account(Some(vec![1; len]));
            assert!(
                DedupInfoAccountTransactionKey::from(&msg)
                    .signature
                    .is_none(),
                "a {len}-byte signature is not a signature and must not panic"
            );
        }

        let good = account(Some(vec![3; 64]));
        assert_eq!(
            DedupInfoAccountTransactionKey::from(&good).signature,
            Some(Signature::from([3; 64])),
            "a well formed signature must still be kept"
        );

        let none = account(None);
        assert!(
            DedupInfoAccountTransactionKey::from(&none)
                .signature
                .is_none()
        );
    }

    fn slot_message(slot: u64) -> ParsedMessage {
        ParsedMessage::Slot(Arc::new(MessageSlot::Prost {
            bank_id: None,
            slot,
            parent: None,
            status: SlotStatus::SlotProcessed,
            dead_error: None,
            created_at: Default::default(),
            size: 1,
        }))
    }

    fn receiver(shared: &Arc<SharedChannel>) -> ReceiverSync {
        ReceiverSync {
            shared_processed: Arc::clone(shared),
            shared_confirmed: None,
            shared_finalized: None,
        }
    }

    // Brute-force reference for `get_head_by_replay_index`: the first readable
    // position carrying the target index, found by looking at every one.
    fn scan_for_replay_index(shared: &SharedChannel, target: u64) -> Option<u64> {
        let tail = shared.tail.load(Ordering::Relaxed);
        let head = shared.head.load(Ordering::Relaxed);
        if head > tail {
            return None;
        }
        (head..=tail).find(|pos| {
            let item = shared.buffer_idx(shared.get_idx(*pos));
            item.pos == *pos && item.replay_index == target
        })
    }

    // Pushes `count` messages, giving every `block_every`-th one the index the
    // next stored message will take, the way a Block message is indexed.
    fn fill_with_replay_indexes(
        sender: &mut SenderShared,
        count: u64,
        block_every: u64,
    ) -> Vec<u64> {
        let mut index = 0;
        let mut pushed = vec![];
        for i in 0..count {
            let is_block = block_every > 0 && i % block_every == block_every - 1;
            sender.push(i, slot_message(i), Some(index));
            pushed.push(index);
            if !is_block {
                index += 1;
            }
        }
        pushed
    }

    // Every target that is in the ring must be found, and every target that is
    // not must be reported absent -- checked against a linear scan rather than
    // against hand-written expectations, so the test cannot agree with the
    // search by sharing its reasoning.
    #[test]
    fn replay_index_lookup_agrees_with_a_linear_scan() {
        const BIG: usize = 16;
        // A partially filled ring, a wrapped ring, and a wrapped ring whose
        // newest message is a Block, which is the case that used to make the
        // search read "no storage index" as "the largest index".
        for (count, block_every) in [(5, 0), (5, 3), (40, 5), (40, 4), (41, 4), (64, 2)] {
            let shared = Arc::new(SharedChannel::new(BIG, false));
            let mut sender = SenderShared::new(&shared, BIG, usize::MAX);
            let pushed = fill_with_replay_indexes(&mut sender, count, block_every);
            let highest = pushed.iter().copied().max().unwrap_or(0);

            for target in 0..=highest + 2 {
                assert_eq!(
                    shared.get_head_by_replay_index(target),
                    scan_for_replay_index(&shared, target),
                    "count={count} block_every={block_every} target={target}"
                );
            }
        }
    }

    // The search used to rebuild the eviction frontier by probing for an entry
    // that looked written. Before the ring has wrapped once, no probe can find
    // one, so every lookup failed for the whole first pass through the ring --
    // about forty seconds of mainnet on the production ring size. A reader
    // stitching storage to memory in that window got nothing back.
    #[test]
    fn a_replay_index_is_found_before_the_ring_has_wrapped() {
        const BIG: usize = 16;
        let shared = Arc::new(SharedChannel::new(BIG, false));
        let mut sender = SenderShared::new(&shared, BIG, usize::MAX);

        assert_eq!(
            shared.get_head_by_replay_index(0),
            None,
            "nothing pushed yet"
        );

        fill_with_replay_indexes(&mut sender, 3, 0);
        for target in 0..3 {
            assert!(
                shared.get_head_by_replay_index(target).is_some(),
                "target {target} was pushed and must be found before the ring wraps"
            );
        }
    }

    #[test]
    fn is_lagged_follows_the_writers_eviction_frontier() {
        let shared = Arc::new(SharedChannel::new(RING, false));
        let mut sender = SenderShared::new(&shared, RING, 1024);
        let receiver = receiver(&shared);

        // the position of the first message the writer stores
        let head = shared.tail.load(Ordering::Relaxed) + 1;
        for slot in 0..RING as u64 {
            sender.push(slot, slot_message(slot), None);
        }

        assert!(!receiver.is_lagged(CommitmentLevel::Processed, head));
        assert!(matches!(
            receiver.try_recv(CommitmentLevel::Processed, head),
            Ok(Some(_))
        ));

        // one more message overwrites the slot that head points at
        sender.push(RING as u64, slot_message(RING as u64), None);

        assert!(receiver.is_lagged(CommitmentLevel::Processed, head));
        assert!(matches!(
            receiver.try_recv(CommitmentLevel::Processed, head),
            Err(RecvError::Lagged)
        ));
    }

    // The reap uses is_lagged in place of try_recv when the outbound queue is
    // full. The two must not disagree, or a client is dropped while its data is
    // still there, or kept after its data is gone.
    fn assert_is_lagged_matches_try_recv(max_bytes: usize) {
        let shared = Arc::new(SharedChannel::new(RING, false));
        let mut sender = SenderShared::new(&shared, RING, max_bytes);
        let receiver = receiver(&shared);
        let first = shared.tail.load(Ordering::Relaxed) + 1;

        for slot in 0..(RING as u64 * 3) {
            sender.push(slot, slot_message(slot), None);
            for head in first..=shared.tail.load(Ordering::Relaxed) {
                let lagged = receiver.is_lagged(CommitmentLevel::Processed, head);
                match receiver.try_recv(CommitmentLevel::Processed, head) {
                    Err(RecvError::Lagged) => {
                        assert!(lagged, "try_recv lagged, is_lagged did not at {head}")
                    }
                    other => assert!(!lagged, "is_lagged at {head}, try_recv returned {other:?}"),
                }
            }
        }
    }

    #[test]
    fn is_lagged_agrees_with_try_recv_on_every_position() {
        // Two writers evict for different reasons and only one leaves the slot
        // readable: a ring wrap overwrites `pos`, while the byte budget clears
        // `data` and leaves `pos` matching. Both must read as lagged.
        assert_is_lagged_matches_try_recv(1024);
        assert_is_lagged_matches_try_recv(2);
    }

    #[test]
    fn is_lagged_is_false_when_the_commitment_has_no_channel() {
        // No channel is not data loss: try_recv reports Closed there, and the
        // worker ends the stream with its own error.
        let shared = Arc::new(SharedChannel::new(RING, false));
        assert!(!receiver(&shared).is_lagged(CommitmentLevel::Finalized, 0));
    }

    // The three cases below all reach `Sender::push` with dedup on, which is the
    // production configuration, and each one panicked the whole process before
    // these guards. A panic here is not one bad message: it drops every client on
    // both replicas at once, because the replicas read the same upstreams.
    fn dedup_sender() -> Sender {
        let (mut messages, _threads) = Messages::new(
            MessageParserEncoding::Prost,
            ConfigChannelInner {
                max_messages: 16,
                max_bytes: 64 * 1024,
                max_unfinalized_bytes: None,
                storage: None,
            },
            true,
            false,
            false,
            CancellationToken::new(),
        )
        .expect("a channel with no storage always opens");
        messages
            .to_sender(1)
            .expect("a sender with no storage always builds")
            .0
    }

    fn sender_with_unfinalized_cap(max_unfinalized_bytes: usize) -> Sender {
        let (mut messages, _threads) = Messages::new(
            MessageParserEncoding::Prost,
            ConfigChannelInner {
                max_messages: 16,
                max_bytes: 64 * 1024,
                max_unfinalized_bytes: None,
                storage: None,
            },
            true,
            // A finalized channel exists in production, and a slot handed to it
            // is removed on a different path from the catch-up loop. Both paths
            // have to give the bytes back.
            true,
            false,
            CancellationToken::new(),
        )
        .expect("a channel with no storage always opens");
        // Set the cap past the config floor, which exists to stop a cap smaller
        // than one real slot. These tests want exactly that, on messages a few
        // bytes wide, so they ask the channel directly instead of the config.
        messages.max_unfinalized_bytes = max_unfinalized_bytes;
        messages
            .to_sender(1)
            .expect("a sender with no storage always builds")
            .0
    }

    fn account_at(slot: u64, write_version: u64) -> Message {
        Message::Account(MessageAccount::Prost {
            bank_id: None,
            pubkey: Pubkey::new_from_array([7; 32]),
            owner: Pubkey::new_from_array([8; 32]),
            account: SubscribeUpdateAccountInfo {
                pubkey: vec![7; 32],
                owner: vec![8; 32],
                write_version,
                ..Default::default()
            },
            slot,
            is_startup: false,
            created_at: Default::default(),
            size: 1,
        })
    }

    // Only the newest write of an account is kept; the ones it supersedes are
    // dropped from the slot. If the running total does not drop with them it
    // climbs on an account-heavy stream -- which mainnet is -- and the cap starts
    // evicting slots that a healthy stream is still filling.
    #[test]
    fn superseded_account_writes_stop_counting_against_the_cap() {
        let mut sender = sender_with_unfinalized_cap(2);

        for write_version in 0..8 {
            sender.push(false, "test", account_at(1, write_version));
        }

        assert_eq!(
            sender.slots_bytes, 1,
            "eight writes of one account retain one message"
        );
        assert!(
            sender.slots.contains_key(&1),
            "slot 1 holds one message and must not have been evicted"
        );
    }

    fn entry_at(slot: u64, index: u64) -> Message {
        Message::Entry(MessageEntry::Prost {
            entry: SubscribeUpdateEntry {
                slot,
                index,
                ..Default::default()
            },
            created_at: Default::default(),
            size: 1,
        })
    }

    // The per-slot bookkeeping is freed only when a slot is finalized. A chain
    // that stops finalizing, or sources that stop sending the status, left it
    // growing at the full inbound rate with nothing to stop it: on production
    // numbers that is the pod's memory limit inside minutes, during the incident
    // when the aggregator is least affordable to lose.
    #[test]
    fn unfinalized_bookkeeping_stops_growing_at_its_cap() {
        const CAP: usize = 4;
        let mut sender = sender_with_unfinalized_cap(CAP);

        for slot in 1..=64 {
            sender.push(true, "test", entry_at(slot, 0));
            assert!(
                sender.slots_bytes <= CAP,
                "slot {slot}: {} bytes held against a cap of {CAP}",
                sender.slots_bytes
            );
        }
        assert!(
            sender.slots.len() <= CAP && sender.dedup.len() <= CAP,
            "{} slots and {} dedup tables survived 64 unfinalized slots",
            sender.slots.len(),
            sender.dedup.len()
        );
    }

    // Dropping a slot under memory pressure takes it out of `slots`, which until
    // the watermark was added was the only thing that happened. Nothing stopped a
    // later message from putting it back, and a slot that comes back comes back
    // empty: it assembles a Block out of whatever arrives next, it is handed to
    // the finalized channel with none of the messages it had collected, and with
    // storage on it writes a second start index for a slot that already has one.
    // The watermark is what makes a dropped slot stay dropped, so this walks the
    // same sequence that used to resurrect one.
    #[test]
    fn an_evicted_slot_cannot_come_back() {
        let mut sender = sender_with_unfinalized_cap(2);

        // Fill past the cap so the early slots are dropped.
        for slot in 1..=8 {
            sender.push(true, "test", entry_at(slot, 0));
        }
        let evicted = sender.slot_evicted;
        assert!(evicted > 0, "the cap should have dropped at least one slot");
        assert!(
            !sender.slots.contains_key(&evicted),
            "slot {evicted} was dropped, so it should not be held"
        );

        // A second source now delivers its copy of the dropped slot, and then that
        // slot finalizes -- the exact pair that used to rebuild it from nothing.
        let held_before = sender.slots_bytes;
        sender.push(true, "other", entry_at(evicted, 0));
        sender.push(true, "other", entry_at(evicted, 1));
        sender.push(
            true,
            "other",
            Message::Slot(MessageSlot::Prost {
                bank_id: None,
                slot: evicted,
                parent: None,
                status: SlotStatus::SlotFinalized,
                dead_error: None,
                created_at: Default::default(),
                size: 1,
            }),
        );

        assert!(
            !sender.slots.contains_key(&evicted),
            "slot {evicted} was dropped and came back"
        );
        assert!(
            !sender.dedup.contains_key(&evicted),
            "slot {evicted} was dropped and got a fresh dedup table"
        );
        assert_eq!(
            sender.slots_bytes, held_before,
            "messages for a dropped slot should not be charged against the cap"
        );
        assert_eq!(
            sender.slot_finalized, 0,
            "a dropped slot should not move the finalized watermark"
        );
    }

    // The cap is only as good as the running total behind it. If a byte is added
    // on push and not taken off on removal, the total drifts up and the cap
    // starts evicting a healthy stream; drift the other way and it never evicts.
    #[test]
    fn finalizing_every_slot_leaves_nothing_behind() {
        let mut sender = sender_with_unfinalized_cap(usize::MAX);

        for slot in 1..=8 {
            sender.push(true, "test", entry_at(slot, 0));
            sender.push(true, "test", entry_at(slot, 1));
            sender.push(
                true,
                "test",
                Message::Slot(MessageSlot::Prost {
                    bank_id: None,
                    slot,
                    parent: None,
                    status: SlotStatus::SlotFinalized,
                    dead_error: None,
                    created_at: Default::default(),
                    size: 1,
                }),
            );
            assert_eq!(
                sender.slots_bytes, 0,
                "slot {slot} was finalized, so nothing should still be held for it"
            );
        }
        assert!(sender.slots.is_empty(), "every slot was finalized");
    }

    fn entry(index: u64) -> Message {
        Message::Entry(MessageEntry::Prost {
            entry: SubscribeUpdateEntry {
                slot: 1,
                index,
                ..Default::default()
            },
            created_at: Default::default(),
            size: 1,
        })
    }

    // `next_power_of_two` of a power of two is itself, so resizing to the index
    // left the vector one element short of the index it was grown for. 512 is the
    // first such index on a real stream: `entries` starts at 256, so a source that
    // joins mid slot and sends entry 512 first was enough.
    #[test]
    fn an_entry_index_on_a_power_of_two_boundary_is_in_bounds() {
        dedup_sender().push(true, "test", entry(512));
    }

    // The index arrives unvalidated and sizes an allocation. Near `usize::MAX` the
    // power-of-two round up overflows: it wraps to zero in release, where the
    // profile sets no overflow checks, and the index is then past the end.
    #[test]
    fn an_implausible_entry_index_is_dropped_rather_than_allocated() {
        dedup_sender().push(true, "test", entry(u64::MAX));
    }

    // The prost parser copies the signature field through at whatever length it
    // arrived, and the dedup map keyed on it with an `expect`. Omitting the field
    // entirely was enough.
    #[test]
    fn a_malformed_transaction_signature_does_not_panic_the_ingest() {
        for signature in [vec![], vec![9; 5], vec![9; 65]] {
            dedup_sender().push(
                true,
                "test",
                Message::Transaction(MessageTransaction::Prost {
                    bank_id: 0,
                    error: None,
                    account_keys: Default::default(),
                    transaction: SubscribeUpdateTransactionInfo {
                        signature,
                        index: 1,
                        ..Default::default()
                    },
                    slot: 1,
                    created_at: Default::default(),
                    size: 1,
                }),
            );
        }
    }

    // richat never subscribes to Block, but the prost parser builds one, so an
    // upstream can send it and both arms that handled it said `unreachable!`.
    #[test]
    fn an_unsupported_block_message_is_dropped_on_both_dedup_paths() {
        let block = || {
            Message::Block(MessageBlock {
                accounts: vec![],
                transactions: vec![],
                entries: vec![],
                block_meta: Arc::new(MessageBlockMeta::Prost {
                    block_meta: SubscribeUpdateBlockMeta {
                        slot: 1,
                        ..Default::default()
                    },
                    block_height: 1,
                    created_at: Default::default(),
                    size: 1,
                }),
                created_at: MessageBlockCreatedAt::Prost(Default::default()),
            })
        };

        dedup_sender().push(true, "test", block());
        dedup_sender().push(false, "test", block());
    }

    #[test]
    fn storage_slot_metrics_report_empty_as_negative_one() {
        update_storage_slot_metrics(&BTreeMap::new());

        assert_eq!(optional_slot_gauge_value(None), -1.0);
        assert_eq!(optional_slot_gauge_value(Some(42)), 42.0);
    }
}

/// An entry index above this cannot be real: a slot holds thousands of entries,
/// not millions. The index arrives unvalidated from a source and is used to size
/// an allocation, so it is bounded before it gets there.
const DEDUP_ENTRY_INDEX_MAX: usize = 1 << 20;

#[derive(Debug)]
struct DedupInfo {
    slots: [bool; 7],
    accounts_updates: HashSet<DedupInfoAccountTransactionKey, RandomState>,
    accounts_updates_phantom_index: u64,
    transactions: HashMap<Signature, DedupInfoTransactionIndex, RandomState>,
    entries: Vec<bool>,
    block_meta: bool,
}

impl Default for DedupInfo {
    fn default() -> Self {
        Self {
            slots: [false; 7],
            accounts_updates: HashSet::with_capacity_and_hasher(8_192, RandomState::default()),
            accounts_updates_phantom_index: 0,
            transactions: HashMap::with_capacity_and_hasher(8_192, RandomState::default()),
            entries: std::iter::repeat_n(false, 256).collect(),
            block_meta: false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct DedupInfoAccountTransactionKey {
    signature: Option<Signature>,
    pubkey: Pubkey,
}

impl From<&MessageAccount> for DedupInfoAccountTransactionKey {
    fn from(value: &MessageAccount) -> Self {
        Self {
            // No signature is an ordinary value here: block rewards and system
            // account writes have none, and the dedup path already handles that.
            // A signature that is present but not of signature length is an
            // upstream protocol violation. Treat it as absent rather than
            // panicking: this runs on every account update from every source, so
            // one malformed message from any one source would otherwise take the
            // whole process down, and every client with it. Count it so that a
            // source sending them is visible.
            signature: value.txn_signature().and_then(|sig| match sig.try_into() {
                Ok(signature) => Some(signature),
                Err(_) => {
                    counter!(metrics::CHANNEL_INVALID_MESSAGE_TOTAL, "reason" => "account_txn_signature")
                        .increment(1);
                    None
                }
            }),
            pubkey: *value.pubkey(),
        }
    }
}

#[derive(Debug)]
enum DedupInfoTransactionIndex {
    Index(usize),
    Accounts(Vec<MessageAccount>),
}
