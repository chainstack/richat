use {
    crate::protobuf::decode::{
        LimitedDecode, SubscribeUpdateLimitedDecode, UpdateOneofLimitedDecode,
        UpdateOneofLimitedDecodeAccount, UpdateOneofLimitedDecodeEntry,
        UpdateOneofLimitedDecodeSlot, UpdateOneofLimitedDecodeTransaction,
        UpdateOneofLimitedDecodeTransactionInfo,
    },
    prost::{
        Message as _,
        bytes::Buf,
        encoding::{decode_varint, encode_varint, encoded_len_varint},
    },
    prost_types::Timestamp,
    richat_proto::{
        convert_from,
        geyser::{
            SlotStatus, SubscribeUpdate, SubscribeUpdateAccountInfo, SubscribeUpdateBlockMeta,
            SubscribeUpdateEntry, SubscribeUpdateTransactionInfo, subscribe_update::UpdateOneof,
        },
        solana::storage::confirmed_block::{TransactionError, TransactionStatusMeta},
    },
    serde::{Deserialize, Serialize},
    solana_account::ReadableAccount,
    solana_clock::{Epoch, Slot},
    solana_pubkey::{PUBKEY_BYTES, Pubkey},
    solana_signature::{SIGNATURE_BYTES, Signature},
    solana_transaction_status::{
        ConfirmedBlock, TransactionWithStatusMeta, VersionedTransactionWithStatusMeta,
    },
    std::{
        borrow::Cow,
        collections::HashSet,
        ops::{Deref, Range},
        sync::{Arc, OnceLock},
    },
    thiserror::Error,
};

#[derive(Debug, Error)]
pub enum MessageParseError {
    #[error(transparent)]
    Prost(#[from] prost::DecodeError),
    #[error("Field `{0}` should be defined")]
    FieldNotDefined(&'static str),
    #[error("Invalid enum value: {0}")]
    InvalidEnumValue(i32),
    #[error("Invalid pubkey length")]
    InvalidPubkey,
    #[error("Invalid update: {0}")]
    InvalidUpdateMessage(&'static str),
    #[error("Incompatible encoding")]
    IncompatibleEncoding,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MessageParserEncoding {
    /// Use optimized parser to extract only required fields
    Limited,
    /// Parse full message with `prost`
    Prost,
}

#[derive(Debug, Clone, Copy)]
pub enum MessageRef<'a> {
    Slot(&'a MessageSlot),
    Account(&'a MessageAccount),
    Transaction(&'a MessageTransaction),
    Entry(&'a MessageEntry),
    BlockMeta(&'a MessageBlockMeta),
    Block(&'a MessageBlock),
}

impl<'a> From<&'a Message> for MessageRef<'a> {
    fn from(message: &'a Message) -> Self {
        match message {
            Message::Slot(msg) => Self::Slot(msg),
            Message::Account(msg) => Self::Account(msg),
            Message::Transaction(msg) => Self::Transaction(msg),
            Message::Entry(msg) => Self::Entry(msg),
            Message::BlockMeta(msg) => Self::BlockMeta(msg),
            Message::Block(msg) => Self::Block(msg),
        }
    }
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone)]
pub enum Message {
    Slot(MessageSlot),
    Account(MessageAccount),
    Transaction(MessageTransaction),
    Entry(MessageEntry),
    BlockMeta(MessageBlockMeta),
    Block(MessageBlock),
}

impl Message {
    pub fn parse(
        data: Cow<'_, [u8]>,
        parser: MessageParserEncoding,
    ) -> Result<Self, MessageParseError> {
        match parser {
            MessageParserEncoding::Limited => MessageParserLimited::parse(data),
            MessageParserEncoding::Prost => MessageParserProst::parse(data),
        }
    }

    pub fn create_block(
        accounts: Vec<Arc<MessageAccount>>,
        transactions: Vec<Arc<MessageTransaction>>,
        entries: Vec<Arc<MessageEntry>>,
        block_meta: Arc<MessageBlockMeta>,
        created_at: impl Into<MessageBlockCreatedAt>,
    ) -> Result<Self, MessageParseError> {
        let created_at = created_at.into();
        let created_at_encoding = created_at.encoding();

        for encoding in std::iter::once(block_meta.encoding())
            .chain(accounts.iter().map(|x| x.encoding()))
            .chain(transactions.iter().map(|x| x.encoding()))
            .chain(entries.iter().map(|x| x.encoding()))
        {
            if encoding != created_at_encoding {
                return Err(MessageParseError::IncompatibleEncoding);
            }
        }

        Ok(Self::Block(Self::unchecked_create_block(
            accounts,
            transactions,
            entries,
            block_meta,
            created_at,
        )))
    }

    pub const fn unchecked_create_block(
        accounts: Vec<Arc<MessageAccount>>,
        transactions: Vec<Arc<MessageTransaction>>,
        entries: Vec<Arc<MessageEntry>>,
        block_meta: Arc<MessageBlockMeta>,
        created_at: MessageBlockCreatedAt,
    ) -> MessageBlock {
        MessageBlock {
            accounts,
            transactions,
            entries,
            block_meta,
            created_at,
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

    pub const fn created_at(&self) -> MessageBlockCreatedAt {
        match self {
            Self::Slot(msg) => msg.created_at(),
            Self::Account(msg) => msg.created_at(),
            Self::Transaction(msg) => msg.created_at(),
            Self::Entry(msg) => msg.created_at(),
            Self::BlockMeta(msg) => msg.created_at(),
            Self::Block(msg) => msg.created_at(),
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
}

#[derive(Debug)]
pub struct MessageParserLimited;

impl MessageParserLimited {
    pub fn parse(data: Cow<'_, [u8]>) -> Result<Message, MessageParseError> {
        let data = data.into_owned();
        let update = SubscribeUpdateLimitedDecode::decode(data.as_slice())?;
        let created_at = update
            .created_at
            .ok_or(MessageParseError::FieldNotDefined("created_at"))?;

        Ok(
            match update
                .update_oneof
                .ok_or(MessageParseError::FieldNotDefined("update_oneof"))?
            {
                UpdateOneofLimitedDecode::Slot(range) => {
                    let message = UpdateOneofLimitedDecodeSlot::decode(
                        &data.as_slice()[range.start..range.end],
                    )?;
                    Message::Slot(MessageSlot::Limited {
                        slot: message.slot,
                        parent: message.parent,
                        status: SlotStatus::try_from(message.status)
                            .map_err(|_| MessageParseError::InvalidEnumValue(message.status))?,
                        dead_error: message.dead_error,
                        created_at,
                        buffer: data,
                        range,
                    })
                }
                UpdateOneofLimitedDecode::Account(range) => {
                    let message = UpdateOneofLimitedDecodeAccount::decode(
                        &data.as_slice()[range.start..range.end],
                    )?;

                    if message.account == usize::MAX {
                        return Err(MessageParseError::FieldNotDefined("account"));
                    }

                    let mut data_range = message.data;
                    data_range.start += range.start;
                    data_range.end += range.start;

                    Message::Account(MessageAccount::Limited {
                        pubkey: message.pubkey,
                        owner: message.owner,
                        lamports: message.lamports,
                        executable: message.executable,
                        rent_epoch: message.rent_epoch,
                        data: data_range,
                        txn_signature_offset: message
                            .txn_signature_offset
                            .map(|offset| offset + range.start),
                        write_version: message.write_version + range.start,
                        slot: message.slot,
                        is_startup: message.is_startup,
                        created_at,
                        buffer: data,
                        account_offset: message.account + range.start,
                        range,
                    })
                }
                UpdateOneofLimitedDecode::Transaction(range) => {
                    let message = UpdateOneofLimitedDecodeTransaction::decode(
                        &data.as_slice()[range.start..range.end],
                    )?;
                    let mut transaction_range = message
                        .transaction
                        .ok_or(MessageParseError::FieldNotDefined("transaction"))?;
                    transaction_range.start += range.start;
                    transaction_range.end += range.start;

                    let tx_info = UpdateOneofLimitedDecodeTransactionInfo::decode(
                        &data.as_slice()[transaction_range.start..transaction_range.end],
                    )?;

                    let error = tx_info
                        .err
                        .map(|err_range| {
                            TransactionError::decode(
                                &data.as_slice()[transaction_range.start + err_range.start
                                    ..transaction_range.start + err_range.end],
                            )
                        })
                        .transpose()?;

                    Message::Transaction(MessageTransaction::Limited {
                        signature_offset: tx_info
                            .signature_offset
                            .map(|offset| transaction_range.start + offset),
                        error,
                        account_keys: tx_info.account_keys,
                        is_vote: tx_info.is_vote,
                        index: tx_info.index,
                        transaction_range,
                        transaction: OnceLock::new(),
                        slot: message.slot,
                        created_at,
                        buffer: data,
                        range,
                    })
                }
                UpdateOneofLimitedDecode::TransactionStatus(_) => {
                    return Err(MessageParseError::InvalidUpdateMessage("TransactionStatus"));
                }
                UpdateOneofLimitedDecode::Entry(range) => {
                    let entry = UpdateOneofLimitedDecodeEntry::decode(
                        &data.as_slice()[range.start..range.end],
                    )?;
                    Message::Entry(MessageEntry::Limited {
                        slot: entry.slot,
                        index: entry.index,
                        executed_transaction_count: entry.executed_transaction_count,
                        created_at,
                        buffer: data,
                        range,
                    })
                }
                UpdateOneofLimitedDecode::BlockMeta(range) => {
                    let block_meta =
                        SubscribeUpdateBlockMeta::decode(&data.as_slice()[range.start..range.end])?;

                    let block_height = block_meta
                        .block_height
                        .map(|v| v.block_height)
                        .ok_or(MessageParseError::FieldNotDefined("block_height"))?;

                    Message::BlockMeta(MessageBlockMeta::Limited {
                        block_meta,
                        block_height,
                        created_at,
                        buffer: data,
                        range,
                    })
                }
                UpdateOneofLimitedDecode::Block(_) => {
                    return Err(MessageParseError::InvalidUpdateMessage("Block"));
                }
                UpdateOneofLimitedDecode::Ping(_) => {
                    return Err(MessageParseError::InvalidUpdateMessage("Ping"));
                }
                UpdateOneofLimitedDecode::Pong(_) => {
                    return Err(MessageParseError::InvalidUpdateMessage("Pong"));
                }
            },
        )
    }
}

#[derive(Debug)]
pub struct MessageParserProst;

impl MessageParserProst {
    pub fn parse(data: Cow<'_, [u8]>) -> Result<Message, MessageParseError> {
        let update = SubscribeUpdate::decode(data.deref())?;
        let encoded_len = data.len();

        let created_at = update
            .created_at
            .ok_or(MessageParseError::FieldNotDefined("created_at"))?;

        Ok(
            match update
                .update_oneof
                .ok_or(MessageParseError::FieldNotDefined("update_oneof"))?
            {
                UpdateOneof::Slot(message) => Message::Slot(MessageSlot::Prost {
                    slot: message.slot,
                    parent: message.parent,
                    status: SlotStatus::try_from(message.status)
                        .map_err(|_| MessageParseError::InvalidEnumValue(message.status))?,
                    dead_error: message.dead_error,
                    bank_id: message.bank_id,
                    created_at,
                    size: encoded_len,
                }),
                UpdateOneof::Account(message) => {
                    let account = message
                        .account
                        .ok_or(MessageParseError::FieldNotDefined("account"))?;
                    Message::Account(MessageAccount::Prost {
                        pubkey: account
                            .pubkey
                            .as_slice()
                            .try_into()
                            .map_err(|_| MessageParseError::InvalidPubkey)?,
                        owner: account
                            .owner
                            .as_slice()
                            .try_into()
                            .map_err(|_| MessageParseError::InvalidPubkey)?,
                        account,
                        slot: message.slot,
                        is_startup: message.is_startup,
                        bank_id: message.bank_id,
                        created_at,
                        size: PUBKEY_BYTES + PUBKEY_BYTES + encoded_len + 20,
                    })
                }
                UpdateOneof::Transaction(message) => {
                    let transaction = message
                        .transaction
                        .ok_or(MessageParseError::FieldNotDefined("transaction"))?;
                    let meta = transaction
                        .meta
                        .as_ref()
                        .ok_or(MessageParseError::FieldNotDefined("meta"))?;

                    let account_keys =
                        MessageTransaction::gen_account_keys_prost(&transaction, meta)?;
                    let account_keys_capacity = account_keys.capacity();

                    Message::Transaction(MessageTransaction::Prost {
                        error: meta.err.clone(),
                        account_keys,
                        transaction,
                        slot: message.slot,
                        bank_id: message.bank_id,
                        created_at,
                        size: encoded_len + SIGNATURE_BYTES + account_keys_capacity * PUBKEY_BYTES,
                    })
                }
                UpdateOneof::TransactionStatus(_) => {
                    return Err(MessageParseError::InvalidUpdateMessage("TransactionStatus"));
                }
                UpdateOneof::BlockFooter(_) => {
                    return Err(MessageParseError::InvalidUpdateMessage("BlockFooter"));
                }
                UpdateOneof::EntryUpdateParent(_) => {
                    return Err(MessageParseError::InvalidUpdateMessage("EntryUpdateParent"));
                }
                UpdateOneof::Entry(entry) => Message::Entry(MessageEntry::Prost {
                    entry,
                    created_at,
                    size: encoded_len,
                }),
                UpdateOneof::BlockMeta(block_meta) => {
                    let block_height = block_meta
                        .block_height
                        .map(|v| v.block_height)
                        .ok_or(MessageParseError::FieldNotDefined("block_height"))?;
                    Message::BlockMeta(MessageBlockMeta::Prost {
                        block_meta,
                        block_height,
                        created_at,
                        size: encoded_len,
                    })
                }
                UpdateOneof::Block(message) => {
                    let accounts = message
                        .accounts
                        .into_iter()
                        .map(|account| {
                            let encoded_len = account.encoded_len();
                            Ok(Arc::new(MessageAccount::Prost {
                                pubkey: account
                                    .pubkey
                                    .as_slice()
                                    .try_into()
                                    .map_err(|_| MessageParseError::InvalidPubkey)?,
                                owner: account
                                    .owner
                                    .as_slice()
                                    .try_into()
                                    .map_err(|_| MessageParseError::InvalidPubkey)?,
                                account,
                                slot: message.slot,
                                is_startup: false,
                                // Block.bank_id is a plain uint64, so 0 is
                                // indistinguishable from unset on the wire.
                                bank_id: (message.bank_id != 0).then_some(message.bank_id),
                                created_at,
                                size: PUBKEY_BYTES + PUBKEY_BYTES + encoded_len + 32,
                            }))
                        })
                        .collect::<Result<_, MessageParseError>>()?;

                    let transactions = message
                        .transactions
                        .into_iter()
                        .map(|transaction| {
                            let meta = transaction
                                .meta
                                .as_ref()
                                .ok_or(MessageParseError::FieldNotDefined("meta"))?;

                            let account_keys =
                                MessageTransaction::gen_account_keys_prost(&transaction, meta)?;
                            let account_keys_capacity = account_keys.capacity();

                            Ok(Arc::new(MessageTransaction::Prost {
                                error: meta.err.clone(),
                                account_keys,
                                transaction,
                                slot: message.slot,
                                bank_id: message.bank_id,
                                created_at,
                                size: encoded_len
                                    + SIGNATURE_BYTES
                                    + account_keys_capacity * PUBKEY_BYTES,
                            }))
                        })
                        .collect::<Result<_, MessageParseError>>()?;

                    let entries = message
                        .entries
                        .into_iter()
                        .map(|entry| {
                            let encoded_len = entry.encoded_len();
                            Arc::new(MessageEntry::Prost {
                                entry,
                                created_at,
                                size: encoded_len,
                            })
                        })
                        .collect();

                    let block_meta = SubscribeUpdateBlockMeta {
                        slot: message.slot,
                        blockhash: message.blockhash,
                        rewards: message.rewards,
                        block_time: message.block_time,
                        block_height: message.block_height,
                        bank_id: message.bank_id,
                        parent_slot: message.parent_slot,
                        parent_blockhash: message.parent_blockhash,
                        executed_transaction_count: message.executed_transaction_count,
                        entries_count: message.entries_count,
                    };
                    let encoded_len = block_meta.encoded_len();
                    let block_height = block_meta
                        .block_height
                        .map(|v| v.block_height)
                        .ok_or(MessageParseError::FieldNotDefined("block_height"))?;

                    Message::Block(MessageBlock {
                        accounts,
                        transactions,
                        entries,
                        block_meta: Arc::new(MessageBlockMeta::Prost {
                            block_meta,
                            block_height,
                            created_at,
                            size: encoded_len,
                        }),
                        created_at: MessageBlockCreatedAt::Prost(created_at),
                    })
                }
                UpdateOneof::Ping(_) => {
                    return Err(MessageParseError::InvalidUpdateMessage("Ping"));
                }
                UpdateOneof::Pong(_) => {
                    return Err(MessageParseError::InvalidUpdateMessage("Pong"));
                }
            },
        )
    }
}

#[derive(Debug, Clone)]
pub enum MessageSlot {
    Limited {
        slot: Slot,
        parent: Option<Slot>,
        status: SlotStatus,
        dead_error: Option<Range<usize>>,
        created_at: Timestamp,
        buffer: Vec<u8>,
        range: Range<usize>,
    },
    Prost {
        slot: Slot,
        parent: Option<Slot>,
        status: SlotStatus,
        dead_error: Option<String>,
        bank_id: Option<u64>,
        created_at: Timestamp,
        size: usize,
    },
}

impl MessageSlot {
    pub const fn encoding(&self) -> MessageParserEncoding {
        match self {
            Self::Limited { .. } => MessageParserEncoding::Limited,
            Self::Prost { .. } => MessageParserEncoding::Prost,
        }
    }

    pub const fn created_at(&self) -> MessageBlockCreatedAt {
        match self {
            Self::Limited { created_at, .. } => MessageBlockCreatedAt::Limited(*created_at),
            Self::Prost { created_at, .. } => MessageBlockCreatedAt::Prost(*created_at),
        }
    }

    pub const fn slot(&self) -> Slot {
        match self {
            Self::Limited { slot, .. } => *slot,
            Self::Prost { slot, .. } => *slot,
        }
    }

    pub const fn size(&self) -> usize {
        match self {
            Self::Limited { buffer, .. } => buffer.len() + 64,
            Self::Prost { size, .. } => *size,
        }
    }

    pub const fn status(&self) -> SlotStatus {
        match self {
            Self::Limited { status, .. } => *status,
            Self::Prost { status, .. } => *status,
        }
    }

    pub const fn parent(&self) -> Option<Slot> {
        match self {
            Self::Limited { parent, .. } => *parent,
            Self::Prost { parent, .. } => *parent,
        }
    }

    pub fn dead_error(&self) -> Option<&str> {
        match self {
            Self::Limited {
                dead_error, buffer, ..
            } => dead_error.as_ref().map(|range| unsafe {
                std::str::from_utf8_unchecked(&buffer.as_slice()[range.start..range.end])
            }),
            Self::Prost { dead_error, .. } => dead_error.as_deref(),
        }
    }
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone)]
#[cfg_attr(test, derive(PartialEq))]
pub enum MessageAccount {
    Limited {
        pubkey: Pubkey,
        owner: Pubkey,
        lamports: u64,
        executable: bool,
        rent_epoch: Epoch,
        data: Range<usize>,
        txn_signature_offset: Option<usize>,
        write_version: usize,
        slot: Slot,
        is_startup: bool,
        created_at: Timestamp,
        buffer: Vec<u8>,
        account_offset: usize,
        range: Range<usize>,
    },
    Prost {
        pubkey: Pubkey,
        owner: Pubkey,
        account: SubscribeUpdateAccountInfo,
        slot: Slot,
        is_startup: bool,
        bank_id: Option<u64>,
        created_at: Timestamp,
        size: usize,
    },
}

impl MessageAccount {
    pub const fn encoding(&self) -> MessageParserEncoding {
        match self {
            Self::Limited { .. } => MessageParserEncoding::Limited,
            Self::Prost { .. } => MessageParserEncoding::Prost,
        }
    }

    pub const fn slot(&self) -> Slot {
        match self {
            Self::Limited { slot, .. } => *slot,
            Self::Prost { slot, .. } => *slot,
        }
    }

    pub const fn created_at(&self) -> MessageBlockCreatedAt {
        match self {
            Self::Limited { created_at, .. } => MessageBlockCreatedAt::Limited(*created_at),
            Self::Prost { created_at, .. } => MessageBlockCreatedAt::Prost(*created_at),
        }
    }

    pub const fn size(&self) -> usize {
        match self {
            Self::Limited { buffer, .. } => buffer.len() + PUBKEY_BYTES * 2 + 86,
            Self::Prost { size, .. } => *size,
        }
    }

    pub const fn pubkey(&self) -> &Pubkey {
        match self {
            Self::Limited { pubkey, .. } => pubkey,
            Self::Prost { pubkey, .. } => pubkey,
        }
    }

    pub fn write_version(&self) -> u64 {
        match self {
            Self::Limited {
                write_version,
                buffer,
                ..
            } => {
                let mut buffer = &buffer.as_slice()[*write_version..];
                decode_varint(&mut buffer).expect("already verified")
            }
            Self::Prost { account, .. } => account.write_version,
        }
    }

    pub fn txn_signature(&self) -> Option<&[u8]> {
        match self {
            MessageAccount::Limited {
                txn_signature_offset,
                buffer,
                ..
            } => txn_signature_offset.map(|offset| &buffer.as_slice()[offset..offset + 64]),
            MessageAccount::Prost { account, .. } => account.txn_signature.as_deref(),
        }
    }

    pub const fn nonempty_txn_signature(&self) -> bool {
        match self {
            Self::Limited {
                txn_signature_offset,
                ..
            } => txn_signature_offset.is_some(),
            Self::Prost { account, .. } => account.txn_signature.is_some(),
        }
    }

    pub fn update_write_version(&mut self, write_version: u64) {
        match self {
            Self::Limited {
                buffer,
                range,
                account_offset,
                write_version: write_version_current,
                data,
                txn_signature_offset,
                ..
            } => {
                // calculate current and new len of write_version
                let mut buf = &mut &buffer.as_slice()[*write_version_current..];
                let start = buf.remaining();
                decode_varint(&mut buf).expect("already verified");
                let wv_size_current = start - buf.remaining();
                let wv_size_new = encoded_len_varint(write_version);

                // calculate current and new len of account msg
                let mut buf = &mut &buffer.as_slice()[*account_offset..];
                let start = buf.remaining();
                let msg_size = decode_varint(&mut buf).expect("already verified");
                let msg_size_current = start - buf.remaining();
                let msg_size = msg_size + wv_size_new as u64 - wv_size_current as u64;
                let msg_size_new = encoded_len_varint(msg_size);

                // resize if required
                let new_end =
                    range.end + msg_size_new - msg_size_current + wv_size_new - wv_size_current;
                if new_end > buffer.len() {
                    buffer.resize(new_end, 0);
                }

                // copy data before write_version
                unsafe {
                    let end_current = *account_offset + msg_size_current;
                    let end_new = *account_offset + msg_size_new;
                    std::ptr::copy(
                        buffer.as_ptr().add(end_current),
                        buffer.as_mut_ptr().add(end_new),
                        *write_version_current - end_current,
                    );
                }

                // copy data after write_version
                let write_version_new = *write_version_current + msg_size_new - msg_size_current;
                unsafe {
                    let end_current = *write_version_current + wv_size_current;
                    let end_new = write_version_new + wv_size_new;
                    std::ptr::copy(
                        buffer.as_ptr().add(end_current),
                        buffer.as_mut_ptr().add(end_new),
                        range.end - end_current,
                    );
                }

                // save new message size and write_version
                encode_varint(msg_size, &mut &mut buffer.as_mut_slice()[*account_offset..]);
                encode_varint(
                    write_version,
                    &mut &mut buffer.as_mut_slice()[write_version_new..],
                );

                // update offsets
                range.end = new_end;
                // update msg_size anyway
                data.start = data.start + msg_size_new - msg_size_current;
                data.end = data.end + msg_size_new - msg_size_current;
                if data.start > write_version_new {
                    data.start = data.start + wv_size_new - wv_size_current;
                    data.end = data.end + wv_size_new - wv_size_current;
                }
                if let Some(txn_signature_offset) = txn_signature_offset {
                    *txn_signature_offset = *txn_signature_offset + msg_size_new - msg_size_current;
                    if *txn_signature_offset > write_version_new {
                        *txn_signature_offset =
                            *txn_signature_offset + wv_size_new - wv_size_current;
                    }
                }
                *write_version_current = write_version_new;
            }
            Self::Prost { account, size, .. } => {
                *size = *size + encoded_len_varint(write_version)
                    - encoded_len_varint(account.write_version);
                account.write_version = write_version;
            }
        }
    }
}

impl ReadableAccount for MessageAccount {
    fn lamports(&self) -> u64 {
        match self {
            Self::Limited { lamports, .. } => *lamports,
            Self::Prost { account, .. } => account.lamports,
        }
    }

    fn data(&self) -> &[u8] {
        match self {
            Self::Limited { data, buffer, .. } => &buffer.as_slice()[data.start..data.end],
            Self::Prost { account, .. } => &account.data,
        }
    }

    fn owner(&self) -> &Pubkey {
        match self {
            Self::Limited { owner, .. } => owner,
            Self::Prost { owner, .. } => owner,
        }
    }

    fn executable(&self) -> bool {
        match self {
            Self::Limited { executable, .. } => *executable,
            Self::Prost { account, .. } => account.executable,
        }
    }

    fn rent_epoch(&self) -> Epoch {
        match self {
            Self::Limited { rent_epoch, .. } => *rent_epoch,
            Self::Prost { account, .. } => account.rent_epoch,
        }
    }
}

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone)]
pub enum MessageTransaction {
    Limited {
        signature_offset: Option<usize>,
        error: Option<TransactionError>,
        account_keys: HashSet<Pubkey>,
        is_vote: bool,
        index: u64,
        transaction_range: Range<usize>,
        transaction: OnceLock<Option<SubscribeUpdateTransactionInfo>>,
        slot: Slot,
        created_at: Timestamp,
        buffer: Vec<u8>,
        range: Range<usize>,
    },
    Prost {
        error: Option<TransactionError>,
        account_keys: HashSet<Pubkey>,
        transaction: SubscribeUpdateTransactionInfo,
        slot: Slot,
        bank_id: u64,
        created_at: Timestamp,
        size: usize,
    },
}

impl MessageTransaction {
    pub const fn encoding(&self) -> MessageParserEncoding {
        match self {
            Self::Limited { .. } => MessageParserEncoding::Limited,
            Self::Prost { .. } => MessageParserEncoding::Prost,
        }
    }

    pub const fn slot(&self) -> Slot {
        match self {
            Self::Limited { slot, .. } => *slot,
            Self::Prost { slot, .. } => *slot,
        }
    }

    pub const fn created_at(&self) -> MessageBlockCreatedAt {
        match self {
            Self::Limited { created_at, .. } => MessageBlockCreatedAt::Limited(*created_at),
            Self::Prost { created_at, .. } => MessageBlockCreatedAt::Prost(*created_at),
        }
    }

    pub fn size(&self) -> usize {
        match self {
            Self::Limited {
                account_keys,
                buffer,
                ..
            } => buffer.len() * 2 + account_keys.capacity() * PUBKEY_BYTES,
            Self::Prost { size, .. } => *size,
        }
    }

    pub fn gen_account_keys_prost(
        transaction: &SubscribeUpdateTransactionInfo,
        meta: &TransactionStatusMeta,
    ) -> Result<HashSet<Pubkey>, MessageParseError> {
        let mut account_keys = HashSet::new();

        // static account keys
        if let Some(pubkeys) = transaction
            .transaction
            .as_ref()
            .ok_or(MessageParseError::FieldNotDefined("transaction"))?
            .message
            .as_ref()
            .map(|msg| msg.account_keys.as_slice())
        {
            for pubkey in pubkeys {
                account_keys.insert(
                    Pubkey::try_from(pubkey.as_slice())
                        .map_err(|_| MessageParseError::InvalidPubkey)?,
                );
            }
        }
        // dynamic account keys
        for pubkey in meta.loaded_writable_addresses.iter() {
            account_keys.insert(
                Pubkey::try_from(pubkey.as_slice())
                    .map_err(|_| MessageParseError::InvalidPubkey)?,
            );
        }
        for pubkey in meta.loaded_readonly_addresses.iter() {
            account_keys.insert(
                Pubkey::try_from(pubkey.as_slice())
                    .map_err(|_| MessageParseError::InvalidPubkey)?,
            );
        }

        Ok(account_keys)
    }

    pub fn signature(&self) -> Signature {
        Signature::from(
            <[u8; SIGNATURE_BYTES]>::try_from(self.signature_ref())
                .expect("signature must be 64 bytes"),
        )
    }

    /// Like [`Self::signature`], but returns `None` instead of panicking when the
    /// signature is not of signature length.
    ///
    /// The prost parser does not check this field, so its length comes straight
    /// from the wire and an upstream can present any of them, including none at
    /// all. Callers on the message path must use this rather than `signature`.
    pub fn signature_checked(&self) -> Option<Signature> {
        // Reads the field itself rather than going through `signature_ref`,
        // which panics for a limited message with no signature offset. The
        // limited decoder rejects a signature of the wrong length but never
        // requires the field to be there at all, unlike `transaction` beside
        // it, and proto3 omits an empty one -- so absent reaches here.
        let bytes = match self {
            Self::Limited {
                signature_offset,
                buffer,
                ..
            } => {
                let offset = (*signature_offset)?;
                buffer.get(offset..offset + SIGNATURE_BYTES)?
            }
            Self::Prost { transaction, .. } => transaction.signature.as_slice(),
        };
        <[u8; SIGNATURE_BYTES]>::try_from(bytes)
            .ok()
            .map(Signature::from)
    }

    pub fn signature_ref(&self) -> &[u8] {
        match self {
            Self::Limited {
                signature_offset,
                buffer,
                ..
            } => match signature_offset {
                Some(offset) => &buffer[*offset..*offset + SIGNATURE_BYTES],
                // Empty, not a panic. The limited decoder rejects a signature of
                // the wrong length but never requires the field to be there,
                // unlike `transaction` beside it, and proto3 omits an empty one,
                // so a transaction with no signature parses and reaches every
                // caller of this: the id hasher on the ingest path, the
                // subscription filters, and the encoders. None of them needs to
                // end the process over it -- empty bytes match no filter, and
                // they are what the source sent.
                None => &[],
            },
            Self::Prost { transaction, .. } => &transaction.signature,
        }
    }

    pub const fn vote(&self) -> bool {
        match self {
            Self::Limited { is_vote, .. } => *is_vote,
            Self::Prost { transaction, .. } => transaction.is_vote,
        }
    }

    pub const fn index(&self) -> u64 {
        match self {
            Self::Limited { index, .. } => *index,
            Self::Prost { transaction, .. } => transaction.index,
        }
    }

    pub const fn failed(&self) -> bool {
        match self {
            Self::Limited { error, .. } => error.is_some(),
            Self::Prost { error, .. } => error.is_some(),
        }
    }

    pub const fn error(&self) -> &Option<TransactionError> {
        match self {
            Self::Limited { error, .. } => error,
            Self::Prost { error, .. } => error,
        }
    }

    fn transaction(&self) -> Result<&SubscribeUpdateTransactionInfo, &'static str> {
        match self {
            Self::Limited {
                transaction,
                transaction_range,
                buffer,
                ..
            } => transaction
                .get_or_init(|| {
                    SubscribeUpdateTransactionInfo::decode(
                        &buffer.as_slice()[transaction_range.clone()],
                    )
                    .ok()
                })
                .as_ref()
                .ok_or("FailedToDecode"),
            Self::Prost { transaction, .. } => Ok(transaction),
        }
    }

    pub fn transaction_meta(&self) -> Result<&TransactionStatusMeta, &'static str> {
        self.transaction()
            .and_then(|tx| tx.meta.as_ref().ok_or("FieldNotDefined"))
    }

    pub fn as_versioned_transaction_with_status_meta(
        &self,
    ) -> Result<VersionedTransactionWithStatusMeta, &'static str> {
        match convert_from::create_tx_with_meta(self.transaction()?.clone())? {
            TransactionWithStatusMeta::Complete(tx) => Ok(tx),
            TransactionWithStatusMeta::MissingMetadata(_) => Err("FieldNotDefined"),
        }
    }

    pub const fn account_keys(&self) -> &HashSet<Pubkey> {
        match self {
            Self::Limited { account_keys, .. } => account_keys,
            Self::Prost { account_keys, .. } => account_keys,
        }
    }
}

#[derive(Debug, Clone)]
pub enum MessageEntry {
    Limited {
        slot: Slot,
        index: u64,
        executed_transaction_count: u64,
        created_at: Timestamp,
        buffer: Vec<u8>,
        range: Range<usize>,
    },
    Prost {
        entry: SubscribeUpdateEntry,
        created_at: Timestamp,
        size: usize,
    },
}

impl MessageEntry {
    pub const fn encoding(&self) -> MessageParserEncoding {
        match self {
            Self::Limited { .. } => MessageParserEncoding::Limited,
            Self::Prost { .. } => MessageParserEncoding::Prost,
        }
    }

    pub const fn slot(&self) -> Slot {
        match self {
            Self::Limited { slot, .. } => *slot,
            Self::Prost { entry, .. } => entry.slot,
        }
    }

    pub const fn created_at(&self) -> MessageBlockCreatedAt {
        match self {
            Self::Limited { created_at, .. } => MessageBlockCreatedAt::Limited(*created_at),
            Self::Prost { created_at, .. } => MessageBlockCreatedAt::Prost(*created_at),
        }
    }

    pub const fn size(&self) -> usize {
        match self {
            Self::Limited { buffer, .. } => buffer.len() + 52,
            Self::Prost { size, .. } => *size,
        }
    }

    pub const fn index(&self) -> u64 {
        match self {
            Self::Limited { index, .. } => *index,
            Self::Prost { entry, .. } => entry.index,
        }
    }

    pub const fn executed_transaction_count(&self) -> u64 {
        match self {
            Self::Limited {
                executed_transaction_count,
                ..
            } => *executed_transaction_count,
            Self::Prost { entry, .. } => entry.executed_transaction_count,
        }
    }
}

#[derive(Debug, Clone)]
pub enum MessageBlockMeta {
    Limited {
        block_meta: SubscribeUpdateBlockMeta,
        block_height: Slot,
        created_at: Timestamp,
        buffer: Vec<u8>,
        range: Range<usize>,
    },
    Prost {
        block_meta: SubscribeUpdateBlockMeta,
        block_height: Slot,
        created_at: Timestamp,
        size: usize,
    },
}

impl MessageBlockMeta {
    pub const fn encoding(&self) -> MessageParserEncoding {
        match self {
            Self::Limited { .. } => MessageParserEncoding::Limited,
            Self::Prost { .. } => MessageParserEncoding::Prost,
        }
    }

    pub const fn slot(&self) -> Slot {
        match self {
            Self::Limited { block_meta, .. } => block_meta.slot,
            Self::Prost { block_meta, .. } => block_meta.slot,
        }
    }

    pub const fn created_at(&self) -> MessageBlockCreatedAt {
        match self {
            Self::Limited { created_at, .. } => MessageBlockCreatedAt::Limited(*created_at),
            Self::Prost { created_at, .. } => MessageBlockCreatedAt::Prost(*created_at),
        }
    }

    pub const fn size(&self) -> usize {
        match self {
            Self::Limited { buffer, .. } => buffer.len() * 2,
            Self::Prost { size, .. } => *size,
        }
    }

    // clippy bug?
    #[allow(clippy::missing_const_for_fn)]
    pub fn blockhash(&self) -> &str {
        match self {
            Self::Limited { block_meta, .. } => &block_meta.blockhash,
            Self::Prost { block_meta, .. } => &block_meta.blockhash,
        }
    }

    pub const fn block_height(&self) -> Slot {
        match self {
            Self::Limited { block_height, .. } => *block_height,
            Self::Prost { block_height, .. } => *block_height,
        }
    }

    pub const fn executed_transaction_count(&self) -> u64 {
        match self {
            Self::Limited { block_meta, .. } => block_meta.executed_transaction_count,
            Self::Prost { block_meta, .. } => block_meta.executed_transaction_count,
        }
    }

    pub const fn entries_count(&self) -> u64 {
        match self {
            Self::Limited { block_meta, .. } => block_meta.entries_count,
            Self::Prost { block_meta, .. } => block_meta.entries_count,
        }
    }
}

#[derive(Debug, Clone)]
pub struct MessageBlock {
    pub accounts: Vec<Arc<MessageAccount>>,
    pub transactions: Vec<Arc<MessageTransaction>>,
    pub entries: Vec<Arc<MessageEntry>>,
    pub block_meta: Arc<MessageBlockMeta>,
    pub created_at: MessageBlockCreatedAt,
}

impl MessageBlock {
    pub const fn encoding(&self) -> MessageParserEncoding {
        self.created_at.encoding()
    }

    pub fn slot(&self) -> Slot {
        self.block_meta.as_ref().slot()
    }

    pub const fn created_at(&self) -> MessageBlockCreatedAt {
        self.created_at
    }

    pub fn size(&self) -> usize {
        self.accounts
            .iter()
            .map(|m| m.size())
            .chain(self.transactions.iter().map(|m| m.size()))
            .chain(self.entries.iter().map(|m| m.size()))
            .sum::<usize>()
            + self.block_meta.size()
    }

    pub fn as_confirmed_block(&self) -> Result<ConfirmedBlock, &'static str> {
        Ok(match self.block_meta.as_ref() {
            MessageBlockMeta::Limited { block_meta, .. } => ConfirmedBlock {
                previous_blockhash: block_meta.parent_blockhash.clone(),
                blockhash: block_meta.blockhash.clone(),
                parent_slot: block_meta.parent_slot,
                transactions: self
                    .transactions
                    .iter()
                    .map(|tx| {
                        tx.as_versioned_transaction_with_status_meta()
                            .map(TransactionWithStatusMeta::Complete)
                    })
                    .collect::<Result<Vec<_>, _>>()?,
                rewards: block_meta
                    .rewards
                    .as_ref()
                    .map(|r| {
                        r.rewards
                            .iter()
                            .cloned()
                            .map(convert_from::create_reward)
                            .collect::<Result<Vec<_>, _>>()
                    })
                    .transpose()?
                    .unwrap_or_default(),
                num_partitions: block_meta
                    .rewards
                    .as_ref()
                    .and_then(|r| r.num_partitions)
                    .map(|np| np.num_partitions),
                block_time: block_meta.block_time.map(|bt| bt.timestamp),
                block_height: block_meta.block_height.map(|bh| bh.block_height),
            },
            MessageBlockMeta::Prost { block_meta, .. } => ConfirmedBlock {
                previous_blockhash: block_meta.parent_blockhash.clone(),
                blockhash: block_meta.blockhash.clone(),
                parent_slot: block_meta.parent_slot,
                transactions: self
                    .transactions
                    .iter()
                    .map(|tx| {
                        tx.as_versioned_transaction_with_status_meta()
                            .map(TransactionWithStatusMeta::Complete)
                    })
                    .collect::<Result<Vec<_>, _>>()?,
                rewards: block_meta
                    .rewards
                    .as_ref()
                    .map(|r| {
                        r.rewards
                            .iter()
                            .cloned()
                            .map(convert_from::create_reward)
                            .collect::<Result<Vec<_>, _>>()
                    })
                    .transpose()?
                    .unwrap_or_default(),
                num_partitions: block_meta
                    .rewards
                    .as_ref()
                    .and_then(|r| r.num_partitions)
                    .map(|np| np.num_partitions),
                block_time: block_meta.block_time.map(|bt| bt.timestamp),
                block_height: block_meta.block_height.map(|bh| bh.block_height),
            },
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageBlockCreatedAt {
    Limited(Timestamp),
    Prost(Timestamp),
}

impl From<MessageBlockCreatedAt> for Timestamp {
    fn from(value: MessageBlockCreatedAt) -> Self {
        match value {
            MessageBlockCreatedAt::Limited(timestamp) => timestamp,
            MessageBlockCreatedAt::Prost(timestamp) => timestamp,
        }
    }
}

impl MessageBlockCreatedAt {
    pub const fn encoding(&self) -> MessageParserEncoding {
        match self {
            Self::Limited(_) => MessageParserEncoding::Limited,
            Self::Prost(_) => MessageParserEncoding::Prost,
        }
    }

    pub const fn as_millis(&self) -> u64 {
        match self {
            Self::Limited(ts) => ts.seconds as u64 * 1_000 + (ts.nanos / 1_000_000) as u64,
            Self::Prost(ts) => ts.seconds as u64 * 1_000 + (ts.nanos / 1_000_000) as u64,
        }
    }
}

#[cfg(test)]
mod tests {
    use {
        super::{
            Message, MessageAccount, MessageParserEncoding, MessageRef, MessageTransaction,
            SIGNATURE_BYTES, Signature,
        },
        crate::{
            config::{ConfigFilter, ConfigFilterAccounts, ConfigFilterAccountsDataSlice},
            filter::Filter,
        },
        maplit::hashmap,
        prost::Message as _,
        prost_types::Timestamp,
        richat_proto::geyser::{
            SubscribeUpdate, SubscribeUpdateAccount, SubscribeUpdateAccountInfo,
            subscribe_update::UpdateOneof,
        },
        solana_account::ReadableAccount,
        solana_commitment_config::CommitmentLevel,
    };

    static MESSAGE: &str = "0a0012af010aa6010a2088f1ffa3a2dfe617bdc4e3573251a322e3fcae81e5a457390e64751c00a465e210e0d54a1a2006aa09548b50476ad462f91f89a3015033264fc9abd5270020a9d142334742fb28ffffffffffffffffff013208c921f474e044612838e3e1acc2b53042405bd620fab28d3c0b78b3ead9f04d1c4d6dffeac4ffa7c679a6570b0226557c10b4c4016d937e06044b4e49d9d7916524d5dfa26297c5f638c3d11f846410bc0510e5ddaca2015a0c08e1c79ec10610ebef838601";

    // `signature_checked` is what the ingest path uses to key the dedup map, so
    // it has to answer for every message that parses, not panic on some of them.
    // The limited decoder rejects a signature of the wrong length but never
    // requires the field to be present, and proto3 omits an empty one, so a
    // transaction with no signature at all reaches here with no offset. Reading
    // it through `signature_ref` panicked, which ends the whole process.
    #[test]
    fn signature_checked_answers_for_a_limited_message_without_one() {
        fn limited(signature_offset: Option<usize>, buffer: Vec<u8>) -> MessageTransaction {
            MessageTransaction::Limited {
                signature_offset,
                error: None,
                account_keys: Default::default(),
                is_vote: false,
                index: 0,
                transaction_range: 0..0,
                transaction: Default::default(),
                slot: 1,
                created_at: Default::default(),
                buffer,
                range: 0..0,
            }
        }

        assert_eq!(
            limited(None, vec![]).signature_checked(),
            None,
            "no signature offset must answer absent, not panic"
        );

        // An offset the buffer cannot satisfy is the same answer, not a slice
        // out of bounds.
        assert_eq!(
            limited(Some(1), vec![7; SIGNATURE_BYTES]).signature_checked(),
            None,
            "an offset past the end of the buffer must answer absent"
        );

        assert_eq!(
            limited(Some(0), vec![7; SIGNATURE_BYTES]).signature_checked(),
            Some(Signature::from([7; SIGNATURE_BYTES])),
            "a well formed signature must still be read"
        );

        // The raw accessor has to be total too: the id hasher on the ingest path
        // and the subscription filters all read through it, and any one of them
        // panicking ends the process just as surely as the dedup key did.
        assert_eq!(
            limited(None, vec![]).signature_ref(),
            &[] as &[u8],
            "no signature offset must read as empty, not panic"
        );
        assert_eq!(
            limited(Some(0), vec![7; SIGNATURE_BYTES]).signature_ref(),
            &[7; SIGNATURE_BYTES],
            "a well formed signature must still be read"
        );
    }

    fn parse(data: Vec<u8>, parser: MessageParserEncoding) -> MessageAccount {
        if let Message::Account(msg) = Message::parse(data.into(), parser).expect("valid message") {
            assert!(
                match parser {
                    MessageParserEncoding::Prost => matches!(msg, MessageAccount::Prost { .. }),
                    MessageParserEncoding::Limited => matches!(msg, MessageAccount::Limited { .. }),
                },
                "unexpected msg encoding"
            );

            msg
        } else {
            panic!("expected account message");
        }
    }

    fn encode(msg: &MessageAccount, data_slice: Option<(u64, u64)>) -> Vec<u8> {
        let filter = Filter::new(&ConfigFilter {
            accounts: hashmap! { "".to_owned() => ConfigFilterAccounts::default() },
            accounts_data_slice: data_slice
                .map(|(offset, length)| vec![ConfigFilterAccountsDataSlice { offset, length }])
                .unwrap_or_default(),
            ..Default::default()
        });

        let message = Message::Account(msg.clone());
        let message_ref: MessageRef = (&message).into();

        let updates = filter.get_updates_ref(message_ref, CommitmentLevel::Processed);
        assert_eq!(updates.len(), 1, "unexpected number of updates");
        updates[0].encode_to_vec()
    }

    #[test]
    fn test_limited() {
        let mut msg = parse(
            const_hex::decode(MESSAGE).expect("valid hex"),
            MessageParserEncoding::Limited,
        );
        assert_eq!(msg.write_version(), 1663633666275, "valid write version");

        msg.update_write_version(1);
        assert_eq!(msg.write_version(), 1, "dec valid write version");
        let mut msg2 = parse(encode(&msg, None), MessageParserEncoding::Limited);
        if let (
            MessageAccount::Limited { buffer, .. },
            MessageAccount::Limited {
                buffer: buffer2, ..
            },
        ) = (&msg, &mut msg2)
        {
            *buffer2 = buffer.clone(); // ignore buffer
        }
        assert_eq!(msg, msg2, "write version update failed");
        // check with data slice
        let mut msg2 = parse(encode(&msg, Some((1, 3))), MessageParserEncoding::Limited);
        assert_eq!(msg.write_version(), msg2.write_version());
        assert_eq!(&msg.data()[1..4], msg2.data());
        if let (
            MessageAccount::Limited {
                buffer,
                txn_signature_offset,
                write_version,
                data,
                range,
                ..
            },
            MessageAccount::Limited {
                buffer: buffer2,
                txn_signature_offset: txn_signature_offset2,
                write_version: write_version2,
                data: data2,
                range: range2,
                ..
            },
        ) = (&msg, &mut msg2)
        {
            let txn_offset = txn_signature_offset.unwrap();
            let txn_offset2 = txn_signature_offset2.unwrap();
            assert_eq!(
                &buffer[txn_offset..txn_offset + 64],
                &buffer2[txn_offset2..txn_offset2 + 64]
            );
            *buffer2 = buffer.clone(); // ignore buffer
            *txn_signature_offset2 = *txn_signature_offset;
            *write_version2 = *write_version;
            *data2 = data.clone();
            *range2 = range.clone();
        }
        assert_eq!(msg, msg2, "write version update failed");

        msg.update_write_version(u64::MAX);
        assert_eq!(msg.write_version(), u64::MAX, "inc valid write version");
        let mut msg2 = parse(encode(&msg, None), MessageParserEncoding::Limited);
        if let (
            MessageAccount::Limited { buffer, .. },
            MessageAccount::Limited {
                buffer: buffer2, ..
            },
        ) = (&msg, &mut msg2)
        {
            *buffer2 = buffer.clone(); // ignore buffer
        }
        assert_eq!(msg, msg2, "write version update failed");
        // check with data slice
        let mut msg2 = parse(encode(&msg, Some((1, 3))), MessageParserEncoding::Limited);
        assert_eq!(msg.write_version(), msg2.write_version());
        assert_eq!(&msg.data()[1..4], msg2.data());
        if let (
            MessageAccount::Limited {
                buffer,
                txn_signature_offset,
                write_version,
                data,
                range,
                ..
            },
            MessageAccount::Limited {
                buffer: buffer2,
                txn_signature_offset: txn_signature_offset2,
                write_version: write_version2,
                data: data2,
                range: range2,
                ..
            },
        ) = (&msg, &mut msg2)
        {
            let txn_offset = txn_signature_offset.unwrap();
            let txn_offset2 = txn_signature_offset2.unwrap();
            assert_eq!(
                &buffer[txn_offset..txn_offset + 64],
                &buffer2[txn_offset2..txn_offset2 + 64]
            );
            *buffer2 = buffer.clone(); // ignore buffer
            *txn_signature_offset2 = *txn_signature_offset;
            *write_version2 = *write_version;
            *data2 = data.clone();
            *range2 = range.clone();
        }
        assert_eq!(msg, msg2, "write version update failed");
    }

    #[test]
    fn test_prost() {
        let mut msg = parse(
            const_hex::decode(MESSAGE).expect("valid hex"),
            MessageParserEncoding::Prost,
        );
        assert_eq!(msg.write_version(), 1663633666275, "valid write version");

        msg.update_write_version(1);
        assert_eq!(msg.write_version(), 1, "dec valid write version");
        let msg2 = parse(encode(&msg, None), MessageParserEncoding::Prost);
        assert_eq!(msg, msg2, "write version update failed");

        msg.update_write_version(u64::MAX);
        assert_eq!(msg.write_version(), u64::MAX, "inc valid write version");
        let msg2 = parse(encode(&msg, None), MessageParserEncoding::Prost);
        assert_eq!(msg, msg2, "write version update failed");
    }

    const BANK_ID: u64 = 7_431;
    const TXN_INDEX: u64 = 42;

    /// An account update carrying every field the v18 schema added.
    fn account_update_with_new_fields() -> Vec<u8> {
        SubscribeUpdate {
            filters: vec![],
            created_at: Some(Timestamp {
                seconds: 1,
                nanos: 0,
            }),
            update_oneof: Some(UpdateOneof::Account(SubscribeUpdateAccount {
                account: Some(SubscribeUpdateAccountInfo {
                    pubkey: vec![1; 32],
                    lamports: 10,
                    owner: vec![2; 32],
                    executable: false,
                    rent_epoch: 0,
                    data: vec![9; 16],
                    write_version: 5,
                    txn_signature: None,
                    txn_index: Some(TXN_INDEX),
                }),
                slot: 100,
                is_startup: false,
                bank_id: Some(BANK_ID),
            })),
        }
        .encode_to_vec()
    }

    fn decode_account(bytes: &[u8]) -> SubscribeUpdateAccount {
        match SubscribeUpdate::decode(bytes)
            .expect("valid update")
            .update_oneof
            .expect("update_oneof")
        {
            UpdateOneof::Account(account) => account,
            other => panic!("expected account update, got {other:?}"),
        }
    }

    /// The `Prost` parser decodes and re-encodes every update, and prost has no
    /// store for unrecognised fields — so any field missing from the compiled
    /// schema is destroyed by the round trip, silently and on both sides. This
    /// is the guard for that whole class: it fails if a field the node sent
    /// does not come back out.
    #[test]
    fn prost_round_trip_keeps_the_v18_fields() {
        let msg = parse(
            account_update_with_new_fields(),
            MessageParserEncoding::Prost,
        );
        let account = decode_account(&encode(&msg, None));

        assert_eq!(account.bank_id, Some(BANK_ID), "bank_id must survive");
        assert_eq!(
            account.account.expect("account").txn_index,
            Some(TXN_INDEX),
            "txn_index must survive"
        );
    }

    /// The `Limited` parser re-emits the original bytes when no data slice is
    /// configured, so it preserves these fields without knowing they exist.
    #[test]
    fn limited_round_trip_keeps_the_v18_fields() {
        let msg = parse(
            account_update_with_new_fields(),
            MessageParserEncoding::Limited,
        );
        let account = decode_account(&encode(&msg, None));

        assert_eq!(account.bank_id, Some(BANK_ID), "bank_id must survive");
        assert_eq!(
            account.account.expect("account").txn_index,
            Some(TXN_INDEX),
            "txn_index must survive"
        );
    }

    /// KNOWN GAP, asserted so it cannot widen unnoticed: a data slice forces
    /// the `Limited` path to rebuild the account instead of re-emitting it, and
    /// the hand-written encoder has no field for either value. The same holds
    /// for `TransactionStatus` and the composite `Block`. Production runs the
    /// `Prost` parser, so this is not a live data loss — but it does mean the
    /// two parsers return different bytes for one subscription. When the
    /// encoder learns these fields, this test should start failing; update it
    /// to match `limited_round_trip_keeps_the_v18_fields`.
    #[test]
    fn limited_with_data_slice_still_drops_the_v18_fields() {
        let msg = parse(
            account_update_with_new_fields(),
            MessageParserEncoding::Limited,
        );
        let account = decode_account(&encode(&msg, Some((0, 4))));

        assert_eq!(account.bank_id, None, "known gap: bank_id is rebuilt away");
        assert_eq!(
            account.account.expect("account").txn_index,
            None,
            "known gap: txn_index is rebuilt away"
        );
    }
}
