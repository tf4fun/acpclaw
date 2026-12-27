use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ChannelKind {
    Weixin,
    Qqbot,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ChatType {
    Dm,
    Group,
}

/// A group shares one conversation across senders.
#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ChatKey {
    pub channel: ChannelKind,
    pub chat_type: ChatType,
    pub chat_id: String,
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub struct TurnKey {
    pub agent: String,
    pub chat: ChatKey,
}

#[derive(Clone)]
pub enum ReplyContext {
    Proactive,
    Weixin {
        context_token: Option<String>,
        run_id: Option<uuid::Uuid>,
    },
    Qqbot {
        msg_id: String,
        msg_seq: u32,
    },
}

/// Deferred until the message has passed admission and reached its turn.
#[derive(Clone)]
pub struct InboundAttachment {
    pub filename: String,
    pub content_type: Option<String>,
    pub client: reqwest::Client,
    pub url: reqwest::Url,
    pub aes_key: Option<[u8; 16]>,
}

pub struct InboundMessage {
    /// Untrusted context for the agent. Never used for command dispatch.
    pub quote: Option<String>,
    pub attachments: Vec<InboundAttachment>,
    pub chat: ChatKey,
    pub peer_id: String,
    pub msg_id: String,
    pub text: String,
    pub reply_context: Option<ReplyContext>,
}

/// One chunk, already sequenced by the router.
pub struct OutboundMessage {
    pub chat: ChatKey,
    pub text: String,
    pub reply_context: ReplyContext,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SlashCommand {
    Help,
    Whoami,
    Queue(String),
    Verbose(String),
    Usage(&'static str),
    Model(Option<String>),
    Resume(Option<usize>),
    Jobs,
    Full,
    New,
    Stop,
    Status,
}
