mod qrcode_helper;
pub use qrcode_helper::{qrcode_to_unicode,qrcode_to_base64};
use anyhow::{self, Context, Result};
use serde::{Deserialize, Serialize};
use std::{fs, path::Path, sync::Arc};
use tokio::{
    runtime::Handle,
    sync::{Mutex, RwLock, mpsc},
};
use wacore::{download::MediaType, proto_helpers::MessageExt};
use wacore_binary::jid::Jid;
use waproto::whatsapp as wa;
use whatsapp_rust::{
    Client,
    bot::{Bot, MessageContext},
    store::SqliteStore,
    types::events::Event,
};
use whatsapp_rust_tokio_transport::TokioWebSocketTransportFactory;
use whatsapp_rust_ureq_http_client::UreqHttpClient;

// Message types to queue
#[derive(Clone, Debug)]
pub enum PendingMessage {
    Text {
        jid: Jid,
        text: String,
    },
    Image {
        jid: Jid,
        data: Vec<u8>,
        mime_type: String,
        caption: Option<String>,
    },
}

pub struct WhatsAppClient {
    client: Arc<RwLock<Option<Arc<Client>>>>,
    event_callback: Arc<RwLock<Option<Arc<dyn Fn(WhatsappEvent) + Send + Sync>>>>,
    runtime_handle: Option<tokio::runtime::Handle>,
    message_tx: mpsc::UnboundedSender<PendingMessage>, // Add this
}

impl Clone for WhatsAppClient {
    fn clone(&self) -> Self {
        WhatsAppClient {
            client: self.client.clone(),
            event_callback: self.event_callback.clone(),
            runtime_handle: self.runtime_handle.clone(),
            message_tx: self.message_tx.clone(),
        }
    }
}

impl WhatsAppClient {
    fn get_path(parent: &str, path_for: PathFor) -> String {
        let ew = match path_for {
            PathFor::Log => "log.json",
            PathFor::Database => "wa.db",
        };
        Path::new(parent).join(ew).to_string_lossy().to_string()
    }

    pub fn to_jid(phone: &str, is_group: bool) -> Jid {
        if is_group {
            Jid {
                user: phone.to_string(),
                server: "g.us".to_string(),
                ..Default::default()
            }
        } else {
            Jid {
                user: phone.to_string(),
                server: "s.whatsapp.net".to_string(),
                ..Default::default()
            }
        }
    }

    fn read_log(parent: &str) {
        let p = Path::new(&parent);
        if p.is_file() {
            panic!("Path must be dir, not file");
        }
        if !p.exists() {
            if let Err(err) = std::fs::create_dir_all(p) {
                panic!("Error creating dir {}", err);
            }
        }
        if let Ok(str) = fs::read_to_string(Self::get_path(parent, PathFor::Log)) {
            if let Ok(content) = serde_json::from_str::<ConnectionInfo>(&str) {
                match content.status {
                    ConnectionStatus::LogOut => {
                        _ = fs::remove_file(Self::get_path(parent, PathFor::Database));
                    }
                    _ => {}
                }
            }
        }
    }

    pub fn spawn(parent: &str) -> Result<Self> {
        Self::read_log(parent);
        let db_parent = parent.to_string();
        let (tx, rx) = flume::unbounded();
        let (message_tx, message_rx) = mpsc::unbounded_channel();
        let message_tx_clone = message_tx.clone();

        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("Failed to build tokio runtime");
            let handle = rt.handle().clone();
            rt.block_on(async move {
                match Self::spawn_internal(
                    &db_parent,
                    Some(handle.clone()),
                    message_rx,
                    message_tx_clone.clone(),
                )
                .await
                {
                    Ok(mut bot) => {
                        bot.message_tx = message_tx_clone;
                        let _ = tx.send(Ok(bot));
                        loop {
                            tokio::time::sleep(tokio::time::Duration::from_secs(3600)).await;
                        }
                    }
                    Err(e) => {
                        let _ = tx.send(Err(e));
                    }
                }
            });
            rt.shutdown_timeout(std::time::Duration::from_secs(5));
        });

        rx.recv().context("Failed to receive bot init")?
    }

    pub fn listen<F>(&self, handler: F) -> Result<()>
    where
        F: Fn(WhatsappEvent) + Send + Sync + 'static,
    {
        let handler = Arc::new(handler);
        let handle = self
            .runtime_handle
            .as_ref()
            .context("No tokio runtime available")?;
        handle.block_on(async { *self.event_callback.write().await = Some(handler) });
        Ok(())
    }

    pub fn send_text(&self, jid: Jid, text: &str) -> Result<()> {
        self.message_tx
            .send(PendingMessage::Text {
                jid,
                text: text.to_string(),
            })
            .map_err(|e| anyhow::anyhow!("Failed to queue message: {}", e))
    }

    pub fn send_image(
        &self,
        jid: Jid,
        image_data: Vec<u8>,
        mime_type: &str,
        caption: Option<String>,
    ) -> Result<()> {
        self.message_tx
            .send(PendingMessage::Image {
                jid,
                data: image_data,
                mime_type: mime_type.to_string(),
                caption,
            })
            .map_err(|e| anyhow::anyhow!("Failed to queue image: {}", e))
    }

    fn extract_message(
        msg: &wa::Message,
        info: &wacore::types::message::MessageInfo,
    ) -> Option<MessageOperationType> {
        if let Some(text) = msg.text_content() {
            return Some(MessageOperationType::New(info.id.clone(), text.to_string()));
        } else {
            if let Some(proto_message) = msg.protocol_message.as_ref() {
                if let Some(edited_id) = proto_message.key.as_ref().and_then(|k| k.id.as_ref()) {
                    if let Some(edited_message) = proto_message.edited_message.as_ref() {
                        let conv = edited_message.conversation();
                        return Some(MessageOperationType::Edited(
                            edited_id.clone(),
                            conv.to_string(),
                        ));
                    } else {
                        return Some(MessageOperationType::Deleted(edited_id.clone()));
                    }
                }
            }
        }

        None
    }

    fn write_status(filepath: String, content: String) {
        _ = fs::write(filepath, content);
    }

    async fn spawn_internal(
        parent: &str,
        runtime_handle: Option<Handle>,
        mut message_rx: mpsc::UnboundedReceiver<PendingMessage>,
        message_tx: mpsc::UnboundedSender<PendingMessage>,
    ) -> Result<Self> {
        let backend = Arc::new(
            SqliteStore::new(&Self::get_path(parent, PathFor::Database))
                .await
                .context("Failed to create sqlite")?,
        );
        let transport_factory = TokioWebSocketTransportFactory::new();
        let http_client = UreqHttpClient::new();
        let parent_path = parent.to_string();

        let client_holder = Arc::new(RwLock::new(None));
        let client_holder_clone = client_holder.clone();
        let client_holder_for_message = client_holder.clone();

        let event_callback: Arc<RwLock<Option<Arc<dyn Fn(WhatsappEvent) + Send + Sync>>>> =
            Arc::new(RwLock::new(None));
        let event_callback_clone = event_callback.clone();
        let qr_attempt = Arc::new(Mutex::new(0u32));

        let mut bot = Bot::builder()
            .with_backend(backend)
            .with_os_info(Some("iOS".into()), None)
            .with_transport_factory(transport_factory)
            .with_http_client(http_client)
            .on_event(move |event, _client| {
                let event_callback_clone = event_callback_clone.clone();
                let qr_attempt_clone = qr_attempt.clone();
                let parent_path = parent_path.clone();

                async move {
                    match event {
                        Event::LoggedOut(..) => {
                            let callback_guard = event_callback_clone.read().await;
                            if let Some(callback) = callback_guard.as_ref() {
                                let conn_info = ConnectionInfo {
                                    status: ConnectionStatus::LogOut,
                                    timestamp: std::time::SystemTime::now()
                                        .duration_since(std::time::UNIX_EPOCH)
                                        .unwrap()
                                        .as_secs(),
                                };
                                if let Ok(response) = serde_json::to_string(&conn_info) {
                                    Self::write_status(
                                        Self::get_path(&parent_path, PathFor::Log),
                                        response,
                                    );
                                }
                                callback(WhatsappEvent::Connection(conn_info));
                            }
                        }
                        Event::PairingQrCode { code, .. } => {
                            let mut attempt = qr_attempt_clone.lock().await;
                            *attempt += 1;
                            let current_attempt = *attempt;

                            let callback_guard = event_callback_clone.read().await;
                            if let Some(callback) = callback_guard.as_ref() {
                                let qr_info = QRCodeInfo {
                                    code,
                                    attempt: current_attempt,
                                };
                                callback(WhatsappEvent::QRCode(qr_info));
                            }
                        }
                        Event::Connected(_) => {
                            println!("Bot Connected");
                            let callback_guard = event_callback_clone.read().await;
                            if let Some(callback) = callback_guard.as_ref() {
                                let conn_info = ConnectionInfo {
                                    status: ConnectionStatus::Connected,
                                    timestamp: std::time::SystemTime::now()
                                        .duration_since(std::time::UNIX_EPOCH)
                                        .unwrap()
                                        .as_secs(),
                                };
                                if let Ok(response) = serde_json::to_string(&conn_info) {
                                    Self::write_status(
                                        Self::get_path(&parent_path, PathFor::Log),
                                        response,
                                    );
                                }
                                callback(WhatsappEvent::Connection(conn_info));
                            }
                        }
                        Event::Message(msg, info) => {
                            let ctx = MessageContext {
                                message: msg,
                                info,
                                client: _client,
                            };

                            if let Some(ops) =
                                WhatsAppClient::extract_message(&ctx.message, &ctx.info)
                            {
                                let mut _message = String::new();
                                let mut _id = String::new();
                                let mut msg_type = MsgType::New;

                                match ops {
                                    MessageOperationType::New(id, msg) => {
                                        _id = id;
                                        _message = msg;
                                    }
                                    MessageOperationType::Edited(id, msg) => {
                                        _id = id;
                                        _message = msg;
                                        msg_type = MsgType::Edited;
                                    }
                                    MessageOperationType::Deleted(id) => {
                                        _id = id;
                                        msg_type = MsgType::Deleted;
                                    }
                                }

                                let callback_guard = event_callback_clone.read().await;
                                if let Some(callback) = callback_guard.as_ref() {
                                    let msg_info = MessageInfo {
                                        message_type: msg_type,
                                        sender: ctx.info.source.chat.user,
                                        message: _message,
                                        message_id: _id,
                                        timestamp: ctx.info.timestamp.to_string(),
                                        is_group: ctx.info.source.is_group,
                                        is_from_me: ctx.info.source.is_from_me,
                                    };
                                    callback(WhatsappEvent::Message(msg_info));
                                }
                            }
                        }
                        _ => {}
                    }
                }
            })
            .build()
            .await
            .context("Failed to build bot")?;

        let client = bot.client();
        *client_holder_clone.write().await = Some(client);

        // Spawn message handler task
        tokio::spawn(async move {
            if let Ok(handle) = bot.run().await {
                let _ = handle.await;
            }
        });

        tokio::spawn(async move {
            while let Some(msg) = message_rx.recv().await {
                match msg {
                    PendingMessage::Text { jid, text } => {
                        let client = {
                            let guard = client_holder_for_message.read().await;
                            guard.as_ref().map(|c| c.clone())
                        };

                        if let Some(client) = client {
                            let message = wa::Message {
                                conversation: Some(text.into()),
                                ..Default::default()
                            };
                            if let Err(e) = client.send_message(jid, message).await {
                                eprintln!("Failed to send text: {}", e);
                            }
                        }
                    }
                    PendingMessage::Image {
                        jid,
                        data,
                        mime_type,
                        caption,
                    } => {
                        let client = {
                            let guard = client_holder_for_message.read().await;
                            guard.as_ref().map(|c| c.clone())
                        };

                        if let Some(client) = client {
                            let media_type = match mime_type.as_str() {
                                "image/jpeg" | "image/png" | "image/gif" | "image/webp" => {
                                    MediaType::Image
                                }
                                "video/mp4" => MediaType::Video,
                                "audio/ogg" | "audio/mpeg" => MediaType::Audio,
                                _ => MediaType::Image,
                            };

                            match client.upload(data, media_type).await {
                                Ok(upload_result) => {
                                    let msg = wa::Message {
                                        image_message: Some(Box::new(wa::message::ImageMessage {
                                            url: Some(upload_result.url),
                                            mimetype: Some(mime_type.into()),
                                            caption: caption.map(|s| s.into()),
                                            file_sha256: Some(upload_result.file_sha256),
                                            file_length: Some(upload_result.file_length),
                                            media_key: Some(upload_result.media_key),
                                            file_enc_sha256: Some(upload_result.file_enc_sha256),
                                            direct_path: Some(upload_result.direct_path),
                                            ..Default::default()
                                        })),
                                        ..Default::default()
                                    };
                                    if let Err(e) = client.send_message(jid, msg).await {
                                        eprintln!("Failed to send image: {}", e);
                                    }
                                }
                                Err(e) => {
                                    eprintln!("Failed to upload image: {}", e);
                                }
                            }
                        }
                    }
                }
            }
        });

        Ok(WhatsAppClient {
            client: client_holder,
            event_callback,
            runtime_handle,
            message_tx,
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum WhatsappEvent {
    Message(MessageInfo),
    Connection(ConnectionInfo),
    QRCode(QRCodeInfo),
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct MessageInfo {
    pub message_type: MsgType,
    pub sender: String,
    pub message: String,
    pub message_id: String,
    pub timestamp: String,
    pub is_group: bool,
    pub is_from_me: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ConnectionInfo {
    pub status: ConnectionStatus,
    pub timestamp: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum ConnectionStatus {
    Connected,
    LogOut,
    Disconnected,
    Reconnecting,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct QRCodeInfo {
    pub code: String,
    pub attempt: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum MsgType {
    New,
    Edited,
    Deleted,
}

#[derive(Debug)]
enum MessageOperationType {
    New(String, String),
    Edited(String, String),
    Deleted(String),
}

enum PathFor {
    Log,
    Database,
}
