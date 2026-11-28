use crate::auto_channel::AutoChannelInstance;
use crate::configure::Config;
use crate::plugins::{UmamiEvent, UmamiHelper, UserEvent};
use crate::socketlib::SocketConn;
use crate::types::EventHelperTrait;
use crate::{DEFAULT_OBSERVER_NICKNAME, OBSERVER_NICKNAME_OVERRIDE};
use anyhow::anyhow;
use log::{error, info, trace, warn};
use std::borrow::Cow;
use std::collections::HashMap;
use std::time::Duration;
use tap::TapOptional;
use tokio::sync::mpsc;

pub enum PrivateMessageRequest {
    // Credit: SpriteOvO
    Message(i64, Cow<'static, str>),
    KeepAlive,
    Terminate,
}

/// Everything the observer knows about a connected client.
#[derive(Clone, Debug)]
pub struct ClientState {
    nickname: String,
    is_server_query: bool,
    unique_identifier: String,
    database_id: Option<i64>,
    country: Option<String>,
    channel_id: i64,
    /// Unix timestamp of the connection, `None` for clients found at startup.
    joined_at: Option<i64>,
}

impl ClientState {
    fn user_event(&self, client_id: i64, timestamp: i64) -> UserEvent {
        UserEvent {
            client_id,
            unique_identifier: self.unique_identifier.clone(),
            database_id: self.database_id,
            nickname: self.nickname.clone(),
            channel_id: self.channel_id,
            country: self.country.clone(),
            timestamp,
        }
    }
}

struct Arguments<'a> {
    ignore_list: &'a [String],
    monitor_channel: &'a AutoChannelInstance,
    whitelist_ip: &'a [String],
    telegram_sender: &'a BindTelegramHelper,
    umami: &'a UmamiHelper,
    current_time: &'a str,
    tracker_controller: &'a (dyn EventHelperTrait + Send + Sync),
    thread_id: &'a str,
}

impl<'a> Arguments<'a> {
    pub fn ignore_list(&self) -> &'a [String] {
        self.ignore_list
    }
    pub fn monitor_channel(&self) -> &'a AutoChannelInstance {
        self.monitor_channel
    }
    pub fn whitelist_ip(&self) -> &'a [String] {
        self.whitelist_ip
    }
    pub fn telegram_sender(&self) -> &'a BindTelegramHelper {
        self.telegram_sender
    }
    pub fn umami(&self) -> &'a UmamiHelper {
        self.umami
    }
    pub fn current_time(&self) -> &'a str {
        self.current_time
    }

    pub fn tracker_controller(&self) -> &'a (dyn EventHelperTrait + Send + Sync) {
        self.tracker_controller
    }
    pub fn thread_id(&self) -> &'a str {
        self.thread_id
    }

    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        ignore_list: &'a [String],
        monitor_channel: &'a AutoChannelInstance,
        whitelist_ip: &'a [String],
        telegram_sender: &'a BindTelegramHelper,
        umami: &'a UmamiHelper,
        current_time: &'a str,
        tracker_controller: &'a (dyn EventHelperTrait + Send + Sync),
        thread_id: &'a str,
    ) -> Self {
        Self {
            ignore_list,
            monitor_channel,
            whitelist_ip,
            telegram_sender,
            umami,
            current_time,
            tracker_controller,
            thread_id,
        }
    }
}

mod processor {
    use super::{Arguments, ClientState};
    use crate::plugins::UmamiEvent;
    use crate::socketlib::SocketConn;
    use crate::types::{
        BanEntry, FromQueryString, NotifyClientEnterView, NotifyClientLeftView,
        NotifyClientMovedView, NotifyTextMessage,
    };
    use anyhow::anyhow;
    use futures_util::FutureExt;
    use log::{error, info, trace, warn};
    use std::collections::HashMap;
    use tap::{Tap, TapOptional};

    type Result = anyhow::Result<()>;
    pub(super) struct Processor;

    impl Processor {
        pub(super) async fn user_enter(
            line: &str,
            argument: &Arguments<'_>,
            client_map: &mut HashMap<i64, ClientState>,
        ) -> Result {
            let view = NotifyClientEnterView::from_query(line)
                .map_err(|e| anyhow!("Got error while deserialize enter view: {e:?}"))?;
            let is_server_query = view.client_unique_identifier().eq("ServerQuery")
                || argument
                    .ignore_list()
                    .iter()
                    .any(|element| element.eq(view.client_unique_identifier()));
            let now = chrono::Local::now().timestamp();
            let state = ClientState {
                nickname: view.client_nickname().to_string(),
                is_server_query,
                unique_identifier: view.client_unique_identifier().to_string(),
                database_id: view.client_database_id(),
                country: Some(view.client_country().to_string())
                    .filter(|country| !country.is_empty()),
                channel_id: view.channel_id(),
                joined_at: Some(now),
            };
            client_map.insert(view.client_id(), state.clone());
            if is_server_query {
                return Ok(());
            }
            argument
                .umami()
                .send(UmamiEvent::Enter(state.user_event(view.client_id(), now)));
            tokio::join!(
                argument
                    .monitor_channel()
                    .send(view.clone().into())
                    .map(|result| {
                        result.map(|sent| {
                            if sent {
                                trace!("[{}] Notify auto channel thread", argument.thread_id())
                            }
                        })
                    }),
                argument
                    .telegram_sender()
                    .send_enter(argument.current_time().to_string(), &view)
                    .map(|result| result.tap_none(|| error!(
                        "[{}] Got error while send data to telegram",
                        argument.thread_id()
                    ))),
                async {
                    #[cfg(feature = "tracker")]
                    argument
                        .tracker_controller()
                        .insert(
                            view.client_id() as i32,
                            Some(view.client_unique_identifier().to_string()),
                            Some(view.client_nickname().to_string()),
                            Some(view.channel_id() as i32),
                        )
                        .await
                        .tap_none(|| {
                            warn!("[{}] Unable send message to tracker", argument.thread_id())
                        })
                }
            )
            .0?;

            Ok(())
        }

        pub(super) async fn user_left(
            line: &str,
            argument: &Arguments<'_>,
            client_map: &mut HashMap<i64, ClientState>,
        ) -> Result {
            let view = NotifyClientLeftView::from_query(line)
                .map_err(|e| anyhow!("Got error while deserialize left view: {e:?}"))?;
            let Some(state) = client_map.get(&view.client_id()).cloned() else {
                warn!(
                    "[{}] Can't find client: {:?}",
                    argument.thread_id(),
                    view.client_id()
                );
                return Ok(());
            };
            if state.is_server_query {
                return Ok(());
            }
            argument
                .telegram_sender()
                .send_left(
                    argument.current_time().to_string(),
                    &view,
                    state.nickname.clone(),
                )
                .await
                .tap_none(|| {
                    error!(
                        "[{}] Got error while send data to telegram",
                        argument.thread_id()
                    )
                });
            argument
                .tracker_controller()
                .insert(
                    view.client_id() as i32,
                    None,
                    Some(state.nickname.clone()),
                    None,
                )
                .await
                .tap_none(|| warn!("[{}] Unable send message to tracker", argument.thread_id()));
            let now = chrono::Local::now().timestamp();
            argument.umami().send(UmamiEvent::Leave {
                user: state.user_event(view.client_id(), now),
                duration: state.joined_at.map(|joined| (now - joined).max(0)),
                reason_id: view.reason_id(),
                reason: view.reason().to_string(),
            });
            client_map.remove(&view.client_id());
            Ok(())
        }

        pub(super) async fn user_move(
            line: &str,
            argument: &Arguments<'_>,
            client_map: &mut HashMap<i64, ClientState>,
        ) -> Result {
            let view = NotifyClientMovedView::from_query(line)
                .map_err(|e| anyhow!("Got error while deserialize moved view: {e:?}"))?;
            if argument.monitor_channel().valid() {
                argument
                    .monitor_channel()
                    .send(view.clone().into())
                    .await
                    .map(|sent| {
                        if sent {
                            trace!("[{}] Notify auto channel thread", argument.thread_id())
                        }
                    })?;
            }
            if let Some(state) = client_map.get_mut(&view.client_id()) {
                let from_channel_id = state.channel_id;
                state.channel_id = view.channel_id();
                if !state.is_server_query && from_channel_id != view.channel_id() {
                    let now = chrono::Local::now().timestamp();
                    argument.umami().send(UmamiEvent::Move {
                        user: state.user_event(view.client_id(), now),
                        from_channel_id,
                    });
                }
            }
            #[cfg(feature = "tracker")]
            argument
                .tracker_controller()
                .insert(
                    view.client_id() as i32,
                    Some(view.invoker_uid().to_string()),
                    Some(view.invoker_name().to_string()),
                    Some(view.channel_id() as i32),
                )
                .await
                .tap_none(|| warn!("[{}] Unable send message to tracker", argument.thread_id()));
            Ok(())
        }

        pub(super) async fn user_text(line: &str, argument: &Arguments<'_>) -> Result {
            let view = NotifyTextMessage::from_query(line)
                .map_err(|e| anyhow!("Got error while deserialize moved view: {e:?}"))?;

            if !view.msg().eq("!reset") {
                return Ok(());
            }
            argument
                .monitor_channel()
                .send_delete(view.invoker_id(), view.invoker_uid().to_string())
                .await
                .tap(|_| {
                    info!(
                        "[{}] Notify auto channel thread reset {}({})",
                        argument.thread_id(),
                        view.invoker_name(),
                        view.invoker_uid()
                    )
                })?;
            Ok(())
        }

        pub(super) async fn ban_list(
            line: &str,
            argument: &Arguments<'_>,
            conn: &mut SocketConn,
        ) -> Result {
            if argument.whitelist_ip().is_empty() {
                return Ok(());
            }
            for entry in line.split('|').map(BanEntry::from_query) {
                let entry = entry?;
                if argument.whitelist_ip().iter().any(|ip| entry.ip().eq(ip)) {
                    conn.ban_del(entry.ban_id()).await.map(|_| {
                        info!(
                            "[{}] Remove whitelist ip {} from ban list (was {entry})",
                            argument.thread_id(),
                            entry.ip(),
                        )
                    })?
                }
            }
            Ok(())
        }
    }
}
use crate::telegram::BindTelegramHelper;
use processor::Processor;

async fn staff(
    line: &str,
    client_map: &mut HashMap<i64, ClientState>,
    conn: &mut SocketConn,
    argument: &Arguments<'_>,
) -> anyhow::Result<()> {
    if line.starts_with("notifycliententerview") {
        return Processor::user_enter(line, argument, client_map).await;
    }

    if line.starts_with("notifyclientleftview") {
        return Processor::user_left(line, argument, client_map).await;
    }

    if line.contains("notifyclientmoved") {
        return Processor::user_move(line, argument, client_map).await;
    }

    if line.contains("notifytextmessage") && argument.monitor_channel().valid() {
        return Processor::user_text(line, argument).await;
    }
    if line.starts_with("banid") {
        return Processor::ban_list(line, argument, conn).await;
    }
    if line.contains("virtualserver_status=") {
        return Ok(());
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub async fn observer_thread(
    mut conn: SocketConn,
    mut recv: mpsc::Receiver<PrivateMessageRequest>,
    telegram_sender: BindTelegramHelper,
    umami: UmamiHelper,
    monitor_channel: AutoChannelInstance,
    config: Config,
    tracker_controller: Box<dyn EventHelperTrait + Send + Sync>,
    thread_id: String,
) -> anyhow::Result<()> {
    let interval = config.misc().interval();
    let whitelist_ip = config.server().whitelist_ip();
    let ignore_list = config.server().ignore_user_name();
    info!(
        "[{thread_id}], interval: {interval}, ban list checker: {}, mute porter: {}",
        !whitelist_ip.is_empty(),
        config.mute_porter().enable()
    );

    conn.change_nickname(
        OBSERVER_NICKNAME_OVERRIDE.get_or_init(|| DEFAULT_OBSERVER_NICKNAME.to_string()),
    )
    .await
    .map_err(|e| anyhow!("Got error while change nickname: {e:?}"))?;

    let mut client_map: HashMap<i64, ClientState> = HashMap::new();

    for client in conn
        .query_clients()
        .await
        .map_err(|e| anyhow!("QueryClient failure: {e:?}"))?
    {
        if client_map.contains_key(&client.client_id()) || !client.client_is_user() {
            continue;
        }

        // Resolve the unique identifier so per-user Umami sessions stay stable
        // across restarts.
        let unique_identifier = if umami.enabled() {
            conn.query_client_info(client.client_id())
                .await
                .inspect_err(|e| {
                    warn!(
                        "[{thread_id}] Unable query info of client {}: {e:?}",
                        client.client_id()
                    )
                })
                .ok()
                .flatten()
                .map(|info| info.client_unique_identifier().to_string())
                .unwrap_or_default()
        } else {
            String::new()
        };

        let state = ClientState {
            nickname: client.client_nickname().to_string(),
            is_server_query: false,
            unique_identifier,
            database_id: Some(client.client_database_id()),
            country: None,
            channel_id: client.channel_id(),
            joined_at: None,
        };

        umami.send(UmamiEvent::Online(
            state.user_event(client.client_id(), chrono::Local::now().timestamp()),
        ));

        client_map.insert(client.client_id(), state);
        tracker_controller
            .insert(
                client.client_id() as i32,
                Some(client.client_database_id().to_string()),
                Some(client.client_nickname().to_string()),
                Some(client.channel_id() as i32),
            )
            .await
            .tap_none(|| warn!("[{thread_id}] Unable send insert request"));
    }

    // TODO: Check if this is necessary
    conn.register_observer_events()
        .await
        .map_err(|e| anyhow!("Got error while register events: {e:?}"))?;

    if monitor_channel.valid() {
        conn.register_channel_events()
            .await
            .map_err(|e| anyhow!("Register monitor channel error: {e:?}"))?;
    }

    if !whitelist_ip.is_empty() {
        conn.write_data("banlist\n\r").await.ok();
    }

    loop {
        let data = tokio::select! {
            message = tokio::time::timeout(Duration::from_millis(interval), recv.recv()) => {
                let message = match message {
                    Ok(Some(ret)) => ret,
                    _ => continue,
                };
                match message {
                    PrivateMessageRequest::Message(client_id, message) => {
                        conn.send_text_message_unchecked(client_id, &message)
                        .await
                        .map(|_| trace!("[{thread_id}] Send message to {client_id}"))
                        .map_err(|e| {
                            anyhow!("[{thread_id}] Got error while send message to {client_id} {e:?}")
                        })?;
                        continue
                    }
                    PrivateMessageRequest::KeepAlive => {
                        conn.send_keepalive().await
                            .map_err(|e| {
                                anyhow!("Got error while write data in keep alive function: {e:?}")
                            })?;
                        continue
                    }
                    PrivateMessageRequest::Terminate => {
                        info!("[{thread_id}] Exit from staff thread!");
                        conn.logout().await.ok();
                        break;
                    }
                }
            }
            data = conn.read_event() => {
                let data = data.map_err(|e| anyhow!("Got error while read data: {e:?}"))?;
                match data {
                    Some(s) if !s.is_empty() => s,
                    _ => continue,
                }
            }
        };
        let current_time = chrono::Local::now().format("%Y-%m-%d %H:%M:%S").to_string();
        let arguments = Arguments::new(
            &ignore_list,
            &monitor_channel,
            &whitelist_ip,
            &telegram_sender,
            &umami,
            &current_time,
            tracker_controller.as_ref(),
            &thread_id,
        );
        for line in data.lines().map(|line| line.trim()) {
            if line.is_empty() {
                continue;
            }
            trace!("[{thread_id}] {line}",);

            staff(line, &mut client_map, &mut conn, &arguments).await?;
        }
        //trace!("message loop end");
    }

    monitor_channel
        .send_terminate()
        .await
        .inspect_err(|e| error!("[{thread_id}] {e:?}"))
        .ok();

    Ok(())
}
