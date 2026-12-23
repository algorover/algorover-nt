// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  you may not use this file except in compliance with the License.
// -------------------------------------------------------------------------------------------------

//! 独立的只读子账户观察器；不持有凭据，也不提供任何交易接口。

use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use futures_util::{Stream, StreamExt};
use nautilus_common::live::get_runtime;
use nautilus_network::{
    mode::ConnectionMode,
    ratelimiter::quota::Quota,
    websocket::{TransportBackend, WebSocketClient, WebSocketConfig},
};
use pyo3::{
    exceptions::{PyRuntimeError, PyValueError},
    prelude::*,
};
use serde_json::Value;
use tokio_tungstenite::tungstenite::Message;

use crate::websocket::client::DYDX_WS_SUBSCRIPTION_QUOTA;

const MAX_QUEUED_FRAMES: usize = 256;
const MAX_FRAME_BYTES: usize = 1024 * 1024;
const MAX_REORDER_BYTES: usize = 4 * 1024 * 1024;
const MAX_REORDER_WAIT: Duration = Duration::from_secs(5);
// 写任务的优雅关闭最长 5 秒（GRACEFUL_SHUTDOWN_TIMEOUT_SECS），等待须覆盖它，避免代理下慢关闭被误判。
const RECOVERY_CLOSE_STEP_TIMEOUT: Duration = Duration::from_secs(8);
// 总等待覆盖 reader 与传输两个步骤。
const RECOVERY_CLOSE_WAIT: Duration = Duration::from_secs(20);

type BarrierResponse = tokio::sync::oneshot::Sender<Option<(u64, u64)>>;

enum ObserverInput<T> {
    Frame(Option<T>),
    Tick,
    Barrier(Option<BarrierResponse>),
}

/// 与证明屏障同时就绪的 reader 总是先消费，包括 Close 和 EOF。
async fn next_input<S: Stream + Unpin>(
    reader: &mut S,
    checks: &mut tokio::time::Interval,
    requests: &mut tokio::sync::mpsc::Receiver<BarrierResponse>,
) -> ObserverInput<S::Item> {
    tokio::select! {
        biased;
        frame = reader.next() => ObserverInput::Frame(frame),
        _ = checks.tick() => ObserverInput::Tick,
        request = requests.recv() => ObserverInput::Barrier(request),
    }
}

async fn wait_barrier(
    received: tokio::sync::oneshot::Receiver<Option<(u64, u64)>>,
    failed: Arc<AtomicBool>,
    state: Arc<Mutex<ObserverState>>,
    timeout: Duration,
) -> Option<(u64, u64)> {
    match tokio::time::timeout(timeout, received).await {
        Ok(Ok(cursor)) => cursor,
        _ => {
            // 高流量饥饿、任务退出和超时不能当成已完成屏障。
            failed.store(true, Ordering::Release);
            if let Ok(mut state) = state.lock() {
                state.invalid = true;
            }
            None
        }
    }
}

/// abort 只是请求取消，必须等待 reader 和底层传输任务实际退出。
async fn stop_reader_and_transport<F, G>(
    mut actor: tokio::task::JoinHandle<()>,
    disconnect: F,
    stopped: G,
    timeout: Duration,
    reader_stopped: Option<&AtomicBool>,
) -> bool
where
    F: std::future::Future<Output = ()>,
    G: Fn() -> bool,
{
    actor.abort();
    let reader_done = matches!(
        tokio::time::timeout(timeout, &mut actor).await,
        Ok(Ok(())) | Ok(Err(_)) if actor.is_finished()
    );
    if reader_done && let Some(flag) = reader_stopped {
        flag.store(true, Ordering::Release);
    }
    disconnect.await;
    let transport_done = tokio::time::timeout(timeout, async {
        while !stopped() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .is_ok();
    reader_done && transport_done
}

async fn wait_close_result(mut status: tokio::sync::watch::Receiver<Option<bool>>) -> bool {
    tokio::time::timeout(RECOVERY_CLOSE_WAIT, async {
        loop {
            if let Some(done) = *status.borrow_and_update() {
                return done;
            }
            if status.changed().await.is_err() {
                return false;
            }
        }
    })
    .await
    .unwrap_or(false)
}

#[derive(Debug, Default)]
struct ObserverState {
    invalid: bool,
    subscribed: bool,
    block_subscribed: bool,
    epoch: Option<u64>,
    received: u64,
    processed: u64,
    account_seq: u64,
    server_connection: Option<String>,
    server_message_id: Option<u64>,
    pending: BTreeMap<u64, (Value, usize)>,
    pending_bytes: usize,
    gap_started: Option<Instant>,
    last_height_at: Option<Instant>,
}

impl ObserverState {
    // 接收序号先于入队增加；队列满、代次变化或整数溢出永久失效。
    fn reserve(&mut self, epoch: u64, seq: u64) -> bool {
        if self.invalid
            || self.epoch.is_some_and(|prior| prior != epoch)
            || self.received.checked_add(1) != Some(seq)
        {
            self.invalid = true;
            return false;
        }
        self.epoch = Some(epoch);
        self.received = seq;
        true
    }

    fn finish(&mut self, epoch: u64, seq: u64, message: &Message, topic: &str) {
        if self.invalid
            || self.epoch != Some(epoch)
            || self.processed.checked_add(1) != Some(seq)
            || !self.accept_message(message, topic)
        {
            self.invalid = true;
            return;
        }
        self.processed = seq;
    }

    fn accept_message(&mut self, message: &Message, topic: &str) -> bool {
        if self
            .gap_started
            .is_some_and(|since| since.elapsed() >= MAX_REORDER_WAIT)
        {
            // 缺口超时后不能由迟到帧恢复此前已丢失的观察窗口。
            return false;
        }
        match message {
            Message::Text(text) => {
                if text.len() > MAX_FRAME_BYTES || text.as_str() == nautilus_network::RECONNECTED {
                    return false;
                }
                let Ok(value) = serde_json::from_str::<Value>(text) else {
                    return false;
                };
                let Some(object) = value.as_object() else {
                    return false;
                };
                let Some(kind) = object.get("type").and_then(Value::as_str) else {
                    return false;
                };
                let Some(connection) = object.get("connection_id").and_then(Value::as_str) else {
                    return false;
                };
                let Some(message_id) = object.get("message_id").and_then(Value::as_u64) else {
                    return false;
                };
                if connection.is_empty() || connection.len() > 128 {
                    return false;
                }
                if let Some(previous) = self.server_message_id {
                    if self.server_connection.as_deref() != Some(connection)
                        || message_id <= previous
                        || message_id.saturating_sub(previous) > MAX_QUEUED_FRAMES as u64
                        || self.pending.contains_key(&message_id)
                    {
                        return false;
                    }
                } else if kind != "connected" || message_id != 0 {
                    return false;
                }
                if self.server_connection.is_none() {
                    self.server_connection = Some(connection.to_owned());
                }
                let Some(bytes) = self.pending_bytes.checked_add(text.len()) else {
                    return false;
                };
                if self.pending.len() >= MAX_QUEUED_FRAMES || bytes > MAX_REORDER_BYTES {
                    return false;
                }
                self.pending.insert(message_id, (value, text.len()));
                self.pending_bytes = bytes;
                loop {
                    let next = match self.server_message_id {
                        Some(previous) => match previous.checked_add(1) {
                            Some(next) => next,
                            None => return false,
                        },
                        None => 0,
                    };
                    let Some((value, size)) = self.pending.remove(&next) else {
                        break;
                    };
                    self.pending_bytes -= size;
                    if !self.accept_ordered_value(&value, topic) {
                        return false;
                    }
                    self.server_message_id = Some(next);
                }
                if self.pending.is_empty() {
                    self.gap_started = None;
                } else if self.gap_started.is_none() {
                    self.gap_started = Some(Instant::now());
                }
                !self
                    .gap_started
                    .is_some_and(|since| since.elapsed() >= MAX_REORDER_WAIT)
            }
            Message::Ping(_) | Message::Pong(_) => true,
            _ => false,
        }
    }

    fn accept_ordered_value(&mut self, value: &Value, topic: &str) -> bool {
        if self.block_subscribed
            && self
                .last_height_at
                .is_some_and(|last| last.elapsed() >= Duration::from_secs(60))
        {
            // 活性信号超时后的迟到高度不能恢复原先的连续性证明。
            return false;
        }
        let Some(object) = value.as_object() else {
            return false;
        };
        let Some(kind) = object.get("type").and_then(Value::as_str) else {
            return false;
        };
        let Some(message_id) = object.get("message_id").and_then(Value::as_u64) else {
            return false;
        };
        match kind {
            "connected" => !self.subscribed && message_id == 0,
            "subscribed" => {
                if !object.get("contents").is_some_and(Value::is_object) {
                    return false;
                }
                match object.get("channel").and_then(Value::as_str) {
                    Some("v4_subaccounts")
                        if !self.subscribed
                            && object.get("id").and_then(Value::as_str) == Some(topic) =>
                    {
                        self.subscribed = true;
                        self.bump_account_seq()
                    }
                    Some("v4_block_height")
                        if !self.block_subscribed
                            && object.get("id").and_then(Value::as_str)
                                == Some("v4_block_height")
                            && valid_block_contents(object.get("contents"), true) =>
                    {
                        self.block_subscribed = true;
                        self.last_height_at = Some(Instant::now());
                        true
                    }
                    _ => false,
                }
            }
            "channel_data" | "channel_batch_data" => {
                let Some(contents) = object.get("contents") else {
                    return false;
                };
                // 只接受已有本仓协议样本的版本和对应消息形状；新版本需另行核验。
                if object.get("version").and_then(Value::as_str) != Some("1.0.0")
                    || (kind == "channel_data" && !contents.is_object())
                    || (kind == "channel_batch_data"
                        && !contents
                            .as_array()
                            .is_some_and(|items| items.iter().all(Value::is_object)))
                {
                    return false;
                }
                match object.get("channel").and_then(Value::as_str) {
                    Some("v4_subaccounts")
                        if self.subscribed
                            && object.get("id").and_then(Value::as_str) == Some(topic)
                            && (contents.is_object()
                                || contents
                                    .as_array()
                                    .is_some_and(|items| items.iter().all(Value::is_object))) =>
                    {
                        // 仅区块高度变化不改变账户水位；未知字段或不支持的资金事件直接失效。
                        match account_contents_changed(contents) {
                            Some(true) => self.bump_account_seq(),
                            Some(false) => true,
                            None => false,
                        }
                    }
                    Some("v4_block_height")
                        if self.block_subscribed
                            && object.get("id").and_then(Value::as_str)
                                == Some("v4_block_height")
                            && valid_block_contents(Some(contents), false) =>
                    {
                        self.last_height_at = Some(Instant::now());
                        true
                    }
                    _ => false,
                }
            }
            // 未知私流类型、退订和服务端错误都不能被当成无变化。
            _ => false,
        }
    }

    fn bump_account_seq(&mut self) -> bool {
        if let Some(value) = self.account_seq.checked_add(1) {
            self.account_seq = value;
            true
        } else {
            false
        }
    }

    fn cursor(&mut self, epoch: u64, mode: u8) -> Option<(u64, u64)> {
        if self
            .gap_started
            .is_some_and(|since| since.elapsed() >= MAX_REORDER_WAIT)
        {
            self.invalid = true;
        }
        if self.block_subscribed
            && self
                .last_height_at
                .is_some_and(|last| last.elapsed() >= Duration::from_secs(60))
        {
            self.invalid = true;
        }
        (!self.invalid
            && self.subscribed
            && self.block_subscribed
            && self.epoch == Some(epoch)
            && self
                .last_height_at
                .is_some_and(|last| last.elapsed() < Duration::from_secs(60))
            && self.pending.is_empty()
            && mode == ConnectionMode::Active as u8
            && self.received == self.processed)
            .then_some((epoch, self.account_seq))
    }
}

fn valid_block_contents(contents: Option<&Value>, subscribed: bool) -> bool {
    let Some(fields) = contents.and_then(Value::as_object) else {
        return false;
    };
    let key = if subscribed { "height" } else { "blockHeight" };
    fields
        .get(key)
        .and_then(Value::as_str)
        .and_then(|value| value.parse::<u64>().ok())
        .is_some_and(|height| height > 0)
        && fields
            .get("time")
            .and_then(Value::as_str)
            .is_some_and(|time| chrono::DateTime::parse_from_rfc3339(time).is_ok())
}

fn account_contents_changed(contents: &Value) -> Option<bool> {
    match contents {
        Value::Object(fields) => {
            let mut changed = false;
            for (key, value) in fields {
                match key.as_str() {
                    "blockHeight"
                        if value
                            .as_str()
                            .and_then(|height| height.parse::<u64>().ok())
                            .is_some() => {}
                    "orders" | "fills" => changed |= !value.as_array()?.is_empty(),
                    "perpetualPositions" | "assetPositions" | "subaccount"
                        if value.is_object() || value.is_array() =>
                    {
                        changed = true
                    }
                    // 转账、奖励及未知 schema 不可仅用账户净变化解释。
                    _ => return None,
                }
            }
            Some(changed)
        }
        Value::Array(items) => {
            let mut changed = false;
            for item in items {
                changed |= account_contents_changed(item)?;
            }
            Some(changed)
        }
        _ => None,
    }
}

/// 只提供连接状态和已完整处理的私流游标，不提供签名或写入方法。
#[pyclass(module = "nautilus_trader.core.nautilus_pyo3.dydx")]
#[derive(Debug)]
pub struct DydxRecoveryObserver {
    state: Arc<Mutex<ObserverState>>,
    ingress_failed: Arc<AtomicBool>,
    barriers: tokio::sync::mpsc::Sender<BarrierResponse>,
    client: Arc<WebSocketClient>,
    actor: Mutex<Option<tokio::task::JoinHandle<()>>>,
    close_started: AtomicBool,
    close_status: tokio::sync::watch::Sender<Option<bool>>,
    reader_stopped: Arc<AtomicBool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConnectFailure {
    Clean,
    Uncertain,
}

/// 不允许 WebSocket 对不支持的代理类型回退直连。
fn validate_recovery_proxy(proxy_url: Option<&str>) -> PyResult<()> {
    use nautilus_network::websocket::proxy::ProxyKind;
    if let Some(proxy) = proxy_url
        && !matches!(ProxyKind::parse(proxy), Ok(ProxyKind::Http(_)))
    {
        return Err(PyValueError::new_err("观察器仅支持 HTTP(S) 代理"));
    }
    Ok(())
}

async fn cleanup_unstarted_stream(client: &WebSocketClient) -> ConnectFailure {
    client.disconnect().await;
    let finished = tokio::time::timeout(Duration::from_secs(2), async {
        while client.stream_tasks_finished() != Some(true) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .is_ok();
    if finished {
        ConnectFailure::Clean
    } else {
        ConnectFailure::Uncertain
    }
}

async fn connect_native(
    url: String,
    topic: String,
    proxy_url: Option<String>,
) -> Result<DydxRecoveryObserver, ConnectFailure> {
    let state = Arc::new(Mutex::new(ObserverState::default()));
    let arrival_seq = Arc::new(AtomicU64::new(0));
    let ingress_failed = Arc::new(AtomicBool::new(false));
    let config = WebSocketConfig {
        url,
        headers: vec![],
        heartbeat: Some(20),
        heartbeat_msg: None,
        reconnect_timeout_ms: Some(15_000),
        reconnect_delay_initial_ms: Some(250),
        reconnect_delay_max_ms: Some(5_000),
        reconnect_backoff_factor: Some(2.0),
        reconnect_jitter_ms: Some(200),
        reconnect_max_attempts: Some(1),
        idle_timeout_ms: Some(60_000),
        backend: TransportBackend::Tungstenite,
        proxy_url,
    };
    let quota: Quota = *DYDX_WS_SUBSCRIPTION_QUOTA;
    // 独占 stream 直接消费所有帧；网络层使用背压而非无界回调队列，不自动重连。
    let (mut reader, client) =
        WebSocketClient::connect_stream_with_stage(config, Vec::new(), Some(quota), None)
            .await
            .map_err(|failure| {
                if failure.before_tasks() {
                    ConnectFailure::Clean
                } else {
                    ConnectFailure::Uncertain
                }
            })?;
    let epoch = client.connection_epoch();
    let subscription =
        serde_json::json!({"type":"subscribe", "channel":"v4_subaccounts", "id":topic}).to_string();
    if client
        .send_text_on_connection(subscription, None, epoch)
        .await
        .is_err()
    {
        drop(reader);
        return Err(cleanup_unstarted_stream(&client).await);
    }
    // 高度频道提供活性信号，防止静默断连跨过三轮间隔。
    let height_subscription =
        serde_json::json!({"type":"subscribe", "channel":"v4_block_height"}).to_string();
    if client
        .send_text_on_connection(height_subscription, None, epoch)
        .await
        .is_err()
    {
        drop(reader);
        return Err(cleanup_unstarted_stream(&client).await);
    }
    let actor_state = state.clone();
    let actor_topic = topic.clone();
    let actor_arrival = arrival_seq.clone();
    let actor_failed = ingress_failed.clone();
    let (barriers, mut requests) = tokio::sync::mpsc::channel::<BarrierResponse>(64);
    let client = Arc::new(client);
    let actor_client = client.clone();
    let actor = get_runtime().spawn(async move {
        let mut check = tokio::time::interval(Duration::from_secs(1));
        let mut burst_count = 0_usize;
        let mut burst_started = Instant::now();
        loop {
            if actor_failed.load(Ordering::Acquire) {
                break;
            }
            match next_input(&mut reader, &mut check, &mut requests).await {
                ObserverInput::Frame(incoming) => {
                    burst_count += 1;
                    if burst_count > MAX_QUEUED_FRAMES
                        || burst_started.elapsed() >= Duration::from_secs(3)
                    {
                        // 长时间无法处理 barrier 时主动失效，不能跳过积压帧后继续。
                        actor_failed.store(true, Ordering::Release);
                        break;
                    }
                    let Some(Ok(incoming)) = incoming else {
                        // 不等待 controller；reader 的 EOF/错误立即使水位失效。
                        actor_failed.store(true, Ordering::Release);
                        break;
                    };
                    // 读取完成后先原子登记，再等待锁或执行任何异步处理。
                    let seq = match actor_arrival.try_update(
                        Ordering::AcqRel,
                        Ordering::Acquire,
                        |value| value.checked_add(1),
                    ) {
                        Ok(previous) => previous + 1,
                        Err(_) => break,
                    };
                    let Ok(message) = Message::try_from(incoming) else {
                        break;
                    };
                    if let Message::Ping(data) = &message {
                        if actor_client.send_pong(data.to_vec()).await.is_err() {
                            break;
                        }
                    }
                    let Ok(mut locked) = actor_state.lock() else {
                        break;
                    };
                    if !locked.reserve(epoch, seq) {
                        break;
                    }
                    locked.finish(epoch, seq, &message, &actor_topic);
                    if locked.invalid {
                        break;
                    }
                }
                ObserverInput::Tick => {
                    burst_count = 0;
                    burst_started = Instant::now();
                    let Ok(mut locked) = actor_state.lock() else {
                        break;
                    };
                    if locked.block_subscribed
                        && locked
                            .last_height_at
                            .is_some_and(|last| last.elapsed() >= Duration::from_secs(60))
                    {
                        locked.invalid = true;
                        break;
                    }
                }
                ObserverInput::Barrier(request) => {
                    burst_count = 0;
                    burst_started = Instant::now();
                    let Some(request) = request else {
                        break;
                    };
                    let result = actor_state.lock().ok().and_then(|mut locked| {
                        let current_epoch = actor_client.connection_epoch();
                        let mode = actor_client.connection_mode() as u8;
                        let arrival = actor_arrival.load(Ordering::Acquire);
                        let cursor = locked.cursor(current_epoch, mode)?;
                        (locked.processed == arrival
                            && !actor_failed.load(Ordering::Acquire)
                            && current_epoch == actor_client.connection_epoch()
                            && mode == actor_client.connection_mode() as u8)
                            .then_some(cursor)
                    });
                    let _ = request.send(result);
                }
            }
        }
        // 在直接 reader 任务结束前同步锁存，不能依赖 controller 延迟更新模式。
        actor_failed.store(true, Ordering::Release);
        if let Ok(mut locked) = actor_state.lock() {
            locked.invalid = true;
        }
    });
    let (close_status, _) = tokio::sync::watch::channel(None);
    let observer = DydxRecoveryObserver {
        state,
        ingress_failed,
        barriers,
        client,
        actor: Mutex::new(Some(actor)),
        close_started: AtomicBool::new(false),
        close_status,
        reader_stopped: Arc::new(AtomicBool::new(false)),
    };
    Ok(observer)
}

impl DydxRecoveryObserver {
    fn begin_close(&self) -> tokio::sync::watch::Receiver<Option<bool>> {
        if let Ok(mut state) = self.state.lock() {
            state.invalid = true;
        }
        self.ingress_failed.store(true, Ordering::Release);
        if !self.close_started.swap(true, Ordering::AcqRel) {
            let actor = self.actor.lock().ok().and_then(|mut actor| actor.take());
            let client = self.client.clone();
            let status = self.close_status.clone();
            let reader_stopped = self.reader_stopped.clone();
            get_runtime().spawn(async move {
                let done = if let Some(actor) = actor {
                    stop_reader_and_transport(
                        actor,
                        client.disconnect(),
                        || client.stream_tasks_finished() == Some(true),
                        RECOVERY_CLOSE_STEP_TIMEOUT,
                        Some(&reader_stopped),
                    )
                    .await
                } else {
                    client.disconnect().await;
                    false
                };
                status.send_replace(Some(done));
            });
        } else if *self.close_status.borrow() == Some(false)
            && self.reader_stopped.load(Ordering::Acquire)
            && self.client.stream_tasks_finished() == Some(true)
        {
            // 首次确认超时后，reader 已证实退出且传输任务随后结束，才允许改判为已关闭。
            self.close_status.send_replace(Some(true));
        }
        self.close_status.subscribe()
    }
}

impl Drop for DydxRecoveryObserver {
    fn drop(&mut self) {
        // Python 对象构造失败或 owner 消失时也须启动独立清理。
        self.begin_close();
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AttemptPhase {
    Ready,
    Connecting,
    Connected,
    Closing,
    Closed,
    FailedClean,
    FailedUncertain,
}

impl AttemptPhase {
    fn name(self) -> &'static str {
        match self {
            Self::Ready => "ready",
            Self::Connecting => "connecting",
            Self::Connected => "connected",
            Self::Closing => "closing",
            Self::Closed => "closed",
            Self::FailedClean => "failed_clean",
            Self::FailedUncertain => "failed_uncertain",
        }
    }
}

async fn wait_attempt_result(
    mut status: tokio::sync::watch::Receiver<AttemptPhase>,
) -> Result<&'static str, &'static str> {
    loop {
        let phase = *status.borrow_and_update();
        match phase {
            AttemptPhase::Connected
            | AttemptPhase::FailedClean
            | AttemptPhase::FailedUncertain
            | AttemptPhase::Closed => return Ok(phase.name()),
            AttemptPhase::Ready => return Err("连接尚未启动"),
            _ => {}
        }
        if status.changed().await.is_err() {
            return Err("连接状态不可用");
        }
    }
}

async fn wait_attempt_closed(
    mut status: tokio::sync::watch::Receiver<AttemptPhase>,
    timeout: Duration,
) -> bool {
    tokio::time::timeout(timeout, async {
        loop {
            match *status.borrow_and_update() {
                AttemptPhase::Closed | AttemptPhase::FailedClean => return true,
                AttemptPhase::FailedUncertain => return false,
                _ => {}
            }
            if status.changed().await.is_err() {
                return false;
            }
        }
    })
    .await
    .unwrap_or(false)
}

struct AttemptInner {
    phase: AttemptPhase,
    observer: Option<Arc<DydxRecoveryObserver>>,
    config: Option<(String, String, Option<String>)>,
}

struct AttemptShared {
    inner: Mutex<AttemptInner>,
    status: tokio::sync::watch::Sender<AttemptPhase>,
}

impl AttemptShared {
    fn publish(&self, inner: &mut AttemptInner, phase: AttemptPhase) {
        inner.phase = phase;
        self.status.send_replace(phase);
    }

    fn close(self: &Arc<Self>) {
        let Ok(mut inner) = self.inner.lock() else {
            self.status.send_replace(AttemptPhase::FailedUncertain);
            return;
        };
        match inner.phase {
            AttemptPhase::Ready => self.publish(&mut inner, AttemptPhase::Closed),
            AttemptPhase::Connecting => self.publish(&mut inner, AttemptPhase::Closing),
            AttemptPhase::Connected => {
                self.publish(&mut inner, AttemptPhase::Closing);
                let observer = inner.observer.clone();
                drop(inner);
                self.finish_close(observer);
            }
            // 未确认关闭时保留观察器，后续 close 可在传输确实结束后改判。
            AttemptPhase::FailedUncertain if inner.observer.is_some() => {
                self.publish(&mut inner, AttemptPhase::Closing);
                let observer = inner.observer.clone();
                drop(inner);
                self.finish_close(observer);
            }
            _ => {}
        }
    }

    fn finish_close(self: &Arc<Self>, observer: Option<Arc<DydxRecoveryObserver>>) {
        let shared = self.clone();
        let Some(observer) = observer else {
            if let Ok(mut inner) = shared.inner.lock() {
                shared.publish(&mut inner, AttemptPhase::FailedUncertain);
            }
            return;
        };
        // 同步失效后启动独立清理；Python waiter 被取消不会中断清理。
        let status = observer.begin_close();
        get_runtime().spawn(async move {
            let clean = wait_close_result(status).await;
            if let Ok(mut inner) = shared.inner.lock() {
                if clean {
                    inner.observer = None;
                }
                shared.publish(
                    &mut inner,
                    if clean {
                        AttemptPhase::Closed
                    } else {
                        AttemptPhase::FailedUncertain
                    },
                );
            } else {
                shared.status.send_replace(AttemptPhase::FailedUncertain);
            }
        });
    }
}

/// 先同步持有 owner，再显式启动连接，等待者取消不会遗失清理所有权。
#[pyclass(module = "nautilus_trader.core.nautilus_pyo3.dydx")]
pub struct DydxRecoveryConnectAttempt {
    shared: Arc<AttemptShared>,
}

impl std::fmt::Debug for DydxRecoveryConnectAttempt {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // 不输出包含代理配置的连接参数。
        formatter
            .debug_struct("DydxRecoveryConnectAttempt")
            .finish_non_exhaustive()
    }
}

impl Drop for DydxRecoveryConnectAttempt {
    fn drop(&mut self) {
        self.shared.close();
    }
}

#[pymethods]
impl DydxRecoveryConnectAttempt {
    #[new]
    #[pyo3(signature = (url, address, subaccount_number, chain_id, proxy_url=None))]
    fn new(
        url: String,
        address: String,
        subaccount_number: u32,
        chain_id: &str,
        proxy_url: Option<String>,
    ) -> PyResult<Self> {
        if chain_id != "dydx-testnet-4"
            || !url.starts_with("wss://")
            || !address.starts_with("dydx1")
            || address.len() > 128
            || !address
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        {
            return Err(PyValueError::new_err("无效的测试网观察器参数"));
        }
        validate_recovery_proxy(proxy_url.as_deref())?;
        let (status, _) = tokio::sync::watch::channel(AttemptPhase::Ready);
        Ok(Self {
            shared: Arc::new(AttemptShared {
                inner: Mutex::new(AttemptInner {
                    phase: AttemptPhase::Ready,
                    observer: None,
                    config: Some((url, format!("{address}/{subaccount_number}"), proxy_url)),
                }),
                status,
            }),
        })
    }

    fn start(&self) -> PyResult<()> {
        let mut inner = self
            .shared
            .inner
            .lock()
            .map_err(|_| PyRuntimeError::new_err("连接所有者状态不可用"))?;
        if inner.phase != AttemptPhase::Ready {
            return Err(PyRuntimeError::new_err("连接已启动或已关闭"));
        }
        let (url, topic, proxy) = inner
            .config
            .take()
            .ok_or_else(|| PyRuntimeError::new_err("连接配置不可用"))?;
        self.shared.publish(&mut inner, AttemptPhase::Connecting);
        let shared = self.shared.clone();
        let supervisor = shared.clone();
        let connector = get_runtime().spawn(async move {
            let result = connect_native(url, topic, proxy).await;
            let Ok(mut inner) = shared.inner.lock() else {
                // 无法核验状态时绝不宣称清理完成；observer 的 Drop 会独立清理。
                shared.status.send_replace(AttemptPhase::FailedUncertain);
                return;
            };
            match result {
                Err(ConnectFailure::Clean) => shared.publish(&mut inner, AttemptPhase::FailedClean),
                Err(ConnectFailure::Uncertain) => {
                    shared.publish(&mut inner, AttemptPhase::FailedUncertain)
                }
                Ok(observer) => {
                    let observer = Arc::new(observer);
                    if inner.phase == AttemptPhase::Closing {
                        drop(inner);
                        shared.finish_close(Some(observer));
                    } else if inner.phase == AttemptPhase::Connecting {
                        inner.observer = Some(observer);
                        shared.publish(&mut inner, AttemptPhase::Connected);
                    } else {
                        shared.publish(&mut inner, AttemptPhase::FailedUncertain);
                    }
                }
            }
        });
        // 连接任务发生 panic/取消时不推测资源已退出，保守保留账户锁。
        get_runtime().spawn(async move {
            if connector.await.is_err() {
                if let Ok(mut inner) = supervisor.inner.lock() {
                    supervisor.publish(&mut inner, AttemptPhase::FailedUncertain);
                } else {
                    supervisor
                        .status
                        .send_replace(AttemptPhase::FailedUncertain);
                }
            }
        });
        Ok(())
    }

    fn status(&self) -> &'static str {
        self.shared.status.borrow().name()
    }

    fn wait<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let status = self.shared.status.subscribe();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            wait_attempt_result(status)
                .await
                .map_err(PyRuntimeError::new_err)
        })
    }

    fn barrier<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = self
            .shared
            .inner
            .lock()
            .map_err(|_| PyRuntimeError::new_err("连接所有者状态不可用"))?;
        if inner.phase != AttemptPhase::Connected {
            return Err(PyRuntimeError::new_err("观察器尚未连接"));
        }
        inner
            .observer
            .as_ref()
            .ok_or_else(|| PyRuntimeError::new_err("观察器不可用"))?
            .barrier(py)
    }

    fn close<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.shared.close();
        let status = self.shared.status.subscribe();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let done = wait_attempt_closed(status, Duration::from_secs(30)).await;
            if done {
                Ok(())
            } else {
                Err(PyRuntimeError::new_err("观察器连接清理状态不明"))
            }
        })
    }
}

#[pymethods]
impl DydxRecoveryObserver {
    /// 连接公开 testnet 子账户流；链 ID 仍须由调用方独立向 RPC 核验。
    #[staticmethod]
    #[pyo3(signature = (url, address, subaccount_number, chain_id, proxy_url=None))]
    fn connect<'py>(
        py: Python<'py>,
        url: String,
        address: String,
        subaccount_number: u32,
        chain_id: &str,
        proxy_url: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        if chain_id != "dydx-testnet-4"
            || !url.starts_with("wss://")
            || !address.starts_with("dydx1")
            || address.len() > 128
            || !address
                .bytes()
                .all(|value| value.is_ascii_lowercase() || value.is_ascii_digit())
        {
            return Err(PyValueError::new_err(
                "只读恢复观察器需要 testnet、WSS 和有效子账户地址",
            ));
        }
        validate_recovery_proxy(proxy_url.as_deref())?;
        let topic = format!("{address}/{subaccount_number}");
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let observer = connect_native(url, topic, proxy_url)
                .await
                .map_err(|_| PyRuntimeError::new_err("只读观察器连接失败或清理状态不明"))?;
            Python::attach(|py| Py::new(py, observer))
        })
    }

    /// 消费本地 reader 已就绪帧后返回游标；不证明远端 Indexer 或链上数据完整。
    fn barrier<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let (response, received) = tokio::sync::oneshot::channel();
        if self.ingress_failed.load(Ordering::Acquire) || self.barriers.try_send(response).is_err()
        {
            self.ingress_failed.store(true, Ordering::Release);
            if let Ok(mut state) = self.state.lock() {
                state.invalid = true;
            }
            return pyo3_async_runtimes::tokio::future_into_py(py, async {
                Ok(None::<(u64, u64)>)
            });
        }
        let failed = self.ingress_failed.clone();
        let state = self.state.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            Ok(wait_barrier(received, failed, state, Duration::from_secs(3)).await)
        })
    }

    /// 使观察器不可再用于证明并关闭连接。
    fn close<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let status = self.begin_close();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            if wait_close_result(status).await {
                Ok(())
            } else {
                Err(PyRuntimeError::new_err("只读观察器未能确认完全关闭"))
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn attempt_close_before_start_is_clean_and_socks_cannot_fall_back_directly() {
        let attempt = DydxRecoveryConnectAttempt::new(
            "wss://example.invalid".into(),
            "dydx1test".into(),
            0,
            "dydx-testnet-4",
            None,
        )
        .unwrap();
        assert_eq!(attempt.status(), "ready");
        attempt.shared.close();
        assert_eq!(attempt.status(), "closed");
        assert!(attempt.start().is_err());
        assert!(
            DydxRecoveryConnectAttempt::new(
                "wss://example.invalid".into(),
                "dydx1test".into(),
                0,
                "dydx-testnet-4",
                Some("socks5://127.0.0.1:1080".into())
            )
            .is_err()
        );
        // 新旧连接入口都使用这一校验，错误不会触发共享网络层的直连回退。
        assert!(validate_recovery_proxy(Some("socks5://127.0.0.1:1080")).is_err());
        assert!(validate_recovery_proxy(Some("not-a-proxy")).is_err());
        assert!(validate_recovery_proxy(Some("http://127.0.0.1:8080")).is_ok());
        assert!(validate_recovery_proxy(None).is_ok());
    }

    #[test]
    fn legacy_public_connect_rejects_socks_and_invalid_proxy_before_future() {
        Python::initialize();
        Python::attach(|py| {
            for proxy in ["socks5://127.0.0.1:1080", "not-a-proxy"] {
                assert!(
                    DydxRecoveryObserver::connect(
                        py,
                        "wss://example.invalid".into(),
                        "dydx1test".into(),
                        0,
                        "dydx-testnet-4",
                        Some(proxy.into())
                    )
                    .is_err()
                );
            }
        });
    }

    #[tokio::test]
    async fn attempt_waiter_cancel_does_not_claim_connect_cleanup() {
        let (status, _) = tokio::sync::watch::channel(AttemptPhase::Connecting);
        let waiter = tokio::spawn(wait_attempt_result(status.subscribe()));
        tokio::task::yield_now().await;
        waiter.abort();
        assert!(waiter.await.unwrap_err().is_cancelled());
        status.send_replace(AttemptPhase::Closing);
        assert!(!wait_attempt_closed(status.subscribe(), Duration::from_millis(10)).await);
        status.send_replace(AttemptPhase::FailedUncertain);
        assert_eq!(
            wait_attempt_result(status.subscribe()).await.unwrap(),
            "failed_uncertain"
        );
        assert!(!wait_attempt_closed(status.subscribe(), Duration::from_secs(1)).await);
        let (clean, _) = tokio::sync::watch::channel(AttemptPhase::FailedClean);
        assert!(wait_attempt_closed(clean.subscribe(), Duration::from_secs(1)).await);
    }

    #[tokio::test]
    async fn close_while_connecting_stays_pending_until_owned_cleanup_finishes() {
        let attempt = DydxRecoveryConnectAttempt::new(
            "wss://example.invalid".into(),
            "dydx1test".into(),
            0,
            "dydx-testnet-4",
            None,
        )
        .unwrap();
        {
            let mut inner = attempt.shared.inner.lock().unwrap();
            attempt.shared.publish(&mut inner, AttemptPhase::Connecting);
        }
        attempt.shared.close();
        attempt.shared.close();
        assert_eq!(attempt.status(), "closing");
        assert!(
            !wait_attempt_closed(attempt.shared.status.subscribe(), Duration::from_millis(10))
                .await
        );
        {
            let mut inner = attempt.shared.inner.lock().unwrap();
            attempt
                .shared
                .publish(&mut inner, AttemptPhase::FailedUncertain);
        }
        attempt.shared.close();
        assert_eq!(attempt.status(), "failed_uncertain");
        assert!(
            !wait_attempt_closed(attempt.shared.status.subscribe(), Duration::from_secs(1)).await
        );
    }

    #[tokio::test]
    async fn close_waits_for_reader_and_transport_even_when_first_waiter_is_cancelled() {
        struct MarkDrop(Arc<AtomicBool>);
        impl Drop for MarkDrop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Release);
            }
        }
        let reader_dropped = Arc::new(AtomicBool::new(false));
        let mark = reader_dropped.clone();
        let (started, received) = tokio::sync::oneshot::channel();
        let actor = tokio::spawn(async move {
            let _guard = MarkDrop(mark);
            let _ = started.send(());
            std::future::pending::<()>().await;
        });
        received.await.unwrap();
        let (status, _) = tokio::sync::watch::channel(None);
        let mut first = tokio::spawn(wait_close_result(status.subscribe()));
        tokio::task::yield_now().await;
        first.abort();
        assert!((&mut first).await.unwrap_err().is_cancelled());
        let transport_stopped = Arc::new(AtomicBool::new(false));
        let flag = transport_stopped.clone();
        let notifier = status.clone();
        let cleanup = tokio::spawn(async move {
            let done = stop_reader_and_transport(
                actor,
                async { flag.store(true, Ordering::Release) },
                || transport_stopped.load(Ordering::Acquire),
                Duration::from_secs(1),
                None,
            )
            .await;
            notifier.send_replace(Some(done));
        });
        let (second, third) = tokio::join!(
            wait_close_result(status.subscribe()),
            wait_close_result(status.subscribe())
        );
        assert!(second && third && reader_dropped.load(Ordering::Acquire));
        cleanup.await.unwrap();
        assert!(wait_close_result(status.subscribe()).await);
    }

    #[tokio::test]
    async fn reader_stop_is_recorded_when_transport_close_times_out() {
        let actor = tokio::spawn(async {});
        let reader_stopped = AtomicBool::new(false);
        let done = stop_reader_and_transport(
            actor,
            async {},
            || false,
            Duration::from_millis(20),
            Some(&reader_stopped),
        )
        .await;
        // 传输未结束时整体不能确认，但 reader 已退出的事实须保留给后续复核。
        assert!(!done && reader_stopped.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn close_fails_if_transport_tasks_have_not_ended() {
        let actor = tokio::spawn(std::future::pending::<()>());
        assert!(
            !stop_reader_and_transport(actor, async {}, || false, Duration::from_millis(20), None).await
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn close_does_not_accept_abort_as_completed_reader() {
        let (started, received) = tokio::sync::oneshot::channel();
        let actor = tokio::spawn(async move {
            let _ = started.send(());
            // 模拟不能及时响应 abort 的 reader；超时不能被当作完成。
            std::thread::sleep(Duration::from_millis(100));
        });
        received.await.unwrap();
        assert!(
            !stop_reader_and_transport(actor, async {}, || true, Duration::from_millis(10), None).await
        );
    }

    #[test]
    fn cursor_requires_all_received_frames_to_be_processed() {
        let mut state = ObserverState::default();
        let connected =
            Message::Text(r#"{"type":"connected","connection_id":"conn","message_id":0}"#.into());
        assert!(state.reserve(1, 1));
        state.finish(1, 1, &connected, "dydx1test/0");
        let ack = Message::Text(r#"{"type":"subscribed","connection_id":"conn","message_id":1,"channel":"v4_subaccounts","id":"dydx1test/0","contents":{}}"#.into());
        let seq = 2;
        assert!(state.reserve(1, seq));
        assert_eq!(state.cursor(1, ConnectionMode::Active as u8), None);
        state.finish(1, seq, &ack, "dydx1test/0");
        assert!(state.reserve(1, 3));
        assert_eq!(state.cursor(1, ConnectionMode::Active as u8), None);
        let height_ack = Message::Text(r#"{"type":"subscribed","connection_id":"conn","message_id":2,"channel":"v4_block_height","id":"v4_block_height","contents":{"height":"100","time":"2026-10-31T00:00:00Z"}}"#.into());
        state.finish(1, 3, &height_ack, "dydx1test/0");
        assert_eq!(state.cursor(1, ConnectionMode::Active as u8), Some((1, 1)));
        assert!(state.reserve(1, 4));
        assert_eq!(state.cursor(1, ConnectionMode::Active as u8), None);
        assert_eq!(state.cursor(2, ConnectionMode::Active as u8), None);
        assert_eq!(state.cursor(1, ConnectionMode::Reconnect as u8), None);
        state.last_height_at = Some(Instant::now() - Duration::from_secs(60));
        assert_eq!(state.cursor(1, ConnectionMode::Active as u8), None);
        // 高度活性已经超时，后续新帧不能恢复同一连接的证明。
        assert!(state.invalid);
        assert!(!state.reserve(1, 5));
    }

    #[test]
    fn unknown_frame_and_reconnect_permanently_invalidate() {
        for text in [
            r#"{"type":"unknown","channel":"v4_subaccounts"}"#,
            "bad-json",
            nautilus_network::RECONNECTED,
        ] {
            let mut state = ObserverState::default();
            let seq = 1;
            assert!(state.reserve(1, seq));
            state.finish(1, seq, &Message::Text(text.into()), "dydx1test/0");
            assert!(state.invalid);
            assert!(!state.reserve(1, 2));
        }
    }

    #[test]
    fn reorder_buffer_is_bounded_and_overflow_invalidates() {
        let mut state = ObserverState::default();
        assert!(state.reserve(1, 1));
        state.finish(
            1,
            1,
            &Message::Text(r#"{"type":"connected","connection_id":"conn","message_id":0}"#.into()),
            "dydx1test/0",
        );
        for id in 2..=MAX_QUEUED_FRAMES as u64 + 1 {
            let seq = state.received + 1;
            assert!(state.reserve(1, seq));
            let frame = format!(
                r#"{{"type":"channel_data","version":"1.0.0","connection_id":"conn","message_id":{id},"channel":"v4_subaccounts","id":"dydx1test/0","contents":{{}}}}"#
            );
            state.finish(1, seq, &Message::Text(frame.into()), "dydx1test/0");
            if state.invalid {
                break;
            }
        }
        assert!(state.invalid);
        assert_eq!(state.cursor(1, ConnectionMode::Active as u8), None);
    }

    #[test]
    fn wrong_subscription_and_missing_contents_do_not_produce_cursor() {
        for text in [
            r#"{"type":"subscribed","connection_id":"conn","message_id":1,"channel":"v4_subaccounts","id":"dydx1other/0","contents":{}}"#,
            r#"{"type":"subscribed","connection_id":"conn","message_id":1,"channel":"v4_subaccounts","id":"dydx1test/0"}"#,
        ] {
            let mut state = ObserverState::default();
            assert!(state.reserve(1, 1));
            state.finish(
                1,
                1,
                &Message::Text(
                    r#"{"type":"connected","connection_id":"conn","message_id":0}"#.into(),
                ),
                "dydx1test/0",
            );
            let seq = 2;
            assert!(state.reserve(1, seq));
            state.finish(1, seq, &Message::Text(text.into()), "dydx1test/0");
            assert!(state.invalid);
        }
    }

    #[test]
    fn reordered_acks_are_buffered_but_missing_id_fails_closed() {
        let mut state = ObserverState::default();
        let frames = [
            r#"{"type":"connected","connection_id":"conn","message_id":0}"#,
            r#"{"type":"subscribed","connection_id":"conn","message_id":2,"channel":"v4_block_height","id":"v4_block_height","contents":{"height":"100","time":"2026-10-31T00:00:00Z"}}"#,
            r#"{"type":"subscribed","connection_id":"conn","message_id":1,"channel":"v4_subaccounts","id":"dydx1test/0","contents":{}}"#,
        ];
        for (index, frame) in frames.iter().enumerate() {
            let seq = index as u64 + 1;
            assert!(state.reserve(1, seq));
            state.finish(1, seq, &Message::Text((*frame).into()), "dydx1test/0");
            if index == 1 {
                assert_eq!(state.cursor(1, ConnectionMode::Active as u8), None);
            }
        }
        assert_eq!(state.cursor(1, ConnectionMode::Active as u8), Some((1, 1)));
        assert!(state.reserve(1, 4));
        state.finish(1, 4, &Message::Text(r#"{"type":"channel_data","version":"1.0.0","connection_id":"conn","message_id":4,"channel":"v4_subaccounts","id":"dydx1test/0","contents":{"orders":[{}]}}"#.into()), "dydx1test/0");
        assert_eq!(state.cursor(1, ConnectionMode::Active as u8), None);
        state.gap_started = Some(Instant::now() - MAX_REORDER_WAIT);
        assert_eq!(state.cursor(1, ConnectionMode::Active as u8), None);
        assert!(state.invalid);
    }

    #[test]
    fn account_update_before_block_ack_is_counted_after_gap_closes() {
        let mut state = ObserverState::default();
        let frames = [
            r#"{"type":"connected","connection_id":"conn","message_id":0}"#,
            r#"{"type":"subscribed","connection_id":"conn","message_id":1,"channel":"v4_subaccounts","id":"dydx1test/0","contents":{}}"#,
            r#"{"type":"channel_data","version":"1.0.0","connection_id":"conn","message_id":3,"channel":"v4_subaccounts","id":"dydx1test/0","contents":{"orders":[{}]}}"#,
            r#"{"type":"subscribed","connection_id":"conn","message_id":2,"channel":"v4_block_height","id":"v4_block_height","contents":{"height":"100","time":"2026-10-31T00:00:00Z"}}"#,
        ];
        for (index, frame) in frames.iter().enumerate() {
            let seq = index as u64 + 1;
            assert!(state.reserve(1, seq));
            state.finish(1, seq, &Message::Text((*frame).into()), "dydx1test/0");
            if index == 2 {
                // 订阅确认尚未补齐时，即使账户更新已收到也不能通过屏障。
                assert_eq!(state.cursor(1, ConnectionMode::Active as u8), None);
            }
        }
        assert_eq!(state.cursor(1, ConnectionMode::Active as u8), Some((1, 2)));
    }

    #[test]
    fn invalid_block_height_never_establishes_liveness() {
        assert!(!valid_block_contents(Some(&serde_json::json!({})), true));
        assert!(!valid_block_contents(
            Some(&serde_json::json!({"height":"0", "time":"2026-10-31T00:00:00Z"})),
            true
        ));
        assert!(!valid_block_contents(
            Some(&serde_json::json!({"blockHeight":"100", "time":"invalid"})),
            false
        ));
        assert!(valid_block_contents(
            Some(&serde_json::json!({"blockHeight":"100", "time":"2026-10-31T00:00:00Z"})),
            false
        ));
    }

    #[test]
    fn unknown_version_and_inconsistent_batch_shape_fail_closed() {
        let mut state = ObserverState::default();
        state.subscribed = true;
        for frame in [
            serde_json::json!({"type":"channel_data", "message_id":1, "channel":"v4_subaccounts", "id":"dydx1test/0", "contents":{"blockHeight":"1"}}),
            serde_json::json!({"type":"channel_data", "message_id":1, "version":"2.0.0", "channel":"v4_subaccounts", "id":"dydx1test/0", "contents":{"blockHeight":"1"}}),
            serde_json::json!({"type":"channel_data", "message_id":1, "version":"1.0.0", "channel":"v4_subaccounts", "id":"dydx1test/0", "contents":[]}),
            serde_json::json!({"type":"channel_batch_data", "message_id":1, "version":"1.0.0", "channel":"v4_subaccounts", "id":"dydx1test/0", "contents":{"blockHeight":"1"}}),
        ] {
            assert!(!state.accept_ordered_value(&frame, "dydx1test/0"));
        }
    }

    #[test]
    fn unknown_account_schema_never_becomes_an_empty_change() {
        assert_eq!(
            account_contents_changed(&serde_json::json!({"unknownField": {}})),
            None
        );
        assert_eq!(
            account_contents_changed(&serde_json::json!({"transfers": []})),
            None
        );
        assert_eq!(
            account_contents_changed(&serde_json::json!({"orders": "bad"})),
            None
        );
        assert_eq!(
            account_contents_changed(&serde_json::json!({"orders": [], "blockHeight": "101"})),
            Some(false)
        );
        assert_eq!(
            account_contents_changed(&serde_json::json!({"fills": [{}]})),
            Some(true)
        );
    }

    #[tokio::test]
    async fn ready_frame_and_eof_are_processed_before_barrier() {
        let (tx, mut requests) = tokio::sync::mpsc::channel::<BarrierResponse>(1);
        let (response, _received) = tokio::sync::oneshot::channel();
        tx.send(response).await.unwrap();
        let mut checks = tokio::time::interval(Duration::from_secs(60));
        checks.tick().await;
        let mut reader = futures_util::stream::iter([7_u8]);
        assert!(matches!(
            next_input(&mut reader, &mut checks, &mut requests).await,
            ObserverInput::Frame(Some(7))
        ));
        // reader 已到 EOF 时不能先返回排队中的有效 barrier。
        assert!(matches!(
            next_input(&mut reader, &mut checks, &mut requests).await,
            ObserverInput::Frame(None)
        ));
    }

    #[tokio::test]
    async fn barrier_timeout_permanently_invalidates_and_cancel_is_not_success() {
        let (response, received) = tokio::sync::oneshot::channel();
        let failed = Arc::new(AtomicBool::new(false));
        let state = Arc::new(Mutex::new(ObserverState::default()));
        assert_eq!(
            wait_barrier(
                received,
                failed.clone(),
                state.clone(),
                Duration::from_millis(1)
            )
            .await,
            None
        );
        assert!(failed.load(Ordering::Acquire));
        assert!(state.lock().unwrap().invalid);
        // 调用者取消后，reader 的 oneshot 响应不得变成其他请求的成功响应。
        assert!(response.send(Some((1, 1))).is_err());
    }
}
