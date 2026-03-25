#![cfg_attr(target_os = "windows", windows_subsystem = "windows")]

use std::time::Duration;

use anyhow::Result;
use compio::{runtime::spawn, time::interval};
use vl_client_core::{
    ChatMessage, ClientController, CoreEvent, MessageAuthor, SessionPhase, SessionSnapshot,
    TransferDirection, TransferProgress,
};
use vl_protocol::{DisconnectReason, FileOffer};
use winio::prelude::*;

const TICK_INTERVAL: Duration = Duration::from_millis(100);
const LOG_CAPACITY: usize = 240;

fn run() -> Result<()> {
    App::new("dev.foxloop.virtual-link")?.run_until_event::<MainModel>(())
}

fn main() {
    if let Err(error) = run() {
        eprintln!("{error:#}");
        std::process::exit(1);
    }
}

struct MainModel {
    window: Child<Window>,
    title_label: Child<Label>,
    subtitle_label: Child<Label>,
    server_label: Child<Label>,
    server_input: Child<Edit>,
    host_button: Child<Button>,
    room_input_label: Child<Label>,
    room_input: Child<Edit>,
    join_button: Child<Button>,
    disconnect_button: Child<Button>,
    session_label: Child<Label>,
    room_label: Child<Label>,
    offers_label: Child<Label>,
    offers_list: Child<ListBox>,
    accept_button: Child<Button>,
    reject_button: Child<Button>,
    progress_label: Child<Label>,
    progress_bar: Child<Progress>,
    transcript_box: Child<TextBox>,
    message_input: Child<Edit>,
    send_button: Child<Button>,
    send_file_button: Child<Button>,
    controller: ClientController,
    session: SessionSnapshot,
    pending_offers: Vec<FileOffer>,
    selected_offer: Option<usize>,
    log_lines: Vec<String>,
    progress: Option<TransferProgress>,
}

#[derive(Debug)]
enum MainMessage {
    Noop,
    Close,
    Redraw,
    Tick,
    ConnectHost,
    JoinRoom,
    Disconnect,
    SendChat,
    ChooseFile,
    AcceptOffer,
    RejectOffer,
    OfferSelected,
}

impl Component for MainModel {
    type Error = anyhow::Error;
    type Event = ();
    type Init<'a> = ();
    type Message = MainMessage;

    async fn init(_init: Self::Init<'_>, sender: &ComponentSender<Self>) -> Result<Self> {
        init! {
            window: Window = (()) => {
                text: "Virtual Link",
                size: Size::new(1180.0, 760.0),
                loc: {
                    let monitors = Monitor::all()?;
                    let region = monitors[0].client_scaled();
                    region.origin + region.size / 2.0 - window.size()? / 2.0
                },
            },
            title_label: Label = (&window) => {
                text: "Virtual Link",
            },
            subtitle_label: Label = (&window) => {
                text: "课堂实验版中继通道",
            },
            server_label: Label = (&window) => {
                text: "服务器",
                halign: HAlign::Right,
            },
            server_input: Edit = (&window) => {
                text: "ws://127.0.0.1:9000",
            },
            host_button: Button = (&window) => {
                text: "创建通道",
            },
            room_input_label: Label = (&window) => {
                text: "随机码",
                halign: HAlign::Right,
            },
            room_input: Edit = (&window),
            join_button: Button = (&window) => {
                text: "加入通道",
            },
            disconnect_button: Button = (&window) => {
                text: "断开",
            },
            session_label: Label = (&window) => {
                text: "状态：未连接",
            },
            room_label: Label = (&window) => {
                text: "当前通道：-",
            },
            offers_label: Label = (&window) => {
                text: "待接收文件",
            },
            offers_list: ListBox = (&window),
            accept_button: Button = (&window) => {
                text: "接收并保存",
            },
            reject_button: Button = (&window) => {
                text: "拒绝文件",
            },
            progress_label: Label = (&window) => {
                text: "暂无传输",
            },
            progress_bar: Progress = (&window) => {
                minimum: 0,
                maximum: 1,
                pos: 0,
                indeterminate: false,
            },
            transcript_box: TextBox = (&window) => {
                text: "欢迎使用 Virtual Link\n点击创建通道或加入通道开始连接。",
                readonly: true,
            },
            message_input: Edit = (&window),
            send_button: Button = (&window) => {
                text: "发送消息",
            },
            send_file_button: Button = (&window) => {
                text: "发送文件",
            },
        }

        #[cfg(windows)]
        window.set_backdrop(Backdrop::Mica)?;
        #[cfg(target_os = "macos")]
        window.set_vibrancy(Some(Vibrancy::WindowBackground))?;

        let timer_sender = sender.clone();
        spawn(async move {
            let mut ticker = interval(TICK_INTERVAL);
            loop {
                ticker.tick().await;
                timer_sender.post(MainMessage::Tick);
            }
        })
        .detach();

        window.show()?;

        let mut model = Self {
            window,
            title_label,
            subtitle_label,
            server_label,
            server_input,
            host_button,
            room_input_label,
            room_input,
            join_button,
            disconnect_button,
            session_label,
            room_label,
            offers_label,
            offers_list,
            accept_button,
            reject_button,
            progress_label,
            progress_bar,
            transcript_box,
            message_input,
            send_button,
            send_file_button,
            controller: ClientController::spawn(),
            session: SessionSnapshot::default(),
            pending_offers: Vec::new(),
            selected_offer: None,
            log_lines: vec![
                "欢迎使用 Virtual Link".to_string(),
                "点击创建通道或加入通道开始连接。".to_string(),
            ],
            progress: None,
        };
        model.refresh_ui()?;
        Ok(model)
    }

    async fn start(&mut self, sender: &ComponentSender<Self>) -> ! {
        start! {
            sender, default: MainMessage::Noop,
            self.window => {
                WindowEvent::Close => MainMessage::Close,
                WindowEvent::Resize | WindowEvent::ThemeChanged => MainMessage::Redraw,
            },
            self.host_button => {
                ButtonEvent::Click => MainMessage::ConnectHost,
            },
            self.join_button => {
                ButtonEvent::Click => MainMessage::JoinRoom,
            },
            self.disconnect_button => {
                ButtonEvent::Click => MainMessage::Disconnect,
            },
            self.send_button => {
                ButtonEvent::Click => MainMessage::SendChat,
            },
            self.send_file_button => {
                ButtonEvent::Click => MainMessage::ChooseFile,
            },
            self.accept_button => {
                ButtonEvent::Click => MainMessage::AcceptOffer,
            },
            self.reject_button => {
                ButtonEvent::Click => MainMessage::RejectOffer,
            },
            self.offers_list => {
                ListBoxEvent::Select => MainMessage::OfferSelected,
            },
        }
    }

    async fn update_children(&mut self) -> Result<bool> {
        update_children!(
            self.window,
            self.title_label,
            self.subtitle_label,
            self.server_label,
            self.server_input,
            self.host_button,
            self.room_input_label,
            self.room_input,
            self.join_button,
            self.disconnect_button,
            self.session_label,
            self.room_label,
            self.offers_label,
            self.offers_list,
            self.accept_button,
            self.reject_button,
            self.progress_label,
            self.progress_bar,
            self.transcript_box,
            self.message_input,
            self.send_button,
            self.send_file_button
        )
    }

    async fn update(
        &mut self,
        message: Self::Message,
        sender: &ComponentSender<Self>,
    ) -> Result<bool> {
        match message {
            MainMessage::Noop => Ok(false),
            MainMessage::Close => {
                let _ = self.controller.disconnect();
                sender.output(());
                Ok(false)
            }
            MainMessage::Redraw => Ok(true),
            MainMessage::Tick => {
                let changed = self.drain_events()?;
                Ok(changed)
            }
            MainMessage::ConnectHost => {
                let server_url = self.server_input.text()?;
                self.controller.connect_host(server_url.clone())?;
                self.append_log(format!("正在连接服务器：{}", server_url.trim()));
                self.refresh_ui()?;
                Ok(true)
            }
            MainMessage::JoinRoom => {
                let server_url = self.server_input.text()?;
                let room_code = self.room_input.text()?;
                self.controller
                    .join_room(server_url.clone(), room_code.as_str())?;
                self.append_log(format!("正在加入通道：{}", room_code.trim()));
                self.refresh_ui()?;
                Ok(true)
            }
            MainMessage::Disconnect => {
                self.controller.disconnect()?;
                self.append_log("已请求断开连接");
                self.refresh_ui()?;
                Ok(true)
            }
            MainMessage::SendChat => {
                let text = self.message_input.text()?;
                self.controller.send_chat(text.as_str())?;
                self.message_input.set_text("")?;
                Ok(true)
            }
            MainMessage::ChooseFile => {
                if let Some(path) = FileBox::new()
                    .title("选择要发送的文件")
                    .add_filter(("全部文件", "*.*"))
                    .open(&self.window)
                    .await?
                {
                    self.controller.send_file(path)?;
                }
                Ok(false)
            }
            MainMessage::AcceptOffer => {
                let Some(index) = self.selected_offer else {
                    self.append_log("请先选中一个待接收文件");
                    self.refresh_ui()?;
                    return Ok(true);
                };
                let offer = self.pending_offers[index].clone();
                if let Some(path) = FileBox::new()
                    .title("保存接收文件")
                    .filename(&offer.name)
                    .save(&self.window)
                    .await?
                {
                    self.controller
                        .accept_incoming_file(offer.transfer_id, path)?;
                    self.pending_offers.remove(index);
                    self.selected_offer = None;
                    self.sync_offer_list()?;
                    self.refresh_ui()?;
                    return Ok(true);
                }
                Ok(false)
            }
            MainMessage::RejectOffer => {
                let Some(index) = self.selected_offer else {
                    self.append_log("请先选中一个待接收文件");
                    self.refresh_ui()?;
                    return Ok(true);
                };
                let offer = self.pending_offers[index].clone();
                self.controller.reject_incoming_file(offer.transfer_id)?;
                self.pending_offers.remove(index);
                self.selected_offer = None;
                self.sync_offer_list()?;
                self.refresh_ui()?;
                Ok(true)
            }
            MainMessage::OfferSelected => {
                self.selected_offer = self.current_offer_selection()?;
                self.refresh_ui()?;
                Ok(false)
            }
        }
    }

    fn render(&mut self, _sender: &ComponentSender<Self>) -> Result<()> {
        let csize = self.window.client_size()?;
        let margin = Margin::new_all_same(6.0);

        let mut left_panel = layout! {
            StackPanel::new(Orient::Vertical),
            self.title_label       => { margin: margin },
            self.subtitle_label    => { margin: margin },
            self.server_label      => { margin: margin },
            self.server_input      => { margin: margin },
            self.host_button       => { margin: margin },
            self.room_input_label  => { margin: margin },
            self.room_input        => { margin: margin },
            self.join_button       => { margin: margin },
            self.disconnect_button => { margin: margin },
            self.session_label     => { margin: margin },
            self.room_label        => { margin: margin },
            self.offers_label      => { margin: margin },
            self.offers_list       => { margin: margin, height: 170.0 },
            self.accept_button     => { margin: margin },
            self.reject_button     => { margin: margin },
            self.progress_label    => { margin: margin },
            self.progress_bar      => { margin: margin },
        };

        let mut composer_panel = layout! {
            StackPanel::new(Orient::Horizontal),
            self.message_input   => { margin: margin, grow: true },
            self.send_button     => { margin: margin },
            self.send_file_button => { margin: margin },
        };

        let mut right_panel = layout! {
            StackPanel::new(Orient::Vertical),
            self.transcript_box => { margin: margin, grow: true },
            composer_panel,
        };

        let mut root = layout! {
            Grid::from_str("360,1*", "1*").unwrap(),
            left_panel  => { column: 0, row: 0, margin: Margin::new_all_same(10.0) },
            right_panel => { column: 1, row: 0, margin: Margin::new_all_same(10.0) },
        };
        root.set_size(csize)?;
        Ok(())
    }
}

impl MainModel {
    fn drain_events(&mut self) -> Result<bool> {
        let mut changed = false;
        while let Some(event) = self.controller.try_recv() {
            changed |= self.apply_event(event)?;
        }
        Ok(changed)
    }

    fn apply_event(&mut self, event: CoreEvent) -> Result<bool> {
        match event {
            CoreEvent::SessionChanged(snapshot) => {
                self.session = snapshot;
                self.refresh_ui()?;
                Ok(true)
            }
            CoreEvent::ChatReceived(message) => {
                self.append_chat(message);
                self.refresh_ui()?;
                Ok(true)
            }
            CoreEvent::IncomingFileOffer { from, offer } => {
                self.append_log(format!(
                    "收到来自{}的文件请求：{} ({} B)",
                    peer_role_text(from),
                    offer.name,
                    offer.size
                ));
                self.pending_offers.push(offer);
                self.sync_offer_list()?;
                self.refresh_ui()?;
                Ok(true)
            }
            CoreEvent::TransferProgress(progress) => {
                self.progress = Some(progress);
                self.refresh_ui()?;
                Ok(true)
            }
            CoreEvent::TransferFinished {
                name,
                path,
                direction,
                ..
            } => {
                self.append_log(format!(
                    "{}完成：{} -> {}",
                    transfer_direction_text(direction),
                    name,
                    path.display()
                ));
                self.progress = None;
                self.refresh_ui()?;
                Ok(true)
            }
            CoreEvent::Info(message) => {
                self.append_log(message);
                self.refresh_ui()?;
                Ok(true)
            }
            CoreEvent::Error(message) => {
                self.append_log(format!("错误：{message}"));
                self.refresh_ui()?;
                Ok(true)
            }
            CoreEvent::Disconnected(reason) => {
                self.append_log(format!("连接已断开：{}", disconnect_reason_text(reason)));
                self.pending_offers.clear();
                self.selected_offer = None;
                self.progress = None;
                self.sync_offer_list()?;
                self.refresh_ui()?;
                Ok(true)
            }
        }
    }

    fn append_chat(&mut self, message: ChatMessage) {
        let prefix = match message.author {
            MessageAuthor::Local => "本地",
            MessageAuthor::Remote(role) => peer_role_text(role),
        };
        self.append_log(format!("[{}] {}", prefix, message.text));
    }

    fn append_log(&mut self, line: impl Into<String>) {
        self.log_lines.push(line.into());
        if self.log_lines.len() > LOG_CAPACITY {
            let overflow = self.log_lines.len() - LOG_CAPACITY;
            self.log_lines.drain(0..overflow);
        }
    }

    fn sync_offer_list(&mut self) -> Result<()> {
        self.offers_list.set_items(
            self.pending_offers
                .iter()
                .map(|offer| format!("{} ({} B)", offer.name, offer.size)),
        )?;
        if let Some(index) = self
            .selected_offer
            .filter(|index| *index < self.pending_offers.len())
        {
            self.offers_list.set_selected(index, true)?;
        }
        Ok(())
    }

    fn current_offer_selection(&self) -> Result<Option<usize>> {
        for index in 0..self.pending_offers.len() {
            if self.offers_list.is_selected(index)? {
                return Ok(Some(index));
            }
        }
        Ok(None)
    }

    fn refresh_ui(&mut self) -> Result<()> {
        self.transcript_box.set_text(self.log_lines.join("\n"))?;

        let status_text = match self.session.phase {
            SessionPhase::Idle => "状态：未连接".to_string(),
            SessionPhase::Connecting => "状态：正在连接服务器".to_string(),
            SessionPhase::WaitingForPeer => "状态：已连到服务器，等待另一端".to_string(),
            SessionPhase::Ready => "状态：双端已连通".to_string(),
        };
        self.session_label.set_text(status_text)?;
        self.room_label.set_text(format!(
            "当前通道：{}",
            self.session.code.as_deref().unwrap_or("-")
        ))?;

        let can_connect = matches!(self.session.phase, SessionPhase::Idle);
        let can_chat = matches!(self.session.phase, SessionPhase::Ready);
        self.server_input.set_readonly(!can_connect)?;
        self.room_input.set_readonly(!can_connect)?;
        self.host_button.set_enabled(can_connect)?;
        self.join_button.set_enabled(can_connect)?;
        self.disconnect_button.set_enabled(!can_connect)?;
        self.send_button.set_enabled(can_chat)?;
        self.send_file_button.set_enabled(can_chat)?;

        let can_decide_offer = self.selected_offer.is_some();
        self.accept_button.set_enabled(can_decide_offer)?;
        self.reject_button.set_enabled(can_decide_offer)?;

        if let Some(progress) = &self.progress {
            let total = progress.total.max(1);
            let transferred = progress.transferred.min(total);
            self.progress_label.set_text(format!(
                "{}：{} / {} B",
                transfer_direction_text(progress.direction),
                transferred,
                total
            ))?;
            self.progress_bar.set_indeterminate(false)?;
            self.progress_bar.set_maximum(total as usize)?;
            self.progress_bar.set_pos(transferred as usize)?;
        } else {
            self.progress_label.set_text("暂无传输")?;
            self.progress_bar.set_indeterminate(false)?;
            self.progress_bar.set_maximum(1)?;
            self.progress_bar.set_pos(0)?;
        }

        Ok(())
    }
}

fn peer_role_text(role: vl_protocol::PeerRole) -> &'static str {
    match role {
        vl_protocol::PeerRole::Host => "内网端",
        vl_protocol::PeerRole::Guest => "外网端",
    }
}

fn transfer_direction_text(direction: TransferDirection) -> &'static str {
    match direction {
        TransferDirection::Upload => "发送中",
        TransferDirection::Download => "接收中",
    }
}

fn disconnect_reason_text(reason: DisconnectReason) -> &'static str {
    match reason {
        DisconnectReason::ClosedByPeer => "对端主动关闭",
        DisconnectReason::InvalidCode => "随机码无效",
        DisconnectReason::RoomExpired => "通道已过期",
        DisconnectReason::RoomFull => "通道已满",
        DisconnectReason::ServerShutdown => "服务器已关闭",
        DisconnectReason::ProtocolError => "协议错误",
        DisconnectReason::TransportError => "网络连接中断",
    }
}
