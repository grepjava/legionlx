//! What the person looks at and what their keys do: the tabs, the rows of
//! each, and the requests keys make.

use std::collections::BTreeMap;

use legion_api::data::DataSpec;
use legion_api::job::{CronJobStatus, JobState, JobStatus};
use legion_api::node::{NodeSpec, NodeState, NodeStatus};
use legion_api::replication::SeedPhase;
use legion_api::route::{BackendProtocol, RouteSpec};
use legion_api::service::{ServiceStatus, UpdateState};
use legion_api::task::{TaskSpec, TaskState};
use legion_api::volume::{VolumeSpec, VolumeStatus};
use legion_api::{Kind, Object};
use ratatui::crossterm::event::{
    KeyCode, KeyEvent, KeyModifiers, MouseButton, MouseEvent, MouseEventKind,
};
use ratatui::layout::Rect;
use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};
use serde::Deserialize;

use super::draw::{BAD, OK, WARN, bytes, dimmed, fg, meter, trim};
use super::logs::Logs;
use super::model::{Key, Model, containers, key, kind_word, owner, spec, status, task_state, word};
use super::shell::{self, Shell};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tab {
    Nodes,
    Workloads,
    Tasks,
    Storage,
    Network,
    Config,
    Log,
    Activity,
}

pub(super) const TABS: [Tab; 8] = [
    Tab::Nodes,
    Tab::Workloads,
    Tab::Tasks,
    Tab::Storage,
    Tab::Network,
    Tab::Config,
    Tab::Log,
    Tab::Activity,
];

impl Tab {
    pub(super) fn title(self) -> &'static str {
        match self {
            Tab::Nodes => "Nodes",
            Tab::Workloads => "Workloads",
            Tab::Tasks => "Tasks",
            Tab::Storage => "Storage",
            Tab::Network => "Network",
            Tab::Config => "Config",
            Tab::Log => "Changes",
            Tab::Activity => "Activity",
        }
    }

    /// The kinds it lists.
    pub(super) fn kinds(self) -> &'static [Kind] {
        match self {
            Tab::Nodes => &[Kind::Node],
            Tab::Workloads => &[
                Kind::Service,
                Kind::Job,
                Kind::CronJob,
                Kind::Build,
                Kind::GitRepo,
            ],
            Tab::Tasks => &[Kind::Task],
            Tab::Storage => &[Kind::Volume],
            Tab::Network => &[Kind::Route, Kind::NetworkPolicy],
            Tab::Config => &[
                Kind::Namespace,
                Kind::Secret,
                Kind::Config,
                Kind::RoleBinding,
                Kind::ImagePolicy,
                Kind::AlertReceiver,
                Kind::LogSink,
            ],
            Tab::Log | Tab::Activity => &[],
        }
    }

    pub(super) fn header(self) -> &'static [&'static str] {
        match self {
            Tab::Nodes => &[
                "NAME", "STATE", "AVAIL", "ROLE", "TASKS", "CPU", "MEMORY", "LOAD", "POOLS",
                "LABELS",
            ],
            Tab::Workloads => &[
                "NAMESPACE",
                "NAME",
                "KIND",
                "TASKS",
                "STATE",
                "CPU",
                "MEMORY",
                "IMAGES",
            ],
            Tab::Tasks => &[
                "NAMESPACE",
                "NAME",
                "NODE",
                "STATE",
                "READY",
                "RESTARTS",
                "CPU",
                "MEMORY",
                "IP",
                "JID",
                "MESSAGE",
            ],
            Tab::Storage => &[
                "NAMESPACE",
                "NAME",
                "DRIVER",
                "MODE",
                "USED/SIZE",
                "NODE",
                "USED BY",
                "REPLICA",
                "MIGRATION",
            ],
            Tab::Network => &["NAMESPACE", "NAME", "KIND", "WHAT"],
            Tab::Config => &["NAMESPACE", "NAME", "KIND", "WHAT"],
            Tab::Log => &["TIME (UTC)", "CHANGE"],
            Tab::Activity => &crate::activity::HEADER,
        }
    }
}

/// A panel of the stack, as ISPF shows them: one at a time, Enter opens
/// the next over it, F3 goes back to the one under it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Panel {
    /// The options: the graphs and the lists, by number.
    Menu,
    /// The cluster's CPU, memory, ZFS and network, graphed large.
    Graphs,
    /// A tab's list; the tasks may be of one node or workload.
    List { tab: Tab, focus: Option<Focus> },
    /// An object, field by field, scrolled this far.
    Detail { key: Key, scroll: u16 },
    /// Logs followed, a command's output or a shell.
    Pane,
}

/// Column sorting mode for tables.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SortCol {
    #[default]
    Default,
    Cpu,
    Memory,
    State,
    Name,
}

impl SortCol {
    pub(super) fn next(self) -> Self {
        match self {
            SortCol::Default => SortCol::Cpu,
            SortCol::Cpu => SortCol::Memory,
            SortCol::Memory => SortCol::State,
            SortCol::State => SortCol::Name,
            SortCol::Name => SortCol::Default,
        }
    }

    pub(super) fn prev(self) -> Self {
        match self {
            SortCol::Default => SortCol::Name,
            SortCol::Cpu => SortCol::Default,
            SortCol::Memory => SortCol::Cpu,
            SortCol::State => SortCol::Memory,
            SortCol::Name => SortCol::State,
        }
    }

    pub(super) fn label(self) -> &'static str {
        match self {
            SortCol::Default => "default",
            SortCol::Cpu => "cpu",
            SortCol::Memory => "mem",
            SortCol::State => "state",
            SortCol::Name => "name",
        }
    }
}

const POLL_STEPS: [u64; 4] = [1000, 2000, 5000, 10000];

/// Which tasks the task list shows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Focus {
    Node(String),
    /// A service or Job: its kind, namespace and name.
    Owner(Kind, String, String),
}

/// What the person asked for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Request {
    /// `drain`, `pause` or `active`.
    Availability {
        node: String,
        to: &'static str,
    },
    /// Sets a label, or removes it (`None`).
    Label {
        node: String,
        key: String,
        value: Option<String>,
    },
    Scale {
        namespace: String,
        service: String,
        replicas: u32,
    },
    Rollback {
        namespace: String,
        service: String,
    },
    /// New tasks on the same spec (`legion restart`).
    Restart {
        namespace: String,
        service: String,
    },
    /// A run of a cron job now (`legion cronjob run`).
    RunNow {
        namespace: String,
        cron_job: String,
    },
    /// Trigger an immediate reconciliation of a GitRepo (`legion gitrepo sync`).
    SyncGitRepo {
        namespace: String,
        name: String,
    },
    /// Suspend or resume a GitRepo (`legion gitrepo suspend|resume`).
    SuspendGitRepo {
        namespace: String,
        name: String,
        suspend: bool,
    },
    /// An object's events, followed in the pane (`legion events -w`).
    Events {
        kind: Kind,
        namespace: String,
        name: String,
    },
    /// The alerts, followed in the pane (`legion alerts -w`).
    Alerts,
    Suspend {
        namespace: String,
        cron_job: String,
        suspend: bool,
    },
    /// A service stopped (`legion stop`) or started again.
    Stop {
        namespace: String,
        service: String,
        stop: bool,
    },
    /// A service paused (`legion pause`) or resumed.
    Pause {
        namespace: String,
        service: String,
        pause: bool,
    },
    Move {
        namespace: String,
        volume: String,
        node: String,
    },
    Delete {
        kind: Kind,
        namespace: String,
        name: String,
    },
    /// Of a task, or a service's or Job's (the CLI picks a task).
    Logs {
        namespace: String,
        name: String,
        container: Option<String>,
    },
    /// Multiplexed logs across all running tasks of a Service or Job.
    ServiceLogs {
        namespace: String,
        kind: Kind,
        name: String,
    },
    Exec {
        namespace: String,
        task: String,
        container: Option<String>,
    },
    /// Typing for the shell shown.
    Input(Vec<u8>),
    /// A `legion` command, its output in the pane (`:`, and the keys that
    /// stand for one).
    Run {
        args: Vec<String>,
    },
    /// The object edited in `$EDITOR`, then applied over the version read.
    Edit {
        key: Key,
    },
    /// One letter's requests for every row marked, asked once.
    Batch(Vec<Request>),
}

impl Request {
    /// The requests to make: a batch's each, else this one.
    pub(super) fn flatten(self) -> Vec<Request> {
        match self {
            Request::Batch(all) => all,
            one => vec![one],
        }
    }

    /// Whether it changes an object and says so in a line, so that it
    /// may be made for many rows at once; logs, shells, events, commands
    /// and edits open one at a time.
    fn batched(&self) -> bool {
        matches!(
            self,
            Request::Availability { .. }
                | Request::Rollback { .. }
                | Request::Restart { .. }
                | Request::RunNow { .. }
                | Request::SyncGitRepo { .. }
                | Request::SuspendGitRepo { .. }
                | Request::Suspend { .. }
                | Request::Stop { .. }
                | Request::Pause { .. }
                | Request::Delete { .. }
        )
    }
}

/// What a kind's letters do, for the Actions menu and the message line.
pub(super) fn actions(kind: Kind) -> &'static [(char, &'static str)] {
    match kind {
        Kind::Node => &[
            ('d', "Drain"),
            ('p', "Pause"),
            ('a', "Activate"),
            ('L', "Label"),
            ('c', "Scrub schedule"),
            ('n', "Scrub now"),
            ('X', "Pool errors seen"),
            ('I', "Images"),
            ('e', "Events"),
            ('E', "Edit"),
            ('D', "Delete"),
        ],
        Kind::Service => &[
            ('s', "Scale"),
            ('r', "Roll back"),
            ('R', "Restart"),
            ('o', "Stop or start"),
            ('P', "Pause or resume"),
            ('l', "Logs"),
            ('L', "Logs of all tasks"),
            ('e', "Events"),
            ('E', "Edit"),
            ('D', "Delete"),
        ],
        Kind::Job => &[
            ('l', "Logs"),
            ('L', "Logs of all tasks"),
            ('e', "Events"),
            ('E', "Edit"),
            ('D', "Delete"),
        ],
        Kind::CronJob => &[
            ('n', "Run now"),
            ('u', "Suspend or resume"),
            ('E', "Edit"),
            ('D', "Delete"),
        ],
        Kind::Build => &[
            ('l', "Log"),
            ('e', "Events"),
            ('E', "Edit"),
            ('D', "Delete"),
        ],
        Kind::GitRepo => &[
            ('s', "Sync now"),
            ('u', "Suspend or resume"),
            ('e', "Events"),
            ('E', "Edit"),
            ('D', "Delete"),
        ],
        Kind::Task => &[
            ('l', "Logs"),
            ('x', "Shell"),
            ('f', "Files"),
            ('e', "Events"),
            ('E', "Edit"),
            ('D', "Delete"),
        ],
        Kind::Volume => &[
            ('m', "Move"),
            ('p', "Promote replica"),
            ('N', "Snapshots"),
            ('B', "Back up"),
            ('e', "Events"),
            ('E', "Edit"),
            ('D', "Delete"),
        ],
        _ => &[('E', "Edit"), ('D', "Delete")],
    }
}

/// The action bar's menus, F10 opening the first.
pub(super) const BAR: [&str; 5] = ["Actions", "View", "Go", "Cluster", "Help"];

/// Where each of the action bar's menus starts on the first line.
pub(super) fn bar_x(menu: usize) -> u16 {
    BAR[..menu].iter().map(|t| t.len() as u16 + 2).sum::<u16>() + 1
}

/// An item of a pulldown: what it says, and the key it stands for.
pub(super) struct Item {
    pub(super) key: String,
    pub(super) label: String,
    code: KeyCode,
}

fn item(key: &str, label: &str, code: KeyCode) -> Item {
    Item {
        key: key.to_owned(),
        label: label.to_owned(),
        code,
    }
}

/// What an Actions pulldown says with nothing selected.
pub(super) const PULLDOWN_EMPTY: &str = "Nothing selected to act on";

/// The menu options: the graphs, then the lists.
pub(super) const OPTIONS: usize = TABS.len() + 1;

/// The list an option opens; `None`: the graphs.
pub(super) fn option_tab(option: usize) -> Option<Tab> {
    option.checked_sub(1).map(|i| TABS[i])
}

/// The ranges the graphs show, `w` going round them: the polls, then
/// what the managers kept (up to 30 days).
pub(super) const RANGES: [(i64, &str); 6] = [
    (0, "live"),
    (3_600_000, "1h"),
    (6 * 3_600_000, "6h"),
    (24 * 3_600_000, "24h"),
    (7 * 24 * 3_600_000, "7d"),
    (30 * 24 * 3_600_000, "30d"),
];

/// What the command line asks, as ISPF's does.
pub(super) const COMMAND: &str = "Command ===>";

/// How many command lines Up goes back through.
const COMMANDS_KEPT: usize = 50;

/// A `legion` command, its output to show in the pane.
fn run(args: &[&str]) -> Request {
    Request::Run {
        args: args.iter().map(|a| (*a).to_owned()).collect(),
    }
}

/// The namespace keys that read one act on: the selected object's, the
/// one `legion top -n` shows, or `default`.
fn namespace_of(model: &Model, selected: Option<&Key>) -> String {
    selected
        .map(|(_, ns, _)| ns.clone())
        .filter(|ns| !ns.is_empty())
        .or_else(|| model.namespace.clone())
        .unwrap_or_else(|| "default".to_owned())
}

/// Why a command can't run with its output in the pane: it needs the
/// terminal, keeps running as a server, or acts on the host it runs on.
pub(super) fn refused(command: &str) -> Option<String> {
    Some(match command {
        "top" => "this is legion top".to_owned(),
        "exec" => "x on a task opens a shell here".to_owned(),
        "port-forward" => "it keeps running: run it in another terminal".to_owned(),
        "daemon" | "node-resolver" | "init" | "join" | "local" | "restore" | "unlock" => {
            format!("{command} acts on the host it runs on: run it in a shell there")
        }
        _ => return None,
    })
}

/// A command line's words, split as a shell splits them: on blanks,
/// keeping what is quoted ('…' as it is, "…" with \ escapes) together.
pub(super) fn split_words(line: &str) -> Result<Vec<String>, String> {
    let mut words = Vec::new();
    let mut word: Option<String> = None;
    let mut chars = line.chars();
    while let Some(c) = chars.next() {
        match c {
            c if c.is_whitespace() => {
                if let Some(w) = word.take() {
                    words.push(w);
                }
            }
            '\'' => {
                let w = word.get_or_insert_with(String::new);
                loop {
                    match chars.next() {
                        Some('\'') => break,
                        Some(c) => w.push(c),
                        None => return Err("a ' is not closed".into()),
                    }
                }
            }
            '"' => {
                let w = word.get_or_insert_with(String::new);
                loop {
                    match chars.next() {
                        Some('"') => break,
                        Some('\\') => match chars.next() {
                            Some(c) => w.push(c),
                            None => return Err("a \" is not closed".into()),
                        },
                        Some(c) => w.push(c),
                        None => return Err("a \" is not closed".into()),
                    }
                }
            }
            '\\' => match chars.next() {
                Some(c) => word.get_or_insert_with(String::new).push(c),
                None => return Err("the line ends with \\".into()),
            },
            c => word.get_or_insert_with(String::new).push(c),
        }
    }
    words.extend(word);
    Ok(words)
}

/// What typed text is for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Then {
    Scale {
        namespace: String,
        service: String,
    },
    Move {
        namespace: String,
        volume: String,
    },
    Label {
        node: String,
    },
    /// The name must be typed again.
    Delete {
        kind: Kind,
        namespace: String,
        name: String,
    },
    /// Filters as it is typed; Esc goes back to this.
    Filter {
        before: String,
    },
    /// A `legion` command line.
    Command,
    /// Where a volume's backup is written.
    Backup {
        namespace: String,
        volume: String,
    },
    /// Days between a node's scrubs; none, or 0, for none.
    Scrub {
        node: String,
    },
    /// The Volume's name must be typed again.
    Promote {
        namespace: String,
        volume: String,
    },
}

/// What a chosen container is for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Pick {
    Logs { namespace: String, name: String },
    Exec { namespace: String, task: String },
}

/// A question on the bottom line.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Prompt {
    /// Asked first: `y` does it.
    Confirm(Request, String),
    Input {
        ask: String,
        input: String,
        then: Then,
    },
    Choose {
        ask: String,
        options: Vec<String>,
        pick: Pick,
    },
}

/// What the person looks at.
pub struct View {
    /// The list last opened: the shown one, or the one under the
    /// details shown.
    pub(super) tab: Tab,
    /// The selected row of each tab.
    pub(super) selected: [usize; 8],
    /// Each tab's filter: rows holding the text, in any case.
    pub(super) filter: [String; 8],
    /// Whose tasks that list shows, if it is the tasks of one.
    pub(super) focus: Option<Focus>,
    /// Tasks that ended are listed too.
    pub(super) history: bool,
    /// The panels opened, the menu first; the last is shown.
    pub(super) stack: Vec<Panel>,
    /// The menu's selected option: 0 the graphs, then the lists.
    pub(super) option: usize,
    /// Rows marked, for a letter to act on all of them.
    pub(super) marked: std::collections::BTreeSet<Key>,
    /// The action bar's menu open, and its item selected.
    pub(super) bar: Option<(usize, usize)>,
    /// `mark all` typed: the rows shown are to be marked.
    pub(super) mark_all: bool,
    /// Expand workload → task → jail tree in Workloads.
    pub(super) tree: bool,
    /// Active sort column and direction.
    pub(super) sort: SortCol,
    pub(super) sort_desc: bool,
    /// Live poll interval in milliseconds (`1000`, `2000`, `5000`, `10000`).
    pub(super) poll_ms: u64,
    /// Mouse click & scroll support enabled.
    pub(super) mouse: bool,
    /// Which of [`RANGES`] the graphs show.
    pub(super) range: usize,
    pub(super) prompt: Option<Prompt>,
    /// What came of the last request, or why it was not made.
    pub(super) notice: Option<String>,
    /// An object's YAML over everything, scrolled this far.
    pub(super) yaml: Option<(Key, u16)>,
    pub(super) help: bool,
    /// Logs followed, or a command's output, on the pane panel.
    pub(super) logs: Option<Logs>,
    /// Or a shell there.
    pub(super) shell: Option<Shell>,
    /// The command lines run, oldest first, and how far back Up has gone.
    pub(super) commands: Vec<String>,
    pub(super) recalled: usize,
    pub(super) quit: bool,
}

impl Default for View {
    fn default() -> Self {
        View {
            tab: Tab::Nodes,
            selected: [0; 8],
            filter: Default::default(),
            focus: None,
            history: false,
            stack: vec![Panel::Menu],
            option: 1,
            marked: Default::default(),
            bar: None,
            mark_all: false,
            tree: false,
            sort: SortCol::Default,
            sort_desc: true,
            poll_ms: 5000,
            mouse: false,
            range: 0,
            prompt: None,
            notice: None,
            yaml: None,
            help: false,
            logs: None,
            shell: None,
            commands: Vec::new(),
            recalled: 0,
            quit: false,
        }
    }
}

impl View {
    /// The range the graphs show, in milliseconds; `0`: the polls.
    pub(super) fn range_ms(&self) -> i64 {
        RANGES[self.range].0
    }

    /// Its name: `live`, `7d`.
    pub(super) fn range_name(&self) -> &'static str {
        RANGES[self.range].1
    }

    /// The panel shown.
    pub(super) fn panel(&self) -> &Panel {
        self.stack.last().expect("the menu is never closed")
    }

    /// Opens a panel over the one shown.
    fn open(&mut self, panel: Panel) {
        if let Panel::List { tab, focus } = &panel {
            self.tab = *tab;
            self.focus = focus.clone();
        }
        self.stack.push(panel);
    }

    /// Shows the pane panel, unless it shows already.
    fn open_pane(&mut self) {
        if *self.panel() != Panel::Pane {
            self.open(Panel::Pane);
        }
    }

    /// Goes back to the panel under the one shown: a shell ends, logs
    /// stop. On the menu, F3 leaves.
    fn back(&mut self) {
        if self.stack.len() == 1 {
            return;
        }
        if self.stack.pop() == Some(Panel::Pane) {
            self.logs = None;
            self.shell = None;
        }
        // The list under, if any, is the one acted on again.
        if let Some(Panel::List { tab, focus }) = self
            .stack
            .iter()
            .rev()
            .find(|p| matches!(p, Panel::List { .. }))
        {
            self.tab = *tab;
            self.focus = focus.clone();
        }
    }

    /// Goes to a list from anywhere, as ISPF's `=N` does: over the menu,
    /// all else closed.
    pub(super) fn jump(&mut self, tab: Tab) {
        self.stack.truncate(1);
        self.logs = None;
        self.shell = None;
        self.option = TABS.iter().position(|t| *t == tab).expect("a tab") + 1;
        self.open(Panel::List { tab, focus: None });
    }

    /// Goes to the graphs from anywhere, as `=0` does.
    pub(super) fn graphs(&mut self) {
        self.stack.truncate(1);
        self.logs = None;
        self.shell = None;
        self.option = 0;
        self.open(Panel::Graphs);
    }

    /// Opens what a menu option stands for.
    fn open_option(&mut self, option: usize) {
        self.option = option;
        match option_tab(option) {
            Some(tab) => self.open(Panel::List { tab, focus: None }),
            None => self.open(Panel::Graphs),
        }
    }

    /// The row selected in the list shown, or the object whose details
    /// show.
    pub(super) fn selected_key(&self, model: &Model) -> Option<Key> {
        match self.panel() {
            Panel::List { .. } => {
                let rows = rows(model, self);
                let at = self.selected[self.index()].min(rows.len().saturating_sub(1));
                rows.into_iter().nth(at).and_then(|r| r.key)
            }
            Panel::Detail { key, .. } => Some(key.clone()),
            _ => None,
        }
    }

    /// The action bar's menus as they are now: the Actions of the row
    /// selected, then the rest.
    pub(super) fn menus(&self, model: &Model) -> [Vec<Item>; 5] {
        let char_item = |c: char, label: &str| item(&c.to_string(), label, KeyCode::Char(c));
        let mut acts: Vec<Item> = match self.selected_key(model) {
            Some(key) => actions(key.0)
                .iter()
                .map(|(c, label)| char_item(*c, label))
                .chain([char_item('y', "YAML")])
                .collect(),
            None => Vec::new(),
        };
        if matches!(self.panel(), Panel::List { .. }) {
            acts.push(item("Space", "Mark or unmark the row", KeyCode::Char(' ')));
        }
        let view = vec![
            char_item('/', "Filter the list"),
            char_item('t', "Workload tree"),
            char_item('>', "Sort by the next column"),
            char_item('S', "Sort the other way"),
            char_item('h', "Ended tasks too"),
            char_item('w', "Graphs over a longer range"),
            char_item('+', "Poll faster"),
            char_item('-', "Poll slower"),
            char_item('M', "Mouse on or off"),
        ];
        let mut go = vec![char_item(':', "Command line"), char_item('0', "Graphs")];
        for (i, tab) in TABS.iter().enumerate() {
            let c = char::from(b'1' + i as u8);
            go.push(char_item(c, tab.title()));
        }
        go.push(char_item('A', "Alerts"));
        go.push(item("F3", "Back", KeyCode::F(3)));
        let cluster = vec![
            char_item('H', "Diagnose every node"),
            char_item('W', "Reach of the namespace"),
            char_item('C', "Connections seen"),
            char_item('T', "Topology"),
            char_item('U', "Audit log, a day"),
            char_item('K', "What tasks use"),
        ];
        let help = vec![item("F1", "Keys", KeyCode::F(1)), char_item('q', "Quit")];
        [acts, view, go, cluster, help]
    }

    /// Where a menu's pulldown shows, under its name, on a terminal of
    /// `area`.
    pub(super) fn pulldown_area(&self, model: &Model, menu: usize, area: Rect) -> Rect {
        let items = &self.menus(model)[menu];
        let width = items
            .iter()
            .map(|i| i.label.chars().count() + 11)
            .max()
            .unwrap_or(0)
            .max(PULLDOWN_EMPTY.len() + 4) as u16;
        let height = items.len().max(1) as u16 + 2;
        let width = width.min(area.width);
        let x = bar_x(menu)
            .saturating_sub(1)
            .min(area.right().saturating_sub(width));
        Rect {
            x,
            y: area.y + 1,
            width,
            height: height.min(area.height.saturating_sub(1)),
        }
    }

    /// Keys while a pulldown is open: ←→ between menus, ↑↓ through its
    /// items, Enter does one, Esc or F10 closes it.
    fn bar_key(&mut self, model: &Model, k: KeyEvent) -> Option<Request> {
        let (menu, at) = self.bar?;
        let menus = self.menus(model);
        let last = menus[menu].len().saturating_sub(1);
        self.bar = Some(match k.code {
            KeyCode::Left => ((menu + BAR.len() - 1) % BAR.len(), 0),
            KeyCode::Right | KeyCode::Tab => ((menu + 1) % BAR.len(), 0),
            KeyCode::Down | KeyCode::Char('j') => (menu, (at + 1).min(last)),
            KeyCode::Up | KeyCode::Char('k') => (menu, at.saturating_sub(1)),
            KeyCode::Enter => return self.pick_item(model, menu, at),
            KeyCode::Esc | KeyCode::F(10) | KeyCode::F(12) => {
                self.bar = None;
                return None;
            }
            _ => (menu, at),
        });
        None
    }

    /// Closes the pulldown and does what its item stands for.
    fn pick_item(&mut self, model: &Model, menu: usize, at: usize) -> Option<Request> {
        self.bar = None;
        let code = self.menus(model)[menu].get(at)?.code;
        self.key(model, KeyEvent::new(code, KeyModifiers::NONE))
    }

    /// A letter for every row marked: their requests, asked once; or why
    /// not; `None`: the letter does not act on rows.
    fn act_on_marked(&mut self, c: char, model: &Model) -> Option<Option<Request>> {
        let keys: Vec<Key> = self
            .marked
            .iter()
            .filter(|k| model.get(k).is_some())
            .cloned()
            .collect();
        let mut requests = Vec::new();
        let mut names = Vec::new();
        let mut skipped = 0;
        for key in &keys {
            let made = self.act(c, model, key);
            let asked = self.prompt.take();
            let refused = self.notice.take();
            let request = match (made, asked) {
                (Some(r), None) | (None, Some(Prompt::Confirm(r, _))) => r,
                (None, None) if refused.is_none() => {
                    skipped += 1;
                    continue;
                }
                (None, None) => {
                    skipped += 1;
                    continue;
                }
                _ => {
                    self.notice = Some(format!(
                        "Not done: {c} asks for more than a yes, one row at a time. Esc clears the marks."
                    ));
                    return Some(None);
                }
            };
            if !request.batched() {
                self.notice = Some(format!(
                    "Not done: {c} opens for one row at a time. Esc clears the marks."
                ));
                return Some(None);
            }
            names.push(key.2.clone());
            requests.push(request);
        }
        if requests.is_empty() {
            return None;
        }
        let what = keys
            .first()
            .and_then(|k| actions(k.0).iter().find(|(l, _)| *l == c))
            .map_or(c.to_string(), |(_, label)| (*label).to_owned());
        let mut ask = format!("{what} {} marked: {}?", requests.len(), names.join(", "));
        if skipped > 0 {
            ask = format!("{ask} ({skipped} it does not apply to are left.)");
        }
        self.confirm(Request::Batch(requests), ask);
        Some(None)
    }

    /// A command typed on the command line that `top` itself does, as
    /// ISPF's are: `=N`, `find`, `sort`, `range`, `back`; `None`: one
    /// for `legion`.
    fn top_command(&mut self, line: &str) -> Option<Option<Request>> {
        let words: Vec<&str> = line.split_whitespace().collect();
        let first = words.first()?.to_ascii_lowercase();
        let rest = words.get(1).map(|w| w.to_ascii_lowercase());
        let done = |view: &mut View, notice: String| {
            view.notice = Some(notice);
            Some(None)
        };
        if let Some(to) = first.strip_prefix('=') {
            return match to {
                "" => {
                    self.stack.truncate(1);
                    self.logs = None;
                    self.shell = None;
                    Some(None)
                }
                "0" => {
                    self.graphs();
                    Some(None)
                }
                "x" => {
                    self.quit = true;
                    Some(None)
                }
                n => match n.parse::<usize>() {
                    Ok(n @ 1..=8) => {
                        self.jump(TABS[n - 1]);
                        Some(None)
                    }
                    _ => done(self, format!("Not done: no option {n}; =0 to =8, or =x.")),
                },
            };
        }
        match first.as_str() {
            "find" | "f" | "filter" => {
                if !matches!(self.panel(), Panel::List { .. }) {
                    return done(self, "Not done: find works on a list.".into());
                }
                let i = self.index();
                self.filter[i] = words[1..].join(" ");
                self.selected[i] = 0;
                Some(None)
            }
            "sort" => {
                self.sort = match rest.as_deref() {
                    Some("cpu") => SortCol::Cpu,
                    Some("mem" | "memory") => SortCol::Memory,
                    Some("state") => SortCol::State,
                    Some("name") => SortCol::Name,
                    None | Some("default" | "off") => SortCol::Default,
                    Some(other) => {
                        return done(
                            self,
                            format!(
                                "Not done: sort by cpu, mem, state, name or default, not {other}."
                            ),
                        );
                    }
                };
                match words.get(2).map(|w| w.to_ascii_lowercase()).as_deref() {
                    Some("a" | "asc" | "up") => self.sort_desc = false,
                    Some("d" | "desc" | "down") => self.sort_desc = true,
                    _ => {}
                }
                Some(None)
            }
            "range" => match RANGES
                .iter()
                .position(|(_, name)| Some(*name) == rest.as_deref())
            {
                Some(at) => {
                    self.range = at;
                    Some(None)
                }
                None => done(self, "Not done: range live, 1h, 6h, 24h, 7d or 30d.".into()),
            },
            "poll" => {
                let ms = rest
                    .as_deref()
                    .map(|r| r.trim_end_matches('s'))
                    .and_then(|r| r.parse::<u64>().ok())
                    .map(|s| s * 1000)
                    .filter(|ms| POLL_STEPS.contains(ms));
                match ms {
                    Some(ms) => {
                        self.poll_ms = ms;
                        Some(None)
                    }
                    None => done(self, "Not done: poll 1s, 2s, 5s or 10s.".into()),
                }
            }
            "tree" => {
                self.tree = !self.tree;
                Some(None)
            }
            "ended" => {
                self.history = !self.history;
                Some(None)
            }
            "back" | "end" => {
                self.back();
                Some(None)
            }
            "menu" => self.top_command("="),
            "graphs" => self.top_command("=0"),
            "exit" | "quit" => self.top_command("=x"),
            "help" if rest.is_none() => {
                self.help = true;
                Some(None)
            }
            "colors" | "colours" => {
                let bits = match rest.as_deref() {
                    Some("24bit" | "truecolor" | "24") => 24,
                    Some("256") => 8,
                    Some("16") => 4,
                    _ => return done(self, "Not done: colors 24bit, 256 or 16.".into()),
                };
                super::draw::set_depth(bits);
                Some(None)
            }
            "unmark" => {
                self.marked.clear();
                Some(None)
            }
            "mark" if rest.as_deref() == Some("all") => {
                // The rows shown, once the model is at hand.
                self.mark_all = matches!(self.panel(), Panel::List { .. });
                Some(None)
            }
            _ => None,
        }
    }

    /// Starts showing the logs a request asks for, in place of any shown.
    pub(super) fn show_logs(&mut self, request: &Request) {
        match request {
            Request::Logs {
                namespace,
                name,
                container,
            } => {
                let mut of = format!("{namespace}/{name}");
                if let Some(c) = container {
                    of = format!("{of}/{c}");
                }
                self.shell = None;
                self.logs = Some(Logs::new(of));
                return self.open_pane();
            }
            Request::ServiceLogs {
                namespace,
                kind,
                name,
            } => {
                let of = format!("all tasks of {} {namespace}/{name}", kind_word(*kind));
                self.shell = None;
                self.logs = Some(Logs::new(of));
                return self.open_pane();
            }
            _ => {}
        }
        let of = match request {
            Request::Events {
                kind,
                namespace,
                name,
            } if namespace.is_empty() => format!("Events of {} {name}", kind_word(*kind)),
            Request::Events {
                kind,
                namespace,
                name,
            } => format!("Events of {} {namespace}/{name}", kind_word(*kind)),
            Request::Alerts => "Alerts".to_owned(),
            Request::Run { args } => format!("legion {}", args.join(" ")),
            _ => return,
        };
        self.shell = None;
        self.logs = Some(Logs::titled(of));
        self.open_pane();
    }

    /// Starts showing the shell a request asks for, with the keys.
    pub(super) fn show_shell(&mut self, request: &Request) {
        if let Request::Exec {
            namespace,
            task,
            container,
        } = request
        {
            let mut of = format!("{namespace}/{task}");
            if let Some(c) = container {
                of = format!("{of}/{c}");
            }
            self.logs = None;
            self.shell = Some(Shell::new(of));
            self.open_pane();
        }
    }

    /// Whether the shell has the keys.
    pub(super) fn typing(&self) -> bool {
        self.shell.as_ref().is_some_and(|s| s.focus)
    }

    /// The pane panel: what keys do to it, if anything.
    fn pane_key(&mut self, k: KeyEvent) -> Option<Option<Request>> {
        if let Some(s) = &mut self.shell {
            if s.focus {
                if shell::is_leave(k) {
                    s.focus = false;
                    return Some(None);
                }
                return Some(s.bytes(k).map(Request::Input));
            }
            if shell::is_leave(k) && s.ended.is_none() {
                s.focus = true;
                s.scroll(isize::MIN);
                return Some(None);
            }
        }
        if *self.panel() != Panel::Pane {
            return None;
        }
        let n = match k.code {
            KeyCode::Esc | KeyCode::F(3) | KeyCode::F(12) => {
                self.back();
                return Some(None);
            }
            KeyCode::PageUp => 20,
            KeyCode::PageDown => -20,
            KeyCode::Up | KeyCode::Char('k') => 1,
            KeyCode::Down | KeyCode::Char('j') => -1,
            _ => return None,
        };
        if let Some(l) = &mut self.logs {
            l.scroll(n);
        }
        if let Some(s) = &mut self.shell {
            s.scroll(n);
        }
        Some(None)
    }

    pub(super) fn index(&self) -> usize {
        TABS.iter().position(|t| *t == self.tab).expect("a tab")
    }

    /// What a key does, and the request it makes, if any.
    pub fn key(&mut self, model: &Model, k: KeyEvent) -> Option<Request> {
        // Ctrl-C and all go to the shell while it has the keys.
        if self.typing() {
            return self.pane_key(k).flatten();
        }
        if k.code == KeyCode::Char('c') && k.modifiers.contains(KeyModifiers::CONTROL) {
            self.quit = true;
            return None;
        }
        // A letter with Ctrl or Alt is not that letter: it neither
        // answers, nor acts, nor moves.
        let modified = matches!(k.code, KeyCode::Char(_))
            && k.modifiers
                .intersects(KeyModifiers::CONTROL | KeyModifiers::ALT);
        if self.prompt.is_some() && modified {
            return None;
        }
        if let Some(prompt) = self.prompt.take() {
            let answered = self.answer(prompt, k);
            if std::mem::take(&mut self.mark_all) {
                self.marked = rows(model, self)
                    .into_iter()
                    .filter_map(|r| r.key)
                    .collect();
            }
            return answered;
        }
        if self.bar.is_some() {
            return self.bar_key(model, k);
        }
        if self.help {
            self.help = false;
            return None;
        }
        // Not once its object is gone: nothing shows it then, and keys
        // act on the table it no longer hides.
        if let Some((key, scroll)) = self.yaml.take()
            && model.get(&key).is_some()
        {
            let scroll = match k.code {
                KeyCode::Down | KeyCode::Char('j') => scroll.saturating_add(1),
                KeyCode::Up | KeyCode::Char('k') => scroll.saturating_sub(1),
                KeyCode::PageDown | KeyCode::Char(' ') => scroll.saturating_add(20),
                KeyCode::PageUp => scroll.saturating_sub(20),
                KeyCode::Home | KeyCode::Char('g') => 0,
                _ => return None,
            };
            self.yaml = Some((key, scroll));
            return None;
        }
        self.notice = None;
        if let Some(done) = self.pane_key(k) {
            return done;
        }
        if modified {
            return None;
        }
        // Keys every panel takes.
        match k.code {
            KeyCode::Char('q') => {
                self.quit = true;
                return None;
            }
            KeyCode::F(1) | KeyCode::Char('?') => {
                self.help = true;
                return None;
            }
            KeyCode::F(3) if self.stack.len() == 1 => {
                self.quit = true;
                return None;
            }
            KeyCode::F(3) | KeyCode::F(12) | KeyCode::Backspace => {
                self.back();
                return None;
            }
            KeyCode::Char(c @ '1'..='8') => {
                self.jump(TABS[c as usize - '1' as usize]);
                return None;
            }
            KeyCode::Char('0') => {
                self.graphs();
                return None;
            }
            KeyCode::F(10) | KeyCode::Tab => {
                self.bar = Some((0, 0));
                return None;
            }
            _ => {}
        }
        // What keys act on: the row selected, or the object shown.
        let i = self.index();
        let mut count = 0;
        let selected = match self.panel() {
            Panel::List { .. } => {
                let rows = rows(model, self);
                count = rows.len();
                // Rows may have gone since the selection was made.
                self.selected[i] = self.selected[i].min(count.saturating_sub(1));
                rows.into_iter().nth(self.selected[i]).and_then(|r| r.key)
            }
            Panel::Detail { key, .. } => Some(key.clone()),
            Panel::Menu | Panel::Graphs | Panel::Pane => None,
        };
        // A letter acts on every row marked, if any are.
        if let KeyCode::Char(c) = k.code
            && matches!(self.panel(), Panel::List { .. })
            && !self.marked.is_empty()
            && let Some(done) = self.act_on_marked(c, model)
        {
            return done;
        }
        if let KeyCode::Char(c) = k.code
            && let Some(key) = &selected
            && let Some(request) = self.act(c, model, key)
        {
            return Some(request);
        }
        if self.prompt.is_some() || self.notice.is_some() {
            return None;
        }
        if self.moved(k.code, count) {
            return None;
        }
        match k.code {
            KeyCode::Esc => match self.panel() {
                Panel::List { .. } if !self.marked.is_empty() => self.marked.clear(),
                Panel::List { .. } if !self.filter[i].is_empty() => self.filter[i].clear(),
                _ => self.back(),
            },
            KeyCode::Char(' ') => {
                if let (Panel::List { .. }, Some(key)) = (self.panel(), selected)
                    && !self.marked.remove(&key)
                {
                    self.marked.insert(key);
                }
                self.moved(KeyCode::Down, count);
            }
            KeyCode::Enter => match (self.panel(), selected) {
                (Panel::Menu, _) => self.open_option(self.option),
                (Panel::List { .. }, Some(key)) => self.open(Panel::Detail { key, scroll: 0 }),
                (Panel::Detail { .. }, Some((Kind::Node, _, name))) => {
                    self.show_tasks(Focus::Node(name))
                }
                (Panel::Detail { .. }, Some((kind @ (Kind::Service | Kind::Job), ns, name))) => {
                    self.show_tasks(Focus::Owner(kind, ns, name))
                }
                _ => {}
            },
            KeyCode::Char('h') => self.history = !self.history,
            KeyCode::Char('A') => return Some(Request::Alerts),
            KeyCode::Char('t') => self.tree = !self.tree,
            KeyCode::Char('>' | '.') => self.sort = self.sort.next(),
            KeyCode::Char('<' | ',') => self.sort = self.sort.prev(),
            KeyCode::Char('S') => self.sort_desc = !self.sort_desc,
            KeyCode::Char('+') => self.step_poll(true),
            KeyCode::Char('-') => self.step_poll(false),
            KeyCode::Char('M') => self.mouse = !self.mouse,
            KeyCode::Char('w') => self.range = (self.range + 1) % RANGES.len(),
            KeyCode::Char(c @ (':' | '=')) => {
                self.recalled = 0;
                let typed = if c == '=' { "=" } else { "" };
                self.prompt = Some(Prompt::Input {
                    ask: COMMAND.into(),
                    input: typed.into(),
                    then: Then::Command,
                });
            }
            KeyCode::Char(c @ ('H' | 'W' | 'C' | 'T' | 'U' | 'K')) => {
                let ns = namespace_of(model, selected.as_ref());
                let args: &[&str] = match c {
                    'H' => &["diagnose"],
                    'W' => &["reach", "-n", &ns],
                    'C' => &["connections", "-n", &ns],
                    'T' => &["topology", "-n", &ns],
                    'U' => &["audit", "--since", "24h"],
                    _ => &["usage", "-n", &ns],
                };
                return Some(run(args));
            }
            KeyCode::Char('y') => self.yaml = selected.map(|k| (k, 0)),
            KeyCode::Char('/') if matches!(self.panel(), Panel::List { .. }) => {
                let before = self.filter[i].clone();
                self.prompt = Some(Prompt::Input {
                    ask: "Filter".into(),
                    input: before.clone(),
                    then: Then::Filter { before },
                });
            }
            _ => {}
        }
        None
    }

    /// Moves through the menu's options, the list's rows or the
    /// details' lines, if the key moves.
    fn moved(&mut self, code: KeyCode, rows: usize) -> bool {
        let i = self.index();
        let (at, last) = match self.stack.last_mut().expect("the menu is never closed") {
            Panel::Menu => (&mut self.option, OPTIONS - 1),
            Panel::List { .. } => (&mut self.selected[i], rows.saturating_sub(1)),
            Panel::Detail { scroll, .. } => {
                let Some(to) = step(usize::from(*scroll), DETAIL_LINES, code) else {
                    return false;
                };
                *scroll = to as u16;
                return true;
            }
            Panel::Graphs | Panel::Pane => return false,
        };
        match step(*at, last, code) {
            Some(to) => {
                *at = to;
                true
            }
            None => false,
        }
    }

    fn show_tasks(&mut self, focus: Focus) {
        let tasks = TABS.iter().position(|t| *t == Tab::Tasks).expect("a tab");
        self.selected[tasks] = 0;
        self.open(Panel::List {
            tab: Tab::Tasks,
            focus: Some(focus),
        });
    }

    /// A letter acting on the selected object: a request, a question
    /// first, or why not.
    fn act(&mut self, c: char, model: &Model, k: &Key) -> Option<Request> {
        let (kind, namespace, name) = k.clone();
        let o = model.get(k)?;
        let (ns, n) = (namespace.clone(), name.clone());
        let request = match (c, kind) {
            ('d', Kind::Node) => {
                let ask = format!("Drain node {name}? Its tasks move to other nodes.");
                self.confirm(
                    Request::Availability {
                        node: name,
                        to: "drain",
                    },
                    ask,
                );
                return None;
            }
            ('p', Kind::Node) => Request::Availability {
                node: name,
                to: "pause",
            },
            ('a', Kind::Node) => Request::Availability {
                node: name,
                to: "active",
            },
            ('c', Kind::Node) => {
                let now = spec::<NodeSpec>(o)
                    .scrub_every_days
                    .map_or("none now".to_owned(), |d| format!("now every {d}"));
                self.input(
                    format!(
                        "Scrub node {name}'s pools every how many days ({now}; empty or 0: none)"
                    ),
                    Then::Scrub { node: name },
                );
                return None;
            }
            ('n', Kind::Node) => {
                let st: NodeStatus = status(o);
                if st.pools.is_empty() {
                    self.notice = Some(format!("Node {name} has no ZFS pools reported."));
                    return None;
                }
                let ready: Vec<&str> = st
                    .pools
                    .iter()
                    .filter(|p| p.healthy() && !p.scanning())
                    .map(|p| p.name.as_str())
                    .collect();
                if ready.is_empty() {
                    self.notice = Some(format!("Node {name} has no healthy idle pools to scrub."));
                    return None;
                }
                let ask = format!(
                    "Start a ZFS scrub on node {name} ({}) now?",
                    ready.join(", ")
                );
                self.confirm(run(&["node", "scrub", &name, "--now"]), ask);
                return None;
            }
            ('X', Kind::Node) => {
                let st: NodeStatus = status(o);
                let errors: u64 = st.pools.iter().map(|p| p.errors()).sum();
                if errors == 0 {
                    self.notice = Some(format!("Node {name}'s pools have no errors."));
                    return None;
                }
                let ask = format!(
                    "Take node {name}'s {errors} pool errors as seen? Only more than these raise pool-errors."
                );
                self.confirm(run(&["node", "errors-seen", &name]), ask);
                return None;
            }
            ('L', Kind::Node) => {
                self.input(
                    format!("Label node {name} (key=value, or key- to remove)"),
                    Then::Label { node: name },
                );
                return None;
            }
            ('s', Kind::Service) => {
                let global = o.spec["mode"].as_str() == Some("global");
                if global || !o.spec["autoscale"].is_null() {
                    self.notice = Some(format!(
                        "{ns}/{n} is global or autoscaled: its spec decides its tasks."
                    ));
                } else {
                    self.input(
                        format!("Replicas for {ns}/{n}"),
                        Then::Scale {
                            namespace,
                            service: name,
                        },
                    );
                }
                return None;
            }
            ('r', Kind::Service) => {
                let ask =
                    format!("Roll service {ns}/{n} back to the spec before its latest update?");
                self.confirm(
                    Request::Rollback {
                        namespace,
                        service: name,
                    },
                    ask,
                );
                return None;
            }
            ('R', Kind::Service) => {
                let ask = format!(
                    "Restart service {ns}/{n}? Its tasks are replaced, as an update replaces them."
                );
                self.confirm(
                    Request::Restart {
                        namespace,
                        service: name,
                    },
                    ask,
                );
                return None;
            }
            ('o', Kind::Service) => {
                let stop = !o.spec["stopped"].as_bool().unwrap_or(false);
                let request = Request::Stop {
                    namespace,
                    service: name,
                    stop,
                };
                if !stop {
                    return Some(request);
                }
                let ask = format!("Stop service {ns}/{n}? Its tasks go until it is started.");
                self.confirm(request, ask);
                return None;
            }
            ('P', Kind::Service) => {
                let pause = !o.spec["paused"].as_bool().unwrap_or(false);
                let request = Request::Pause {
                    namespace,
                    service: name,
                    pause,
                };
                if !pause {
                    return Some(request);
                }
                let ask = format!(
                    "Pause service {ns}/{n}? Its tasks are frozen and out of its endpoints until it is resumed."
                );
                self.confirm(request, ask);
                return None;
            }
            ('n', Kind::CronJob) => Request::RunNow {
                namespace,
                cron_job: name,
            },
            (
                'e',
                Kind::Task
                | Kind::Service
                | Kind::Job
                | Kind::Node
                | Kind::Volume
                | Kind::Build
                | Kind::GitRepo,
            ) => Request::Events {
                kind,
                namespace,
                name,
            },
            ('u', Kind::CronJob) => Request::Suspend {
                namespace,
                cron_job: name,
                suspend: !o.spec["suspend"].as_bool().unwrap_or(false),
            },
            ('s', Kind::GitRepo) => Request::SyncGitRepo { namespace, name },
            ('u', Kind::GitRepo) => Request::SuspendGitRepo {
                namespace,
                name,
                suspend: !o.spec["suspend"].as_bool().unwrap_or(false),
            },
            ('m', Kind::Volume) => {
                self.input(
                    format!("Move volume {ns}/{n} to node"),
                    Then::Move {
                        namespace,
                        volume: name,
                    },
                );
                return None;
            }
            ('l', Kind::Task | Kind::Service | Kind::Job) => {
                let pick = Pick::Logs { namespace, name };
                return self.container(o, pick, "Logs of which container?");
            }
            ('l', Kind::Build) => run(&["build-logs", &name, "-n", &namespace, "--follow"]),
            ('E', _) => Request::Edit { key: k.clone() },
            ('I', Kind::Node) => run(&["image", "ls", "--node", &name]),
            ('p', Kind::Volume) => {
                if o.status["replica"]["node"].as_str().is_none() {
                    self.notice = Some(format!("Volume {ns}/{n} has no replica to promote."));
                    return None;
                }
                self.input(
                    format!(
                        "Type {n} to hand volume {ns}/{n} to its replica (what runs on its node now writes to a copy that is dropped)"
                    ),
                    Then::Promote {
                        namespace,
                        volume: name,
                    },
                );
                return None;
            }
            ('N', Kind::Volume) => run(&["volume", "snapshots", &name, "-n", &namespace]),
            ('B', Kind::Volume) => {
                self.input(
                    format!("Back up volume {ns}/{n} to the file"),
                    Then::Backup {
                        namespace,
                        volume: name,
                    },
                );
                return None;
            }
            ('f', Kind::Task) => run(&["files", &name, "/", "-n", &namespace]),
            ('L', Kind::Service | Kind::Job) => Request::ServiceLogs {
                namespace,
                kind,
                name,
            },
            ('x', Kind::Task) => {
                let pick = Pick::Exec {
                    namespace,
                    task: name,
                };
                return self.container(o, pick, "A shell in which container?");
            }
            ('D', Kind::Task) => {
                let ask = format!("Delete task {ns}/{n}? Its service starts another.");
                self.confirm(
                    Request::Delete {
                        kind,
                        namespace,
                        name,
                    },
                    ask,
                );
                return None;
            }
            ('D', _) => {
                let what = super::model::name(o);
                self.input(
                    format!("Type {n} to delete {what}"),
                    Then::Delete {
                        kind,
                        namespace,
                        name,
                    },
                );
                return None;
            }
            _ => return None,
        };
        Some(request)
    }

    fn confirm(&mut self, request: Request, ask: String) {
        self.prompt = Some(Prompt::Confirm(request, format!("{ask} y/n")));
    }

    fn input(&mut self, ask: String, then: Then) {
        self.prompt = Some(Prompt::Input {
            ask,
            input: String::new(),
            then,
        });
    }

    /// Logs or a shell in the one container, or asks which. Init
    /// containers have logs too, but have ended before a shell could start.
    fn container(&mut self, o: &Object, pick: Pick, ask: &str) -> Option<Request> {
        let options = containers(o, matches!(pick, Pick::Logs { .. }));
        if options.len() > 1 {
            self.prompt = Some(Prompt::Choose {
                ask: ask.into(),
                options,
                pick,
            });
            return None;
        }
        Some(picked(pick, None))
    }

    fn answer(&mut self, prompt: Prompt, k: KeyEvent) -> Option<Request> {
        match prompt {
            Prompt::Confirm(request, _) if k.code == KeyCode::Char('y') => {
                if matches!(request, Request::Batch(_)) {
                    self.marked.clear();
                }
                Some(request)
            }
            Prompt::Confirm(..) => {
                self.notice = Some("Cancelled.".into());
                None
            }
            Prompt::Choose { options, pick, .. } if k.code != KeyCode::Esc => {
                let chosen = match k.code {
                    KeyCode::Char(c) => c
                        .to_digit(10)
                        .and_then(|d| options.get((d as usize).checked_sub(1)?)),
                    _ => None,
                };
                match chosen {
                    Some(c) => Some(picked(pick, Some(c.clone()))),
                    None => {
                        self.notice = Some("Cancelled.".into());
                        None
                    }
                }
            }
            Prompt::Choose { .. } => {
                self.notice = Some("Cancelled.".into());
                None
            }
            Prompt::Input {
                ask,
                mut input,
                then,
            } => {
                let i = self.index();
                match k.code {
                    KeyCode::Char(c) if input.chars().count() < 120 => {
                        let digits_only = matches!(then, Then::Scale { .. } | Then::Scrub { .. });
                        if !digits_only || c.is_ascii_digit() {
                            input.push(c);
                        }
                    }
                    KeyCode::Backspace => {
                        input.pop();
                    }
                    KeyCode::Up | KeyCode::Down if matches!(then, Then::Command) => {
                        let n = self.commands.len();
                        self.recalled = if k.code == KeyCode::Up {
                            (self.recalled + 1).min(n)
                        } else {
                            self.recalled.saturating_sub(1)
                        };
                        input = match self.recalled {
                            0 => String::new(),
                            back => self.commands[n - back].clone(),
                        };
                    }
                    KeyCode::Esc => {
                        if let Then::Filter { before } = then {
                            self.filter[i] = before;
                        } else {
                            self.notice = Some("Cancelled.".into());
                        }
                        return None;
                    }
                    KeyCode::Enter => return self.entered(input, then),
                    _ => {}
                }
                if matches!(then, Then::Filter { .. }) {
                    self.filter[i] = input.clone();
                    self.selected[i] = 0;
                }
                self.prompt = Some(Prompt::Input { ask, input, then });
                None
            }
        }
    }

    fn entered(&mut self, input: String, then: Then) -> Option<Request> {
        let input = input.trim().to_owned();
        let refuse = |view: &mut View, why: &str| {
            view.notice = Some(why.to_owned());
            None
        };
        match then {
            Then::Filter { .. } => {
                let i = self.index();
                self.filter[i] = input;
                None
            }
            Then::Scale { namespace, service } => match input.parse() {
                Ok(replicas) => Some(Request::Scale {
                    namespace,
                    service,
                    replicas,
                }),
                Err(_) => refuse(self, "Cancelled: no number given."),
            },
            Then::Move { namespace, volume } if !input.is_empty() => Some(Request::Move {
                namespace,
                volume,
                node: input,
            }),
            Then::Move { .. } => refuse(self, "Cancelled: no node given."),
            Then::Command => {
                let ours = !input.trim_start().starts_with("legion ");
                if ours && let Some(done) = self.top_command(&input) {
                    if self.commands.last() != Some(&input) {
                        self.commands.push(input);
                    }
                    return done;
                }
                let mut args = match split_words(&input) {
                    Ok(args) => args,
                    Err(e) => return refuse(self, &format!("Not run: {e}.")),
                };
                if args.first().is_some_and(|a| a == "legion") {
                    args.remove(0);
                }
                if args.is_empty() {
                    return refuse(self, "Cancelled.");
                }
                if let Some(why) = refused(&args[0]) {
                    return refuse(self, &format!("Not run: {why}."));
                }
                if self.commands.last() != Some(&input) {
                    self.commands.push(input);
                    let over = self.commands.len().saturating_sub(COMMANDS_KEPT);
                    self.commands.drain(..over);
                }
                Some(Request::Run { args })
            }
            Then::Backup { namespace, volume } if !input.is_empty() => Some(run(&[
                "volume", "backup", &volume, "-o", &input, "-n", &namespace,
            ])),
            Then::Backup { .. } => refuse(self, "Cancelled: no file given."),
            Then::Scrub { node } => match input.parse::<u32>() {
                Ok(0) | Err(_) if input.is_empty() || input == "0" => {
                    Some(run(&["node", "scrub", &node, "--never"]))
                }
                Ok(days) => Some(run(&["node", "scrub", &node, "--every", &days.to_string()])),
                Err(_) => refuse(self, "Cancelled: no number given."),
            },
            Then::Promote { namespace, volume } if input == volume => Some(run(&[
                "volume", "promote", &volume, "-n", &namespace, "--yes",
            ])),
            Then::Promote { .. } => refuse(self, "Not promoted: the name did not match."),
            Then::Label { node } => match crate::cli::label_change(&input) {
                Ok((key, value)) => Some(Request::Label { node, key, value }),
                Err(e) => refuse(self, &format!("Cancelled: {e}.")),
            },
            Then::Delete {
                kind,
                namespace,
                name,
            } if input == name => Some(Request::Delete {
                kind,
                namespace,
                name,
            }),
            Then::Delete { .. } => refuse(self, "Not deleted: the name did not match."),
        }
    }

    fn step_poll(&mut self, faster: bool) {
        let cur = POLL_STEPS
            .iter()
            .position(|&ms| ms == self.poll_ms)
            .unwrap_or(2);
        let next = if faster {
            cur.saturating_sub(1)
        } else {
            (cur + 1).min(POLL_STEPS.len() - 1)
        };
        self.poll_ms = POLL_STEPS[next];
    }

    /// Mouse clicks and scroll wheel: scroll YAML/logs/table, click tabs or rows.
    pub fn mouse(&mut self, model: &Model, ev: MouseEvent, area: Rect) -> Option<Request> {
        if !self.mouse || self.typing() || self.prompt.is_some() || self.help {
            return None;
        }
        if let Some((key, scroll)) = self.yaml.take()
            && model.get(&key).is_some()
        {
            let scroll = match ev.kind {
                MouseEventKind::ScrollDown => scroll.saturating_add(3),
                MouseEventKind::ScrollUp => scroll.saturating_sub(3),
                _ => scroll,
            };
            self.yaml = Some((key, scroll));
            return None;
        }
        match ev.kind {
            MouseEventKind::ScrollDown | MouseEventKind::ScrollUp => {
                let down = ev.kind == MouseEventKind::ScrollDown;
                if *self.panel() == Panel::Pane {
                    let n = if down { -3 } else { 3 };
                    if let Some(l) = &mut self.logs {
                        l.scroll(n);
                    }
                    if let Some(s) = &mut self.shell {
                        s.scroll(n);
                    }
                    return None;
                }
                let count = match self.panel() {
                    Panel::List { .. } => rows(model, self).len(),
                    _ => 0,
                };
                let lines = if matches!(self.panel(), Panel::Detail { .. }) {
                    3
                } else {
                    1
                };
                let code = if down { KeyCode::Down } else { KeyCode::Up };
                for _ in 0..lines {
                    self.moved(code, count);
                }
            }
            // Point and shoot: a click selects, a click on what is
            // selected opens it.
            MouseEventKind::Down(MouseButton::Left) => {
                // The action bar: a menu's name opens it, or closes it.
                if ev.row == area.y {
                    let hit = (0..BAR.len()).find(|&m| {
                        ev.column >= bar_x(m) && ev.column < bar_x(m) + BAR[m].len() as u16 + 2
                    });
                    self.bar = match (hit, self.bar) {
                        (Some(m), Some((open, _))) if m == open => None,
                        (Some(m), _) => Some((m, 0)),
                        (None, _) => None,
                    };
                    return None;
                }
                if let Some((menu, _)) = self.bar {
                    let drop = self.pulldown_area(model, menu, area);
                    if ev.column > drop.x
                        && ev.column + 1 < drop.right()
                        && ev.row > drop.y
                        && ev.row + 1 < drop.bottom()
                    {
                        let at = usize::from(ev.row - drop.y - 1);
                        return self.pick_item(model, menu, at);
                    } else {
                        self.bar = None;
                    }
                    return None;
                }
                let body = super::draw::body(self, area);
                if ev.row <= body.y || ev.row + 1 >= body.bottom() {
                    return None;
                }
                match self.panel() {
                    Panel::Menu => {
                        let at = usize::from(ev.row - body.y - 1);
                        if at < OPTIONS {
                            if at == self.option {
                                self.open_option(at);
                            } else {
                                self.option = at;
                            }
                        }
                    }
                    Panel::List { .. } => {
                        // Under the border and the column titles.
                        let first = body.y + 2;
                        if ev.row < first {
                            return None;
                        }
                        let rows = rows(model, self);
                        let i = self.index();
                        let selected = self.selected[i].min(rows.len().saturating_sub(1));
                        let page = usize::from(body.height.saturating_sub(3));
                        let start = selected.saturating_sub(page.saturating_sub(1));
                        let at = start + usize::from(ev.row - first);
                        if at >= rows.len() {
                            return None;
                        }
                        if at == selected {
                            if let Some(key) = rows.into_iter().nth(at).and_then(|r| r.key) {
                                self.open(Panel::Detail { key, scroll: 0 });
                            }
                        } else {
                            self.selected[i] = at;
                        }
                    }
                    Panel::Detail { .. } | Panel::Graphs | Panel::Pane => {}
                }
            }
            _ => {}
        }
        None
    }
}

/// How far details scroll, at most.
const DETAIL_LINES: usize = 1000;

/// Where a moving key goes from `at`, `last` the furthest; `None`: the
/// key does not move.
fn step(at: usize, last: usize, code: KeyCode) -> Option<usize> {
    Some(match code {
        KeyCode::Down | KeyCode::Char('j') => (at + 1).min(last),
        KeyCode::Up | KeyCode::Char('k') => at.saturating_sub(1).min(last),
        KeyCode::PageDown => (at + 20).min(last),
        KeyCode::PageUp => at.saturating_sub(20),
        KeyCode::Home | KeyCode::Char('g') => 0,
        KeyCode::End | KeyCode::Char('G') => last,
        _ => return None,
    })
}

fn picked(pick: Pick, container: Option<String>) -> Request {
    match pick {
        Pick::Logs { namespace, name } => Request::Logs {
            namespace,
            name,
            container,
        },
        Pick::Exec { namespace, task } => Request::Exec {
            namespace,
            task,
            container,
        },
    }
}

/// A row of a table, and the object it stands for.
pub(super) struct TableRow {
    pub(super) cells: Vec<Line<'static>>,
    pub(super) style: Style,
    pub(super) key: Option<Key>,
    cpu_sort: f64,
    mem_sort: u64,
    state_sort: String,
    name_sort: String,
}

impl TableRow {
    fn new(cells: Vec<Line<'static>>, key: Option<Key>) -> Self {
        let name_sort = key
            .as_ref()
            .map(|(_, ns, name)| format!("{ns}/{name}"))
            .unwrap_or_default();
        TableRow {
            cells,
            style: Style::default(),
            key,
            cpu_sort: 0.0,
            mem_sort: 0,
            state_sort: String::new(),
            name_sort,
        }
    }

    fn style(mut self, style: Style) -> Self {
        self.style = style;
        self
    }

    fn metrics(mut self, cpu: f64, mem: u64, state: impl Into<String>) -> Self {
        self.cpu_sort = cpu;
        self.mem_sort = mem;
        self.state_sort = state.into();
        self
    }

    pub(super) fn text(&self) -> String {
        self.cells
            .iter()
            .map(|c| c.to_string())
            .collect::<Vec<_>>()
            .join(" ")
    }
}

/// What a tab counts in its title: its objects; for Activity, the
/// operations under way.
pub(super) fn tab_count(model: &Model, tab: Tab) -> usize {
    match tab {
        Tab::Activity => model.activity.values().filter(|o| o.running()).count(),
        t => t.kinds().iter().map(|k| model.of(*k).count()).sum(),
    }
}

/// The long operations, newest first, as `legion activity` lists them:
/// each row leads to what it is done to.
fn activity_rows(model: &Model) -> Vec<TableRow> {
    use legion_api::activity::OperationState;
    let now = legion_api::clock::now() * 1000;
    let mut ops: Vec<&legion_api::activity::Operation> = model.activity.values().collect();
    ops.sort_by_key(|o| std::cmp::Reverse(o.began_ms));
    ops.into_iter()
        .map(|op| {
            let key = op
                .target
                .kind
                .parse::<Kind>()
                .ok()
                .map(|k| (k, op.target.namespace.clone(), op.target.name.clone()));
            // When it began as the other tabs say times: the time of day.
            let [_, what, stage, sent, state, by, message] = crate::activity::row(op, now);
            let state = match op.state {
                OperationState::Running => colored(state, fg(WARN)),
                OperationState::Succeeded => colored(state, fg(OK)),
                OperationState::Failed => colored(state, fg(BAD)),
                OperationState::Cancelled => dimmed(state),
            };
            let began = time_of_day(op.began_ms.div_euclid(1000));
            TableRow::new(
                vec![
                    dimmed(began),
                    text(what),
                    text(stage),
                    text(sent),
                    state,
                    text(by),
                    text(message),
                ],
                key,
            )
            .metrics(0.0, op.bytes, op.state.as_str())
        })
        .collect()
}

/// The rows of the view's tab, filtered and sorted.
pub(super) fn rows(model: &Model, view: &View) -> Vec<TableRow> {
    rows_for_tab(model, view, view.tab)
}

/// The rows of any `tab`, filtered and sorted according to `view`.
pub(super) fn rows_for_tab(model: &Model, view: &View, tab: Tab) -> Vec<TableRow> {
    let tab_idx = TABS.iter().position(|t| *t == tab).unwrap_or(0);
    let mut all = match tab {
        Tab::Nodes => node_rows(model),
        Tab::Workloads => workload_rows(model, view),
        Tab::Tasks => task_rows(model, view),
        Tab::Storage => volume_rows(model),
        Tab::Network => network_rows(model),
        Tab::Config => config_rows(model),
        Tab::Activity => activity_rows(model),
        Tab::Log => model
            .log
            .iter()
            .map(|(at, what)| {
                TableRow::new(vec![dimmed(time_of_day(*at)), what.clone().into()], None)
            })
            .collect(),
    };
    let filter = view.filter[tab_idx].to_lowercase();
    if !filter.is_empty() {
        all.retain(|r| r.text().to_lowercase().contains(&filter));
    }
    // Keep workload tree hierarchy intact when `view.tree` is active on Workloads.
    if view.sort != SortCol::Default && !(tab == Tab::Workloads && view.tree) && tab != Tab::Log {
        all.sort_by(|a, b| {
            let ord = match view.sort {
                SortCol::Default => std::cmp::Ordering::Equal,
                SortCol::Cpu => a
                    .cpu_sort
                    .partial_cmp(&b.cpu_sort)
                    .unwrap_or(std::cmp::Ordering::Equal),
                SortCol::Memory => a.mem_sort.cmp(&b.mem_sort),
                SortCol::State => a.state_sort.cmp(&b.state_sort),
                SortCol::Name => a.name_sort.cmp(&b.name_sort),
            };
            if view.sort_desc { ord.reverse() } else { ord }
        });
    }
    all
}

fn text(s: impl Into<String>) -> Line<'static> {
    Line::from(s.into())
}

fn colored(s: impl Into<String>, style: Style) -> Line<'static> {
    Line::from(Span::styled(s.into(), style))
}

/// Use against capacity: a small bar, then the numbers.
fn gauge(used: Option<f64>, capacity: f64, label: String) -> Line<'static> {
    let mut spans = match used {
        Some(u) if capacity > 0.0 => meter(u / capacity, 8),
        _ => vec![Span::styled("········", dim())],
    };
    spans.push(Span::raw(format!(" {label}")));
    Line::from(spans)
}

fn dim() -> Style {
    Style::default().add_modifier(Modifier::DIM)
}

fn node_rows(model: &Model) -> Vec<TableRow> {
    let mut running: BTreeMap<&str, usize> = BTreeMap::new();
    let mut used: BTreeMap<&str, (f64, u64)> = BTreeMap::new();
    for t in model.of(Kind::Task) {
        let Some(node) = t.spec["node"].as_str().filter(|n| !n.is_empty()) else {
            continue;
        };
        if task_state(t) == TaskState::Running {
            *running.entry(node).or_default() += 1;
        }
        if let Some((c, m)) = model.task_usage(t) {
            let u = used.entry(node).or_default();
            *u = (u.0 + c, u.1 + m);
        }
    }
    model
        .of(Kind::Node)
        .map(|n| {
            let (spec, st): (NodeSpec, NodeStatus) = (spec(n), status(n));
            let name = n.metadata.name.clone();
            let running = running.get(name.as_str()).copied().unwrap_or(0);
            let used = used.get(name.as_str()).copied();
            let cores = st.allocatable.cpu.millis() as f64 / 1000.0;
            let cpu = gauge(
                used.map(|(c, _)| c / 100.0),
                cores,
                format!(
                    "{}/{}",
                    used.map_or("-".into(), |(c, _)| format!("{:.2}", c / 100.0)),
                    trim(cores)
                ),
            );
            let memory = gauge(
                used.map(|(_, m)| m as f64),
                st.allocatable.memory.0 as f64,
                format!(
                    "{}/{}",
                    used.map_or("-".into(), |(_, m)| bytes(m)),
                    bytes(st.allocatable.memory.0)
                ),
            );
            let labels: Vec<String> = n
                .metadata
                .labels
                .iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect();
            let lacking: Vec<&str> = st.blocking(&spec).map(|l| l.id.as_str()).collect();
            let state = match st.state {
                NodeState::Ready if lacking.is_empty() => fg(OK),
                NodeState::Ready | NodeState::Suspect => fg(WARN),
                NodeState::Down | NodeState::Unknown => fg(BAD),
            };
            let avail = match word(&spec.availability).as_str() {
                "active" => Style::default(),
                _ => fg(WARN),
            };
            let state_word = word(&st.state);
            let (cpu_val, mem_val) = used.unwrap_or((0.0, 0));
            let load = load_cell(model.node_metrics(&name).map(|m| m.load), cores);
            TableRow::new(
                vec![
                    text(name),
                    colored(
                        match lacking.is_empty() {
                            true => format!("● {state_word}"),
                            false => format!("● {state_word}, lacks {}", lacking.join(" ")),
                        },
                        state,
                    ),
                    colored(word(&spec.availability), avail),
                    text(word(&spec.role)),
                    text(running.to_string()),
                    cpu,
                    memory,
                    load,
                    pools_cell(&st.pools, &spec),
                    dimmed(labels.join(",")),
                ],
                Some(key(n)),
            )
            .metrics(cpu_val, mem_val, state_word)
        })
        .collect()
}

/// The load averages over 1, 5 and 15 minutes, the first coloured by
/// how it stands to the node's cores.
fn load_cell(load: Option<[u32; 3]>, cores: f64) -> Line<'static> {
    let Some(load) = load.filter(|l| *l != [0; 3]) else {
        return text("");
    };
    let [one, five, fifteen] = load.map(|l| f64::from(l) / 100.0);
    let style = match cores {
        c if c > 0.0 && one >= c => fg(BAD),
        c if c > 0.0 && one >= c * 0.7 => fg(WARN),
        _ => Style::default(),
    };
    Line::from(vec![
        Span::styled(format!("{one:.2}"), style),
        Span::styled(format!(" {five:.2} {fifteen:.2}"), dim()),
    ])
}

/// A node's ZFS pools in a cell: each one's name and how full, its
/// state where it is not ONLINE, its errors not taken as seen, and a
/// scrub or resilver running; the worst of them sets the colour.
fn pools_cell(pools: &[legion_api::node::Pool], spec: &NodeSpec) -> Line<'static> {
    let mut style = Style::default();
    let words: Vec<String> = pools
        .iter()
        .map(|p| {
            let mut w = format!("{} {}%", p.name, p.percent_used());
            if !p.healthy() {
                w = format!("{} {}", p.name, p.state);
                style = fg(BAD);
            }
            let seen = spec.pool_errors_seen.get(&p.name).copied().unwrap_or(0);
            let new = p.errors().saturating_sub(seen);
            if new > 0 {
                w.push_str(&match new {
                    1 => ", 1 error".to_owned(),
                    n => format!(", {n} errors"),
                });
                if style != fg(BAD) {
                    style = fg(WARN);
                }
            }
            if let Some(s) = p.scan.as_ref().filter(|_| p.scanning()) {
                w.push_str(&format!(", {}", s.function));
            }
            w
        })
        .collect();
    colored(words.join(" "), style)
}

/// A Service's images, each marked as `legion list services` marks it (a
/// Linux image, a tag moved), in the warning colour when one is.
fn service_images(s: &Object) -> Line<'static> {
    let plain: Vec<&str> = s.spec["pod"]["containers"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|c| c["image"].as_str())
        .collect();
    let marked: Vec<String> = plain
        .iter()
        .map(|i| crate::cli::marked_image(i, &s.status))
        .collect();
    let any = marked.iter().zip(&plain).any(|(m, p)| m != p);
    let joined = marked.join(",");
    if any {
        colored(joined, fg(WARN))
    } else {
        dimmed(joined)
    }
}

fn images(pod: &serde_json::Value) -> String {
    pod["containers"]
        .as_array()
        .map(|cs| {
            cs.iter()
                .filter_map(|c| c["image"].as_str())
                .collect::<Vec<_>>()
                .join(",")
        })
        .unwrap_or_default()
}

fn usage_cells(used: Option<(f64, u64)>) -> [Line<'static>; 2] {
    [
        text(used.map_or(String::new(), |(c, _)| format!("{c:.0}%"))),
        text(used.map_or(String::new(), |(_, m)| bytes(m))),
    ]
}

fn workload_child_rows(
    model: &Model,
    view: &View,
    owner_kind: Kind,
    ns: &str,
    owner_name: &str,
) -> Vec<TableRow> {
    if !view.tree {
        return Vec::new();
    }
    let children: Vec<&Object> = model
        .of(Kind::Task)
        .filter(|t| {
            t.metadata.namespace == ns
                && owner(t) == Some((owner_kind, owner_name))
                && (!task_state(t).is_terminal() || view.history)
        })
        .collect();
    let total = children.len();
    children
        .into_iter()
        .enumerate()
        .map(|(idx, t)| {
            let branch = if idx + 1 == total {
                "└─ "
            } else {
                "├─ "
            };
            let st = task_state(t);
            let ended = st.is_terminal();
            let ready = t.status["ready"].as_bool().unwrap_or(false);
            let jid = t.status["jid"]
                .as_i64()
                .map(|j| format!("jid {j}"))
                .unwrap_or_else(|| "task".into());
            let node = t.spec["node"].as_str().unwrap_or("-").to_owned();
            let ip = t.status["ip"].as_str().unwrap_or_default().to_owned();
            let used = model.task_usage(t);
            let [cpu, memory] = usage_cells(used);
            let st_style = match st {
                TaskState::Failed | TaskState::Rejected => fg(BAD),
                _ if ended => dim(),
                TaskState::Running if ready => fg(OK),
                _ => fg(WARN),
            };
            let st_word = word(&st);
            let row = TableRow::new(
                vec![
                    dimmed(""),
                    Line::from(vec![
                        Span::styled(branch, dim()),
                        Span::raw(t.metadata.name.clone()),
                    ]),
                    dimmed(jid),
                    dimmed(node),
                    colored(st_word.clone(), st_style),
                    cpu,
                    memory,
                    dimmed(ip),
                ],
                Some(key(t)),
            )
            .metrics(
                used.map_or(0.0, |(c, _)| c),
                used.map_or(0, |(_, m)| m),
                st_word,
            );
            if ended { row.style(dim()) } else { row }
        })
        .collect()
}

fn workload_rows(model: &Model, view: &View) -> Vec<TableRow> {
    let mut used: BTreeMap<(Kind, &str, &str), (f64, u64)> = BTreeMap::new();
    for t in model.of(Kind::Task) {
        if let Some((kind, name)) = owner(t)
            && let Some((c, m)) = model.task_usage(t)
        {
            let u = used
                .entry((kind, t.metadata.namespace.as_str(), name))
                .or_default();
            *u = (u.0 + c, u.1 + m);
        }
    }
    let used_by = |kind: Kind, o: &Object| {
        used.get(&(
            kind,
            o.metadata.namespace.as_str(),
            o.metadata.name.as_str(),
        ))
        .copied()
    };
    let mut out = Vec::new();
    for s in model.of(Kind::Service) {
        let st: ServiceStatus = status(s);
        let u = used_by(Kind::Service, s);
        let [cpu, memory] = usage_cells(u);
        let warn = st.update.as_ref().is_some_and(|u| {
            matches!(
                u.state,
                UpdateState::Paused
                    | UpdateState::RollingBack
                    | UpdateState::RollbackPaused
                    | UpdateState::RolledBack
            )
        });
        let stopped = s.spec["stopped"].as_bool() == Some(true);
        let paused = s.spec["paused"].as_bool() == Some(true);
        let seeding = st
            .seeding
            .values()
            .filter(|s| matches!(s.phase, SeedPhase::Seeding | SeedPhase::Seeded))
            .count();
        let warn = warn || stopped || paused || seeding > 0;
        let update = if stopped {
            "stopped".to_owned()
        } else if paused {
            "paused".to_owned()
        } else if let Some(u) = st.update.as_ref() {
            word(&u.state)
        } else if seeding > 0 {
            format!("seeding ({seeding})")
        } else {
            String::new()
        };
        let mode = s.spec["mode"].as_str().unwrap_or("replicated");
        let kind_cell = mode.to_owned();
        let short = st.ready < st.desired;
        let tasks = colored(
            format!("{}/{}", st.ready, st.desired),
            if short { fg(WARN) } else { fg(OK) },
        );
        let state = if warn {
            colored(update.clone(), fg(WARN))
        } else {
            text(update.clone())
        };
        out.push(
            TableRow::new(
                vec![
                    dimmed(s.metadata.namespace.clone()),
                    text(s.metadata.name.clone()),
                    text(kind_cell),
                    tasks,
                    state,
                    cpu,
                    memory,
                    service_images(s),
                ],
                Some(key(s)),
            )
            .metrics(u.map_or(0.0, |(c, _)| c), u.map_or(0, |(_, m)| m), update),
        );
        out.extend(workload_child_rows(
            model,
            view,
            Kind::Service,
            &s.metadata.namespace,
            &s.metadata.name,
        ));
    }
    for j in model.of(Kind::Job) {
        let st: JobStatus = status(j);
        let u = used_by(Kind::Job, j);
        let [cpu, memory] = usage_cells(u);
        let done = match j.spec["completions"].as_u64() {
            Some(n) => format!("{}/{n}", st.succeeded),
            None => st.succeeded.to_string(),
        };
        let state = match st.state {
            JobState::Failed => fg(BAD),
            JobState::Complete => fg(OK),
            _ => Style::default(),
        };
        let st_word = word(&st.state);
        out.push(
            TableRow::new(
                vec![
                    dimmed(j.metadata.namespace.clone()),
                    text(j.metadata.name.clone()),
                    text("job"),
                    text(done),
                    colored(st_word.clone(), state),
                    cpu,
                    memory,
                    dimmed(images(&j.spec["pod"])),
                ],
                Some(key(j)),
            )
            .metrics(u.map_or(0.0, |(c, _)| c), u.map_or(0, |(_, m)| m), st_word),
        );
        out.extend(workload_child_rows(
            model,
            view,
            Kind::Job,
            &j.metadata.namespace,
            &j.metadata.name,
        ));
    }
    for c in model.of(Kind::CronJob) {
        let st: CronJobStatus = status(c);
        let suspended = c.spec["suspend"].as_bool().unwrap_or(false);
        let st_str = if suspended {
            "suspended".to_owned()
        } else {
            format!("every {}", c.spec["schedule"].as_str().unwrap_or("?"))
        };
        let state = if suspended {
            colored(st_str.clone(), fg(WARN))
        } else {
            text(st_str.clone())
        };
        out.push(
            TableRow::new(
                vec![
                    dimmed(c.metadata.namespace.clone()),
                    text(c.metadata.name.clone()),
                    text("cron job"),
                    dimmed(st.last_job),
                    state,
                    text(""),
                    text(""),
                    dimmed(images(&c.spec["job"]["pod"])),
                ],
                Some(key(c)),
            )
            .metrics(0.0, 0, st_str),
        );
    }
    for b in model.of(Kind::Build) {
        let phase = b.status["phase"].as_str().unwrap_or("pending").to_owned();
        let state = match phase.as_str() {
            "Failed" => fg(BAD),
            "Succeeded" => fg(OK),
            _ => Style::default(),
        };
        let word = phase.to_lowercase();
        out.push(
            TableRow::new(
                vec![
                    dimmed(b.metadata.namespace.clone()),
                    text(b.metadata.name.clone()),
                    text("build"),
                    dimmed(b.status["node"].as_str().unwrap_or_default().to_owned()),
                    colored(word.clone(), state),
                    text(""),
                    text(""),
                    dimmed(b.spec["image"].as_str().unwrap_or_default().to_owned()),
                ],
                Some(key(b)),
            )
            .metrics(0.0, 0, word),
        );
    }
    for gr in model.of(Kind::GitRepo) {
        let phase = if gr.spec["suspend"].as_bool() == Some(true) {
            "suspended".to_owned()
        } else {
            gr.status["phase"]
                .as_str()
                .filter(|p| !p.is_empty())
                .unwrap_or("pending")
                .to_owned()
        };
        let state = match phase.as_str() {
            "synced" => fg(OK),
            "failed" => fg(BAD),
            "drifted" | "syncing" | "suspended" => fg(WARN),
            _ => Style::default(),
        };
        let managed = gr.status["managed"].as_array().map_or(0, Vec::len);
        let commit =
            legion_api::git_repo::short_commit(gr.status["commit"].as_str().unwrap_or_default());
        let url = gr.spec["url"].as_str().unwrap_or_default();
        let detail = if commit.is_empty() {
            url.to_owned()
        } else {
            format!("{url} @ {commit}")
        };
        out.push(
            TableRow::new(
                vec![
                    dimmed(gr.metadata.namespace.clone()),
                    text(gr.metadata.name.clone()),
                    text("git repo"),
                    dimmed(format!("{managed} obj")),
                    colored(phase.clone(), state),
                    text(""),
                    text(""),
                    dimmed(detail),
                ],
                Some(key(gr)),
            )
            .metrics(0.0, 0, phase),
        );
    }
    out
}

fn task_rows(model: &Model, view: &View) -> Vec<TableRow> {
    let mut rows: Vec<(bool, TableRow)> = model
        .of(Kind::Task)
        .filter(|t| match &view.focus {
            None => true,
            Some(Focus::Node(n)) => t.spec["node"].as_str() == Some(n.as_str()),
            Some(Focus::Owner(kind, ns, name)) => {
                t.metadata.namespace == *ns && owner(t) == Some((*kind, name.as_str()))
            }
        })
        .filter_map(|t| {
            let st = task_state(t);
            let ended = st.is_terminal();
            if ended && !view.history {
                return None;
            }
            let ready = t.status["ready"].as_bool().unwrap_or(false);
            let restarts = t.status["restarts"].as_u64().unwrap_or(0);
            let ip = t.status["ip"].as_str().unwrap_or_default();
            let jid = t.status["jid"].as_i64();
            let message = t.status["message"].as_str().unwrap_or_default();
            let used = model.task_usage(t);
            let [cpu, memory] = usage_cells(used);
            let state = match st {
                TaskState::Failed | TaskState::Rejected => fg(BAD),
                _ if ended => dim(),
                TaskState::Running if ready => fg(OK),
                _ => fg(WARN),
            };
            let st_word = word(&st);
            let row = TableRow::new(
                vec![
                    dimmed(t.metadata.namespace.clone()),
                    text(t.metadata.name.clone()),
                    text(t.spec["node"].as_str().unwrap_or_default().to_owned()),
                    colored(st_word.clone(), state),
                    colored(if ready { "✓" } else { "" }, fg(OK)),
                    text(restarts.to_string()),
                    cpu,
                    memory,
                    dimmed(ip.to_owned()),
                    dimmed(jid.map(|j| j.to_string()).unwrap_or_default()),
                    text(message.to_owned()),
                ],
                Some(key(t)),
            )
            .metrics(
                used.map_or(0.0, |(c, _)| c),
                used.map_or(0, |(_, m)| m),
                st_word,
            );
            Some((ended, if ended { row.style(dim()) } else { row }))
        })
        .collect();
    // Those still there first.
    rows.sort_by_key(|(ended, _)| *ended);
    rows.into_iter().map(|(_, r)| r).collect()
}

fn volume_rows(model: &Model) -> Vec<TableRow> {
    // What running tasks mount, by namespace and Volume.
    let mut users: BTreeMap<(&str, String), Vec<&str>> = Default::default();
    for t in model.of(Kind::Task) {
        if task_state(t).is_terminal() {
            continue;
        }
        if t.spec["pod"]["volumes"]
            .as_array()
            .is_none_or(|v| v.is_empty())
        {
            continue;
        }
        let Ok(task) = TaskSpec::deserialize(&t.spec) else {
            continue;
        };
        for v in task.volumes() {
            users
                .entry((t.metadata.namespace.as_str(), v))
                .or_default()
                .push(t.metadata.name.as_str());
        }
    }
    model
        .of(Kind::Volume)
        .map(|v| {
            let (sp, st): (VolumeSpec, VolumeStatus) = (spec(v), status(v));
            let node = match (st.node.as_str(), sp.node.as_deref()) {
                ("", Some(asked)) => format!("({asked})"),
                (node, _) => node.to_owned(),
            };
            let migration = match &st.migration {
                Some(m) => colored(format!("{} → {}", word(&m.phase), m.to), fg(WARN)),
                None => text(""),
            };
            let used_by = users
                .get(&(v.metadata.namespace.as_str(), v.metadata.name.clone()))
                .map(|u| u.join(","))
                .unwrap_or_default();
            // Its replica as the CLI says it, coloured by what it amounts to.
            let r = &v.status["replica"];
            let replica = crate::cli::replica_cell(r, legion_api::clock::now() * 1000);
            let replica = match r["state"].as_str() {
                Some("failed") => colored(replica, fg(BAD)),
                Some("stale") => colored(replica, fg(WARN)),
                _ if r["blocked"].as_array().is_some_and(|b| !b.is_empty()) => {
                    colored(replica, fg(WARN))
                }
                _ => text(replica),
            };
            let space = model.volume_space(&v.metadata.namespace, &v.metadata.name);
            let size_cell = match space {
                Some((used, avail)) if used + avail > 0 => {
                    let cap = sp.size.map_or(used + avail, |s| s.0.max(used + avail));
                    gauge(
                        Some(used as f64),
                        cap as f64,
                        format!("{}/{}", bytes(used), bytes(cap)),
                    )
                }
                _ => text(sp.size.map(|s| bytes(s.0)).unwrap_or_default()),
            };
            let mode = crate::cli::volume_mode_cell(&v.spec);
            let mode_cell = if mode == "filesystem" {
                dimmed(mode)
            } else {
                text(mode)
            };
            TableRow::new(
                vec![
                    dimmed(v.metadata.namespace.clone()),
                    text(v.metadata.name.clone()),
                    text(word(&sp.driver)),
                    mode_cell,
                    size_cell,
                    text(node),
                    text(used_by),
                    replica,
                    migration,
                ],
                Some(key(v)),
            )
            .metrics(0.0, space.map_or(0, |(u, _)| u), word(&sp.driver))
        })
        .collect()
}

fn network_rows(model: &Model) -> Vec<TableRow> {
    let routes = model.of(Kind::Route).map(|r| {
        let sp = RouteSpec::deserialize(&r.spec).unwrap_or(RouteSpec {
            path: "/".into(),
            ..Default::default()
        });
        let target = if !sp.backends.is_empty() {
            let total: u64 = sp.backends.iter().map(|b| u64::from(b.weight)).sum();
            sp.backends
                .iter()
                .map(|b| {
                    let port = b.port.map(|p| format!(":{p}")).unwrap_or_default();
                    let pct = (u64::from(b.weight) * 100 + total / 2)
                        .checked_div(total)
                        .unwrap_or(0);
                    format!("{}{port} ({pct}%)", b.service)
                })
                .collect::<Vec<_>>()
                .join(", ")
        } else {
            let port = sp.port.map(|p| format!(":{p}")).unwrap_or_default();
            format!("{}{port}", sp.service)
        };
        let mut extras = Vec::new();
        if sp.protocol == BackendProtocol::H2c {
            extras.push("[h2c]".to_owned());
        }
        if let Some(n) = sp.retries {
            extras.push(format!("retries={n}"));
        }
        if !sp.matches.is_empty() {
            extras.push(format!("matches={}", sp.matches.len()));
        }
        if sp.strip_prefix {
            extras.push("stripPrefix".to_owned());
        } else if let Some(rw) = &sp.rewrite_path {
            extras.push(format!("rewrite→{rw}"));
        }
        if let Some(rl) = &sp.rate_limit {
            extras.push(format!("rate={}/s", rl.requests_per_second));
        }
        if sp.cors.is_some() {
            extras.push("cors".to_owned());
        }
        if sp.headers.is_some() {
            extras.push("headers".to_owned());
        }
        let extra_str = if extras.is_empty() {
            String::new()
        } else {
            format!(" {}", extras.join(" "))
        };
        let tls = match &sp.tls {
            Some(t) => match &t.acme {
                Some(acme) => match &acme.dns {
                    Some(dns) => {
                        let solver = if dns.cloudflare.is_some() {
                            "cloudflare"
                        } else if dns.rfc2136.is_some() {
                            "rfc2136"
                        } else if dns.webhook.is_some() {
                            "webhook"
                        } else {
                            "dns"
                        };
                        format!("  https, acme dns-01 ({solver})")
                    }
                    None => "  https, acme http-01".to_owned(),
                },
                None => format!("  https, {}", t.secret),
            },
            None => String::new(),
        };
        let acme_err = r.status["acme"]["error"]
            .as_str()
            .is_some_and(|e| !e.is_empty());
        let what = format!(
            "{}{} → {target}{extra_str}{tls}{}",
            sp.host,
            sp.path,
            if acme_err { " (acme failing)" } else { "" }
        );
        let what_cell = if acme_err {
            colored(what, fg(BAD))
        } else {
            text(what)
        };
        TableRow::new(
            vec![
                dimmed(r.metadata.namespace.clone()),
                text(r.metadata.name.clone()),
                text("route"),
                what_cell,
            ],
            Some(key(r)),
        )
    });
    let policies = model.of(Kind::NetworkPolicy).map(|p| {
        let services = match p.spec["services"].as_object() {
            Some(m) if !m.is_empty() => m
                .iter()
                .map(|(k, v)| format!("{k}={}", v.as_str().unwrap_or_default()))
                .collect::<Vec<_>>()
                .join(","),
            _ => "every service".into(),
        };
        let rules =
            |n: usize, what: &str| format!("{n} {what} rule{}", if n == 1 { "" } else { "s" });
        let ingress = rules(p.spec["ingress"].as_array().map_or(0, Vec::len), "ingress");
        let egress = match p.spec["egress"].as_array() {
            None => "egress open".to_owned(),
            Some(r) => rules(r.len(), "egress"),
        };
        TableRow::new(
            vec![
                dimmed(p.metadata.namespace.clone()),
                text(p.metadata.name.clone()),
                text("network policy"),
                text(format!("{services}: {ingress}, {egress}")),
            ],
            Some(key(p)),
        )
    });
    routes.chain(policies).collect()
}

fn config_rows(model: &Model) -> Vec<TableRow> {
    let namespaces = model.of(Kind::Namespace).map(|n| {
        let quota = &n.spec["quota"];
        let limits: Vec<String> = ["cpu", "memory", "tasks", "volumes", "storage"]
            .iter()
            .filter_map(|k| {
                let v = &quota[*k];
                (!v.is_null())
                    .then(|| format!("{k} {}", v.as_str().map_or(v.to_string(), str::to_owned)))
            })
            .collect();
        let isolation = n.spec["isolation"].as_str().unwrap_or("none").to_owned();
        let quota = if limits.is_empty() {
            "no quota".into()
        } else {
            format!("quota: {}", limits.join(", "))
        };
        TableRow::new(
            vec![
                dimmed(""),
                text(n.metadata.name.clone()),
                text("namespace"),
                text(format!("isolation {isolation}; {quota}")),
            ],
            Some(key(n)),
        )
    });
    let data = model
        .of(Kind::Secret)
        .chain(model.of(Kind::Config))
        .map(|d| {
            let what = if d.kind == Kind::Secret {
                match d.spec["bytes"].as_u64() {
                    Some(n) => format!("{} (hidden)", bytes(n)),
                    None => "(hidden)".into(),
                }
            } else {
                let size = DataSpec::deserialize(&d.spec)
                    .ok()
                    .and_then(|s| s.bytes().ok())
                    .map_or(0, |b| b.len() as u64);
                bytes(size)
            };
            TableRow::new(
                vec![
                    dimmed(d.metadata.namespace.clone()),
                    text(d.metadata.name.clone()),
                    text(kind_word(d.kind)),
                    text(what),
                ],
                Some(key(d)),
            )
        });
    let bindings = model.of(Kind::RoleBinding).map(|b| {
        TableRow::new(
            vec![
                dimmed(b.metadata.namespace.clone()),
                text(b.metadata.name.clone()),
                text("role binding"),
                text(format!(
                    "{} is {}",
                    b.spec["user"].as_str().unwrap_or_default(),
                    b.spec["role"].as_str().unwrap_or_default()
                )),
            ],
            Some(key(b)),
        )
    });
    let policies = model.of(Kind::ImagePolicy).map(|p| {
        let count = |field: &str| p.spec[field].as_array().map_or(0, Vec::len);
        TableRow::new(
            vec![
                dimmed(""),
                text(p.metadata.name.clone()),
                text("image policy"),
                text(format!(
                    "{}: {} image patterns, {} keys",
                    p.spec["mode"].as_str().unwrap_or("enforce"),
                    count("images"),
                    count("keys")
                )),
            ],
            Some(key(p)),
        )
    });
    let receivers = model.of(Kind::AlertReceiver).map(|r| {
        let spec: legion_api::alert::ReceiverSpec =
            serde_json::from_value(r.spec.clone()).unwrap_or_default();
        let error = r.status["error"].as_str().unwrap_or_default();
        let what = format!(
            "by {}, {}{}",
            spec.via(),
            match spec.severity {
                legion_api::alert::Severity::Critical => "critical alerts",
                legion_api::alert::Severity::Warning => "every alert",
            },
            if error.is_empty() {
                String::new()
            } else {
                format!(": failing, {error}")
            }
        );
        TableRow::new(
            vec![
                dimmed(""),
                text(r.metadata.name.clone()),
                text("alert receiver"),
                text(what),
            ],
            Some(key(r)),
        )
    });
    let sinks = model.of(Kind::LogSink).map(|s| {
        let spec: Option<legion_api::logsink::LogSinkSpec> =
            serde_json::from_value(s.spec.clone()).ok();
        let status: legion_api::logsink::LogSinkStatus =
            serde_json::from_value(s.status.clone()).unwrap_or_default();
        let dest = spec.as_ref().map(|sp| sp.destination_kind()).unwrap_or("?");
        let sent: u64 = status.nodes.values().map(|n| n.sent).sum();
        let dropped: u64 = status.nodes.values().map(|n| n.dropped).sum();
        let errors: u64 = status.nodes.values().map(|n| n.errors).sum();
        let what = if errors > 0 {
            format!("to {dest}, sent {sent}, dropped {dropped}, errors {errors}")
        } else {
            format!("to {dest}, sent {sent}, dropped {dropped}")
        };
        TableRow::new(
            vec![
                text(s.metadata.namespace.clone()),
                text(s.metadata.name.clone()),
                text("log sink"),
                text(what),
            ],
            Some(key(s)),
        )
    });
    namespaces
        .chain(data)
        .chain(bindings)
        .chain(policies)
        .chain(receivers)
        .chain(sinks)
        .collect()
}

/// `09:30:05`, of the day in UTC.
pub(super) fn time_of_day(unix: i64) -> String {
    legion_api::clock::format(unix)[11..19].to_owned()
}
