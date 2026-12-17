use super::*;
use std::{
    collections::VecDeque,
    os::unix::fs::{FileTypeExt, PermissionsExt},
    sync::Arc,
};
use tokio::{
    io::BufReader,
    net::{UnixListener, UnixStream},
    sync::{mpsc, oneshot, Semaphore},
    time::{timeout, Instant},
};

pub(super) const WORKSPACE: &str = "/srv/keel-guest/workspace";
#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "lowercase", deny_unknown_fields)]
enum Verb {
    Status { handle: Option<String> },
    Run(Spec),
    Enqueue(Spec),
    Cancel { handle: String },
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Spec {
    request_id: String,
    kind: Kind,
    ram_gb: u8,
    seconds: u16,
    workspace: String,
    argv: Vec<String>,
}
impl Spec {
    fn job(&self, at: i64) -> io::Result<Request> {
        let job = Request {
            handle: nonce()?,
            kind: self.kind,
            ram_gb: self.ram_gb,
            seconds: self.seconds,
            expires: at + QUEUE_LIMIT,
        };
        require(
            job.valid(at)
                && hex(&self.request_id, 32)
                && snapshot::valid(&self.workspace)
                && (1..=64).contains(&self.argv.len())
                && self
                    .argv
                    .iter()
                    .all(|arg| arg.len() <= 2048 && !arg.contains('\0'))
                && !self.argv[0].is_empty()
                && !self.argv[0].starts_with('-')
                && self.argv[0]
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"/._+-".contains(&c)),
        )?;
        Ok(job)
    }
}

#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum End {
    Succeeded,
    Failed,
    Cancelled,
    Expired,
    OomGuard,
    LostBridge,
}
#[derive(Serialize, Deserialize)]
struct Record {
    owner: String,
    target: String,
    request_id: String,
    job: Request,
    interactive: bool,
}
impl Record {
    fn owns(&self, handle: &str, owner: &str, target: &str) -> bool {
        self.owner == owner && self.target == target && self.job.handle == handle && hex(handle, 32)
    }
}
#[derive(Serialize, Deserialize)]
struct Pending {
    record: Record,
    spec: Spec,
}
#[derive(Serialize, Deserialize)]
struct Active {
    record: Record,
    grant: Grant,
}
#[derive(Serialize, Deserialize, Default)]
struct Ledger {
    pending: Option<Pending>,
    active: Option<Active>,
    recent: VecDeque<(Record, End)>,
}
impl Ledger {
    fn persist(&self, root: &Path, ledger_file: &str) -> io::Result<()> {
        save(&root.join(ledger_file), self)
    }
    fn finish(&mut self, r: Record, end: End) {
        self.recent.push_front((r, end));
        self.recent.truncate(64);
    }
    fn lookup(&self, id: &str, owner: &str, target: &str) -> Option<&Record> {
        self.pending
            .iter()
            .map(|p| &p.record)
            .chain(self.active.iter().map(|a| &a.record))
            .chain(self.recent.iter().map(|(r, _)| r))
            .find(|r| r.request_id == id && r.owns(&r.job.handle, owner, target))
    }
    fn submit(
        &mut self,
        spec: Spec,
        interactive: bool,
        owner: &str,
        target: &str,
    ) -> io::Result<&Request> {
        require(self.pending.is_none())?;
        let job = spec.job(now())?;
        let record = Record {
            owner: owner.into(),
            target: target.into(),
            request_id: spec.request_id.clone(),
            job,
            interactive,
        };
        Ok(&self.pending.insert(Pending { record, spec }).record.job)
    }
    fn activate(&mut self, grant: Grant, owner: &str, target: &str) -> io::Result<Spec> {
        let p = self
            .pending
            .as_ref()
            .ok_or_else(|| Error::other("no pending job"))?;
        require(
            self.active.is_none()
                && p.record.owns(&grant.job.handle, owner, target)
                && grant.accepts(&p.record.job, now(), owner, target),
        )?;
        let p = self.pending.take().unwrap();
        self.active = Some(Active {
            record: p.record,
            grant,
        });
        Ok(p.spec)
    }
    fn can_cancel_active(&self, handle: &str, live: &Grant, owner: &str, target: &str) -> bool {
        self.active.as_ref().is_some_and(|a| {
            a.record.owns(handle, owner, target)
                && a.grant.scoped(owner, target)
                && &a.grant == live
                && a.record.job == live.job
        })
    }
}

#[derive(Serialize)]
#[serde(untagged)]
pub(super) enum Message {
    Error {
        error: &'static str,
    },
    Status {
        target: String,
        state: State,
        jobs: Vec<View>,
    },
    Accepted {
        handle: String,
        expires: i64,
    },
    Output {
        stdout: Vec<u8>,
    },
    Done {
        result: End,
    },
}
#[derive(Serialize)]
pub(super) struct View {
    handle: String,
    state: &'static str,
    expires: i64,
    position: Option<usize>,
    result: Option<End>,
}
pub(super) type Client = mpsc::Sender<Message>;
type Inbox = mpsc::Receiver<(Verb, Client)>;

async fn client(socket: UnixStream, inbox: mpsc::Sender<(Verb, Client)>) -> io::Result<()> {
    let (read, mut write) = socket.into_split();
    let mut read = BufReader::new(read);
    let (tx, mut rx) = mpsc::channel(16);
    let verb = timeout(Duration::from_secs(2), receive(&mut read)).await??;
    inbox
        .try_send((verb, tx))
        .map_err(|_| Error::other("busy"))?;
    let mut extra = [0];
    loop {
        tokio::select! {
            _ = read.read(&mut extra) => return Ok(()),
            msg = rx.recv() => match msg {
                Some(m) => timeout(Duration::from_secs(2),send(&mut write,&m)).await??,
                None => return Ok(()),
            }
        }
    }
}
fn listen(socket_path: &str, uid: u32) -> io::Result<Inbox> {
    let sock = Path::new(socket_path);
    if let Some(parent) = sock.parent() {
        require(fs::symlink_metadata(parent)?.file_type().is_dir())?;
    }
    if let Ok(meta) = fs::symlink_metadata(sock) {
        require(meta.file_type().is_socket())?;
        fs::remove_file(sock)?;
    }
    let listener = UnixListener::bind(sock)?;
    fs::set_permissions(sock, fs::Permissions::from_mode(0o660))?;
    let (tx, rx) = mpsc::channel(8);
    tokio::spawn(async move {
        let slots = Arc::new(Semaphore::new(8));
        let mut next = Instant::now();
        while let Ok((socket, _)) = listener.accept().await {
            tokio::time::sleep_until(next).await;
            next = Instant::now() + Duration::from_millis(125);
            if !socket.peer_cred().is_ok_and(|c| c.uid() == uid) {
                continue;
            }
            let Ok(permit) = slots.clone().try_acquire_owned() else {
                continue;
            };
            let inbox = tx.clone();
            tokio::spawn(async move {
                let _slot = permit;
                let _ = client(socket, inbox).await;
            });
        }
    });
    Ok(rx)
}

struct Running {
    grant: Grant,
    stream: Option<Client>,
    stop: Option<oneshot::Sender<End>>,
    task: tokio::task::JoinHandle<io::Result<End>>,
}
impl Running {
    fn stop(&mut self, why: End) {
        if let Some(tx) = self.stop.take() {
            let _ = tx.send(why);
        }
    }
}
struct Relay {
    ledger: Ledger,
    queued_client: Option<Client>,
    running: Option<Running>,
    root: &'static Path,
    policy: Arc<Policy>,
}
impl Relay {
    fn drop_pending(&mut self, end: End) -> io::Result<()> {
        if let Some(p) = self.ledger.pending.take() {
            self.ledger.finish(p.record, end);
            self.ledger.persist(self.root, &self.policy.ledger)?;
            if let Some(c) = self.queued_client.take() {
                let _ = c.try_send(Message::Done { result: end });
            }
        }
        Ok(())
    }
    fn handle(&mut self, verb: Verb, c: Client, reply: &Reply) -> io::Result<()> {
        let denied = Message::Error { error: "denied" };
        let owner = self.policy.owner.as_str();
        let target = self.policy.target.as_str();
        let response = match verb {
            Verb::Status { handle } => {
                let mut jobs = Vec::new();
                if let Some(a) = &self.ledger.active {
                    jobs.push(View {
                        handle: a.record.job.handle.clone(),
                        state: "active",
                        expires: a.grant.until,
                        position: None,
                        result: None,
                    });
                }
                if let Some(p) = &self.ledger.pending {
                    jobs.push(View {
                        handle: p.record.job.handle.clone(),
                        state: "queued",
                        expires: p.record.job.expires,
                        position: reply.position,
                        result: None,
                    });
                }
                if let Some(h) = handle {
                    jobs.retain(|v| v.handle == h);
                    if let Some((r, end)) = self
                        .ledger
                        .recent
                        .iter()
                        .find(|(r, _)| r.owns(&h, owner, target))
                    {
                        jobs.push(View {
                            handle: r.job.handle.clone(),
                            state: "finished",
                            expires: r.job.expires,
                            position: None,
                            result: Some(*end),
                        });
                    }
                }
                Message::Status {
                    target: self.policy.target.clone(),
                    state: reply.state,
                    jobs,
                }
            }
            Verb::Cancel { handle } => {
                if self
                    .ledger
                    .pending
                    .as_ref()
                    .is_some_and(|p| p.record.owns(&handle, owner, target))
                {
                    self.drop_pending(End::Cancelled)?;
                    Message::Done {
                        result: End::Cancelled,
                    }
                } else if let Some(run) = self.running.as_mut().filter(|run| {
                    self.ledger
                        .can_cancel_active(&handle, &run.grant, owner, target)
                }) {
                    run.stop(End::Cancelled);
                    Message::Accepted {
                        handle,
                        expires: run.grant.until,
                    }
                } else {
                    denied
                }
            }
            submit => {
                let interactive = matches!(submit, Verb::Run(_));
                let spec = match submit {
                    Verb::Run(s) | Verb::Enqueue(s) => s,
                    _ => unreachable!(),
                };
                if let Some(r) = self.ledger.lookup(&spec.request_id, owner, target) {
                    Message::Accepted {
                        handle: r.job.handle.clone(),
                        expires: r.job.expires,
                    }
                } else if reply.state == State::Unknown
                    || self.ledger.pending.is_some()
                    || !worker::healthy(self.root)
                    || snapshot::directory(Path::new(WORKSPACE), &spec.workspace).is_err()
                {
                    denied
                } else if let Ok(job) = self.ledger.submit(spec, interactive, owner, target) {
                    let accepted = Message::Accepted {
                        handle: job.handle.clone(),
                        expires: job.expires,
                    };
                    self.ledger.persist(self.root, &self.policy.ledger)?;
                    if interactive {
                        self.queued_client = Some(c.clone());
                    }
                    accepted
                } else {
                    denied
                }
            }
        };
        let _ = c.try_send(response);
        Ok(())
    }
    fn launch(&mut self, grant: Grant) -> io::Result<()> {
        let spec = self
            .ledger
            .activate(grant.clone(), &self.policy.owner, &self.policy.target)?;
        self.ledger.persist(self.root, &self.policy.ledger)?;
        let stream = self.queued_client.take();
        let (stop, rx) = oneshot::channel();
        let task = tokio::spawn(worker::execute(
            self.root,
            self.policy.clone(),
            grant.clone(),
            spec.workspace,
            spec.argv,
            stream.clone(),
            rx,
        ));
        self.running = Some(Running {
            grant,
            stream,
            stop: Some(stop),
            task,
        });
        Ok(())
    }
    async fn finish(&mut self) -> io::Result<Grant> {
        let run = self.running.take().unwrap();
        let end = run.task.await??;
        let active = self.ledger.active.take().unwrap();
        self.ledger.finish(active.record, end);
        self.ledger.persist(self.root, &self.policy.ledger)?;
        if let Some(c) = run.stream {
            let _ = timeout(
                Duration::from_secs(1),
                c.send(Message::Done { result: end }),
            )
            .await;
        }
        Ok(run.grant)
    }
    async fn serve(
        &mut self,
        mut inbox: Inbox,
        input: &mut BufReader<tokio::io::Stdin>,
        output: &mut tokio::io::Stdout,
    ) -> io::Result<()> {
        loop {
            let cleaned = if self.running.as_ref().is_some_and(|r| r.task.is_finished()) {
                Some(self.finish().await?)
            } else {
                None
            };
            if self.queued_client.as_ref().is_some_and(Client::is_closed) {
                self.drop_pending(End::Cancelled)?;
            }
            if self
                .ledger
                .pending
                .as_ref()
                .is_some_and(|p| !p.record.job.valid(now()))
            {
                self.drop_pending(End::Expired)?;
            }
            let offer = Offer {
                cleaned,
                active: self.running.as_ref().map(|r| r.grant.clone()),
                pending: self.ledger.pending.as_ref().map(|p| p.record.job.clone()),
            };
            timeout(LINK_TIMEOUT, send(output, &offer)).await??;
            let reply: Reply = timeout(LINK_TIMEOUT, receive(input)).await??;
            if let Some(run) = &mut self.running {
                require(reply.grant.as_ref() == Some(&run.grant))?;
                worker::beat(self.root, "relay")?;
                if run.stream.as_ref().is_some_and(Client::is_closed) {
                    run.stop(End::Cancelled);
                }
                if !worker::healthy(self.root) {
                    run.stop(End::LostBridge);
                }
            } else if let Some(g) = reply.grant.clone() {
                require(reply.state != State::Unknown && worker::healthy(self.root))?;
                worker::beat(self.root, "relay")?;
                self.launch(g)?;
            }
            for _ in 0..8 {
                let Ok((verb, c)) = inbox.try_recv() else {
                    break;
                };
                if !c.is_closed() {
                    self.handle(verb, c, &reply)?;
                }
            }
            require(!inbox.is_closed())?;
            tokio::time::sleep(Duration::from_millis(400)).await;
        }
    }
}

pub(super) async fn run(policy: Policy) -> io::Result<()> {
    let root = Path::new(ROOT);
    let _lock = crate::memory::locked_file(&root.join("relay.lock"), true, 0o600)?;
    let mut input = BufReader::new(tokio::io::stdin());
    let mut output = tokio::io::stdout();
    let orphan: Option<Grant> = timeout(LINK_TIMEOUT, receive(&mut input)).await??;
    let mut ledger = load::<Ledger>(&root.join(&policy.ledger))?.unwrap_or_default();
    if let Some(a) = ledger.active.take() {
        require(
            orphan.as_ref() == Some(&a.grant)
                && a.record
                    .owns(&a.grant.job.handle, &policy.owner, &policy.target)
                && a.record.job == a.grant.job,
        )?;
        ledger.finish(
            a.record,
            worker::outcome(root, &a.grant)?.unwrap_or(End::LostBridge),
        );
    }
    worker::reconcile(root, &policy, orphan.as_ref()).await?;
    if ledger
        .pending
        .as_ref()
        .is_some_and(|p| p.record.interactive)
    {
        let p = ledger.pending.take().unwrap();
        ledger.finish(p.record, End::Cancelled);
    }
    ledger.persist(root, &policy.ledger)?;
    send(&mut output, &orphan).await?;
    let inbox = listen(&policy.socket, policy.mapped_uid)?;
    let mut relay = Relay {
        root,
        ledger,
        queued_client: None,
        running: None,
        policy: Arc::new(policy),
    };
    let result = relay.serve(inbox, &mut input, &mut output).await;
    if let Some(run) = &mut relay.running {
        run.stop(End::LostBridge);
        relay.finish().await?;
    }
    result
}

pub(super) fn output(client: &Option<Client>, bytes: &[u8]) -> io::Result<()> {
    if let Some(c) = client {
        c.try_send(Message::Output {
            stdout: bytes.to_vec(),
        })
        .map_err(|_| Error::other("client too slow"))?;
    }
    Ok(())
}
#[cfg(test)]
#[path = "relay_tests.rs"]
mod tests;
