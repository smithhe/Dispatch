use super::super::*;

// -----------------------------------------------------------------------
// Deterministic in-process mock ACP stdio transport for Antigravity tests
// -----------------------------------------------------------------------

type AcpMockHandler = dyn Fn(
        Option<PathBuf>,
        mpsc::Receiver<Value>,
        mpsc::Sender<Value>,
        Arc<AtomicBool>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
    + Send
    + Sync;

struct InMemoryAcpConnection {
    to_server: mpsc::Sender<Value>,
    from_server: mpsc::Receiver<Value>,
    alive: Arc<AtomicBool>,
    terminated: Arc<AtomicBool>,
    os_sandbox_active: bool,
}

#[async_trait]
impl AcpChatConnection for InMemoryAcpConnection {
    async fn send_frame(&mut self, frame: Value) -> Result<(), ChatProviderError> {
        self.to_server
            .send(frame)
            .await
            .map_err(|_| ChatProviderError::Unavailable {
                reason: "mock ACP server disconnected".to_string(),
                retryable: true,
            })
    }

    async fn recv_frame(&mut self) -> Result<Option<Value>, ChatProviderError> {
        Ok(self.from_server.recv().await)
    }

    fn drain_stale_frames(&mut self) {
        while self.from_server.try_recv().is_ok() {}
    }

    fn is_alive(&self) -> bool {
        self.alive.load(Ordering::SeqCst) && !self.terminated.load(Ordering::SeqCst)
    }

    fn os_sandbox_active(&self) -> bool {
        self.os_sandbox_active
    }

    async fn terminate(&mut self) {
        self.terminated.store(true, Ordering::SeqCst);
        self.alive.store(false, Ordering::SeqCst);
    }
}

pub(super) struct ScriptedAcpTransport {
    handlers: Arc<StdMutex<VecDeque<Box<AcpMockHandler>>>>,
    pub(super) connect_cwds: Arc<StdMutex<Vec<Option<PathBuf>>>>,
    connect_sandbox_modes: Arc<StdMutex<Vec<AcpOsSandboxMode>>>,
    terminated_flags: Arc<StdMutex<Vec<Arc<AtomicBool>>>>,
    default_resolved_cwd: Option<PathBuf>,
    os_sandbox_active: bool,
}

impl ScriptedAcpTransport {
    pub(super) fn new() -> Self {
        Self {
            handlers: Arc::new(StdMutex::new(VecDeque::new())),
            connect_cwds: Arc::new(StdMutex::new(Vec::new())),
            connect_sandbox_modes: Arc::new(StdMutex::new(Vec::new())),
            terminated_flags: Arc::new(StdMutex::new(Vec::new())),
            default_resolved_cwd: None,
            os_sandbox_active: false,
        }
    }

    pub(super) fn with_os_sandbox_active(mut self, active: bool) -> Self {
        self.os_sandbox_active = active;
        self
    }

    pub(super) fn with_default_resolved_cwd(mut self, cwd: PathBuf) -> Self {
        self.default_resolved_cwd = Some(cwd);
        self
    }

    pub(super) fn push_connection<F, Fut>(&self, f: F)
    where
        F: Fn(Option<PathBuf>, mpsc::Receiver<Value>, mpsc::Sender<Value>, Arc<AtomicBool>) -> Fut
            + Send
            + Sync
            + 'static,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        self.handlers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push_back(Box::new(move |cwd, rx, tx, alive| {
                Box::pin(f(cwd, rx, tx, alive))
            }));
    }

    pub(super) fn connect_cwds(&self) -> Vec<Option<PathBuf>> {
        self.connect_cwds
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub(super) fn connect_sandbox_modes(&self) -> Vec<AcpOsSandboxMode> {
        self.connect_sandbox_modes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub(super) fn terminated_flags(&self) -> Vec<bool> {
        self.terminated_flags
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .map(|f| f.load(Ordering::SeqCst))
            .collect()
    }
}

#[async_trait]
impl AcpChatTransport for ScriptedAcpTransport {
    async fn connect(
        &self,
        working_directory: Option<&Path>,
        isolate_git_config: bool,
    ) -> Result<(Box<dyn AcpChatConnection>, PathBuf), ChatProviderError> {
        self.connect_with_sandbox(
            working_directory,
            isolate_git_config,
            AcpOsSandboxMode::WorkspaceWrite,
        )
        .await
    }

    async fn connect_with_sandbox(
        &self,
        working_directory: Option<&Path>,
        _isolate_git_config: bool,
        sandbox_mode: AcpOsSandboxMode,
    ) -> Result<(Box<dyn AcpChatConnection>, PathBuf), ChatProviderError> {
        let wd = working_directory.map(Path::to_path_buf);
        self.connect_cwds
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(wd.clone());
        self.connect_sandbox_modes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(sandbox_mode);
        let handler = self
            .handlers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pop_front()
            .ok_or_else(|| ChatProviderError::Unavailable {
                reason: "unexpected extra mock ACP connection".to_string(),
                retryable: false,
            })?;
        let (client_tx, server_rx) = mpsc::channel::<Value>(64);
        let (server_tx, client_rx) = mpsc::channel::<Value>(64);
        let alive = Arc::new(AtomicBool::new(true));
        let terminated = Arc::new(AtomicBool::new(false));
        self.terminated_flags
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(Arc::clone(&terminated));
        let resolved_cwd = wd.clone().unwrap_or_else(|| {
            self.default_resolved_cwd
                .clone()
                .unwrap_or_else(|| PathBuf::from("/tmp/mock-acp-ephemeral-0700"))
        });
        let task_alive = Arc::clone(&alive);
        tokio::spawn(async move {
            handler(wd, server_rx, server_tx, Arc::clone(&task_alive)).await;
            task_alive.store(false, Ordering::SeqCst);
        });
        Ok((
            Box::new(InMemoryAcpConnection {
                to_server: client_tx,
                from_server: client_rx,
                alive,
                terminated,
                os_sandbox_active: self.os_sandbox_active,
            }),
            resolved_cwd,
        ))
    }
}

pub(super) fn sample_turn_request(
    turn_id: &str,
    turn_seq: i64,
    autonomy: ChatAutonomyMode,
) -> ChatProviderTurnRequest {
    ChatProviderTurnRequest {
        org_id: OrgId::new("org_1").unwrap(),
        session_id: ChatSessionId::new("chat_1").unwrap(),
        turn_id: ChatTurnId::new(turn_id).unwrap(),
        turn_seq,
        agent_id: AgentId::new("agent_1").unwrap(),
        agent_name: "Antigravity".into(),
        agent_role: "Engineer".into(),
        model: None,
        profile: None,
        prompt: format!("Turn {turn_seq} prompt"),
        workspace_context: String::new(),
        history: Vec::new(),
        effective_autonomy: autonomy,
        working_directory: Some("/tmp/wt-alpha".into()),
        repository: Some("acme/core".into()),
        base_ref: Some("main".into()),
        existing_handle: None,
        mcp_bridge: None,
        timeout: Duration::from_secs(5),
        approval_bridge: None,
        approval_timeout: None,
    }
}
