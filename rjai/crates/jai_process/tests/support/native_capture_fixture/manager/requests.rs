use super::*;

impl ManagerSession {
    pub async fn connect(unit: String, deadline: Instant) -> Result<Self, FixtureFailure> {
        let address = session_unix_address()?;
        let stream = connect_manager_socket(&address, deadline).await?;
        let uid = rustix::process::geteuid().as_raw();
        let connection = timeout_value(
            deadline,
            zbus::connection::Builder::unix_stream(stream)
                .auth_mechanism(AuthMechanism::External)
                .user_id(uid)
                .internal_executor(false)
                .build(),
            FixturePhase::Startup,
            "authenticate to user D-Bus socket",
        )
        .await?;
        let mut session = Self {
            connection: Some(connection),
            events: Events::default(),
            authority: ManagerAuthority::default(),
            unit,
            spec: None,
            health: Health::Usable,
            start: StartEvidence::NotPolled,
        };
        let initialized = async {
            session.register_owner_stream(deadline).await?;
            let owner_reply = session
                .call(
                    DBUS_NAME,
                    DBUS_PATH,
                    DBUS_INTERFACE,
                    "GetNameOwner",
                    &MANAGER_NAME,
                    deadline,
                    FixturePhase::Startup,
                )
                .await?;
            let owner: String = decode_return(owner_reply, FixturePhase::Startup)?;
            session.establish_owner(owner)?;
            session.register_job_stream(deadline).await?;
            let owner = session.owner()?.to_owned();
            let reply = session
                .call(
                    &owner,
                    MANAGER_PATH,
                    MANAGER_INTERFACE,
                    "Subscribe",
                    &(),
                    deadline,
                    FixturePhase::Startup,
                )
                .await?;
            let _: () = decode_return(reply, FixturePhase::Startup)?;
            Ok::<_, FixtureFailure>(())
        }
        .await;
        if let Err(mut failure) = initialized {
            if let Err(shutdown) = session.close(deadline).await {
                failure.append(format!(
                    "manager connection shutdown failed: {}",
                    shutdown.detail
                ));
            }
            return Err(failure);
        }
        Ok(session)
    }

    pub async fn start_service(
        &mut self,
        spec: &ServiceSpec,
        deadline: Instant,
    ) -> Result<ServiceSnapshot, FixtureFailure> {
        if self.health != Health::Usable
            || self.start != StartEvidence::NotPolled
            || self.authority.owner.is_none()
            || self.unit != spec.identity.unit
        {
            return Err(authority_error(
                FixturePhase::Admission,
                "manager session cannot start this fixture unit",
            ));
        }
        if Instant::now() >= deadline {
            return Err(FixtureFailure::new(
                FixturePhase::Admission,
                FixtureFailureClass::Deadline,
                "manager start request reached its deadline before polling",
            ));
        }
        let start_body = start_service_body(spec)?;
        if Instant::now() >= deadline {
            return Err(FixtureFailure::new(
                FixturePhase::Admission,
                FixtureFailureClass::Deadline,
                "manager start preparation reached its deadline before polling",
            ));
        }
        self.spec = Some(spec.clone());
        let owner = self.owner()?.to_owned();
        self.ensure_usable(FixturePhase::Admission)?;
        let connection = self.connection()?.clone();
        let rpc = connection.call_method(
            Some(owner.as_str()),
            MANAGER_PATH,
            Some(MANAGER_INTERFACE),
            "StartTransientUnit",
            &start_body,
        );
        tokio::pin!(rpc);
        let start = &mut self.start;
        let request = std::future::poll_fn(move |context| {
            start.note_request_poll();
            rpc.as_mut().poll(context)
        });
        let response = await_events(
            &mut self.events,
            &mut self.authority,
            &self.unit,
            request,
            deadline,
            FixturePhase::Admission,
        )
        .await;
        let was_polled = self.start != StartEvidence::NotPolled;
        self.health = next_health(
            self.health,
            self.events.poisoned,
            self.authority.lost,
            response.as_ref().err().map(|failure| failure.class),
        );
        let response = match response {
            Ok(response) => response,
            Err(error) => {
                self.start = if was_polled {
                    start_evidence_after_error(error.class)
                } else {
                    StartEvidence::NotPolled
                };
                return Err(error);
            },
        };
        let job: OwnedObjectPath = match decode_return(response, FixturePhase::Admission) {
            Ok(job) => job,
            Err(error) => {
                self.start = StartEvidence::FailedMayHaveCreated;
                return Err(error);
            },
        };
        self.start = StartEvidence::Accepted { job: job.clone() };
        self.wait_for_job(&job, deadline, FixturePhase::Admission)
            .await?;

        let owner = self.owner()?.to_owned();
        let path_message = self
            .call(
                &owner,
                MANAGER_PATH,
                MANAGER_INTERFACE,
                "GetUnit",
                &spec.identity.unit,
                deadline,
                FixturePhase::Admission,
            )
            .await?;
        let path: OwnedObjectPath = decode_return(path_message, FixturePhase::Admission)?;
        self.register_property_stream(&path, deadline).await?;
        let snapshot = self
            .snapshot(&path, deadline, FixturePhase::Admission)
            .await?;
        Ok(snapshot)
    }

    pub async fn accept_controller(
        &mut self,
        listener: &UnixListener,
        deadline: Instant,
    ) -> Result<UnixStream, FixtureFailure> {
        self.with_events(
            async {
                listener
                    .accept()
                    .await
                    .map(|(stream, _)| stream)
                    .map_err(|error| {
                        FixtureFailure::new(
                            FixturePhase::RunnerStartup,
                            FixtureFailureClass::Io,
                            format!("accept controller stream: {error}"),
                        )
                    })
            },
            deadline,
            FixturePhase::RunnerStartup,
            false,
        )
        .await
    }

    pub async fn revalidate_before_admission(
        &mut self,
        active: &ServiceSnapshot,
        deadline: Instant,
    ) -> Result<ServiceSnapshot, FixtureFailure> {
        self.ensure_usable(FixturePhase::Admission)?;
        if !self.events.unit_changed {
            return Ok(active.clone());
        }
        let current = self
            .snapshot(&active.unit_path, deadline, FixturePhase::Admission)
            .await?;
        let spec = self.spec.as_ref().ok_or_else(|| {
            authority_error(
                FixturePhase::Admission,
                "service definition authority is missing",
            )
        })?;
        if let Err(failure) = verify_admission_snapshot(&current, active, spec) {
            self.poison();
            return Err(failure);
        }
        Ok(current)
    }

    pub async fn read_frame(
        &mut self,
        stream: &mut UnixStream,
        deadline: Instant,
        phase: FixturePhase,
    ) -> Result<super::Frame, FixtureFailure> {
        self.with_events(
            read_frame_async(stream, deadline, phase),
            deadline,
            phase,
            false,
        )
        .await
    }

    pub async fn write_frame(
        &mut self,
        stream: &mut UnixStream,
        frame: &super::Frame,
        deadline: Instant,
        phase: FixturePhase,
    ) -> Result<(), FixtureFailure> {
        self.with_events(
            write_frame_async(stream, frame, deadline, phase),
            deadline,
            phase,
            false,
        )
        .await
    }

    async fn register_owner_stream(&mut self, deadline: Instant) -> Result<(), FixtureFailure> {
        let rule = MatchRule::builder()
            .msg_type(Type::Signal)
            .sender(DBUS_NAME)
            .map_err(|error| protocol_error(FixturePhase::Startup, error.to_string()))?
            .path(DBUS_PATH)
            .map_err(|error| protocol_error(FixturePhase::Startup, error.to_string()))?
            .interface(DBUS_INTERFACE)
            .map_err(|error| protocol_error(FixturePhase::Startup, error.to_string()))?
            .member("NameOwnerChanged")
            .map_err(|error| protocol_error(FixturePhase::Startup, error.to_string()))?
            .arg(0, MANAGER_NAME)
            .map_err(|error| protocol_error(FixturePhase::Startup, error.to_string()))?
            .build()
            .to_owned();
        let connection = self.connection()?.clone();
        self.events.owner_changes = Some(
            self.with_events(
                MessageStream::for_match_rule(rule, &connection, None),
                deadline,
                FixturePhase::Startup,
                true,
            )
            .await?,
        );
        Ok(())
    }

    async fn register_job_stream(&mut self, deadline: Instant) -> Result<(), FixtureFailure> {
        let owner = self.owner()?.to_owned();
        let rule = MatchRule::builder()
            .msg_type(Type::Signal)
            .sender(owner)
            .map_err(|error| protocol_error(FixturePhase::Startup, error.to_string()))?
            .path(MANAGER_PATH)
            .map_err(|error| protocol_error(FixturePhase::Startup, error.to_string()))?
            .interface(MANAGER_INTERFACE)
            .map_err(|error| protocol_error(FixturePhase::Startup, error.to_string()))?
            .member("JobRemoved")
            .map_err(|error| protocol_error(FixturePhase::Startup, error.to_string()))?
            .arg(2, &self.unit)
            .map_err(|error| protocol_error(FixturePhase::Startup, error.to_string()))?
            .build()
            .to_owned();
        let connection = self.connection()?.clone();
        self.events.jobs = Some(
            self.with_events(
                MessageStream::for_match_rule(rule, &connection, None),
                deadline,
                FixturePhase::Startup,
                true,
            )
            .await?,
        );
        Ok(())
    }

    pub(super) async fn register_property_stream(
        &mut self,
        path: &OwnedObjectPath,
        deadline: Instant,
    ) -> Result<(), FixtureFailure> {
        let owner = self.owner()?.to_owned();
        let rule = MatchRule::builder()
            .msg_type(Type::Signal)
            .sender(owner)
            .map_err(|error| protocol_error(FixturePhase::Admission, error.to_string()))?
            .path(path.as_str())
            .map_err(|error| protocol_error(FixturePhase::Admission, error.to_string()))?
            .interface(PROPERTIES_INTERFACE)
            .map_err(|error| protocol_error(FixturePhase::Admission, error.to_string()))?
            .member("PropertiesChanged")
            .map_err(|error| protocol_error(FixturePhase::Admission, error.to_string()))?
            .build()
            .to_owned();
        let connection = self.connection()?.clone();
        self.events.properties = Some(
            self.with_events(
                MessageStream::for_match_rule(rule, &connection, None),
                deadline,
                FixturePhase::Admission,
                true,
            )
            .await?,
        );
        self.events.properties_path = Some(path.to_string());
        Ok(())
    }

    pub(super) async fn call<B>(
        &mut self,
        destination: &str,
        path: &str,
        interface: &str,
        method: &str,
        body: &B,
        deadline: Instant,
        phase: FixturePhase,
    ) -> Result<Message, FixtureFailure>
    where
        B: zbus::zvariant::export::serde::Serialize + zbus::zvariant::DynamicType,
    {
        self.ensure_usable(phase)?;
        let connection = self.connection()?.clone();
        let future = connection.call_method(Some(destination), path, Some(interface), method, body);
        self.with_events(future, deadline, phase, true).await
    }

    pub(super) async fn call_properties(
        &mut self,
        path: &OwnedObjectPath,
        interface: &str,
        deadline: Instant,
        phase: FixturePhase,
    ) -> Result<HashMap<String, OwnedValue>, FixtureFailure> {
        let owner = self.owner()?.to_owned();
        let path = path.to_string();
        let message = self
            .call(
                &owner,
                &path,
                PROPERTIES_INTERFACE,
                "GetAll",
                &interface,
                deadline,
                phase,
            )
            .await?;
        decode_return(message, phase).map_err(|failure| {
            protocol_error(
                phase,
                format!("decode {interface} GetAll reply: {}", failure.detail),
            )
        })
    }

    async fn read_unit_properties(
        &mut self,
        path: &OwnedObjectPath,
        deadline: Instant,
        phase: FixturePhase,
    ) -> Result<UnitProperties, FixtureFailure> {
        let properties = self
            .call_properties(path, UNIT_INTERFACE, deadline, phase)
            .await?;
        UnitProperties::decode(properties, phase)
    }

    async fn read_service_properties(
        &mut self,
        path: &OwnedObjectPath,
        deadline: Instant,
        phase: FixturePhase,
    ) -> Result<ServiceProperties, FixtureFailure> {
        let properties = self
            .call_properties(path, SERVICE_INTERFACE, deadline, phase)
            .await?;
        ServiceProperties::decode(properties, phase)
    }

    pub(super) async fn snapshot(
        &mut self,
        path: &OwnedObjectPath,
        deadline: Instant,
        phase: FixturePhase,
    ) -> Result<ServiceSnapshot, FixtureFailure> {
        loop {
            self.events.unit_changed = false;
            let unit = self.read_unit_properties(path, deadline, phase).await?;
            let service = self.read_service_properties(path, deadline, phase).await?;
            let snapshot = ServiceSnapshot::from_properties(
                self.unit.clone(),
                path.clone(),
                self.owner()?.to_owned(),
                unit,
                service,
            );
            let signal = std::future::poll_fn(|context| {
                Poll::Ready(
                    poll_owner_signal(&mut self.events.owner_changes, context)
                        .or_else(|| poll_property_signal(&mut self.events.properties, context)),
                )
            })
            .await;
            if let Some(signal) = signal {
                handle_signal(
                    signal,
                    &mut self.events,
                    &mut self.authority,
                    &self.unit,
                    phase,
                )?;
            }
            if self.authority.lost || self.events.poisoned {
                return Err(authority_error(
                    phase,
                    "systemd manager event stream failed during snapshot",
                ));
            }
            if Instant::now() >= deadline {
                return Err(FixtureFailure::new(
                    phase,
                    FixtureFailureClass::Deadline,
                    "systemd property snapshot reached its absolute deadline",
                ));
            }
            if !take_snapshot_dirty(&mut self.events) {
                return Ok(snapshot);
            }
        }
    }
}

pub(super) fn start_service_body(
    spec: &ServiceSpec,
) -> Result<StartServiceBody<'_>, FixtureFailure> {
    Ok((
        spec.identity.unit.as_str(),
        "fail",
        service_properties(spec)?,
        Vec::new(),
    ))
}

pub(super) fn service_properties(
    spec: &ServiceSpec,
) -> Result<Vec<(String, OwnedValue)>, FixtureFailure> {
    let mut properties = HashMap::new();
    insert_property(&mut properties, "Type", "exec".to_owned())?;
    insert_property(
        &mut properties,
        "WorkingDirectory",
        spec.identity.root.clone(),
    )?;
    insert_property(&mut properties, "KillMode", "control-group".to_owned())?;
    insert_property(&mut properties, "SendSIGKILL", true)?;
    insert_property(&mut properties, "Restart", "no".to_owned())?;
    insert_property(
        &mut properties,
        "TimeoutStartUSec",
        SERVICE_START_TIMEOUT_USEC,
    )?;
    insert_property(
        &mut properties,
        "TimeoutStopUSec",
        SERVICE_STOP_TIMEOUT_USEC,
    )?;
    insert_property(&mut properties, "RuntimeMaxUSec", SERVICE_RUNTIME_MAX_USEC)?;
    insert_property(&mut properties, "MemoryMax", SERVICE_MEMORY_MAX)?;
    insert_property(&mut properties, "MemorySwapMax", SERVICE_MEMORY_SWAP_MAX)?;
    insert_property(&mut properties, "TasksMax", SERVICE_TASKS_MAX)?;
    insert_property(&mut properties, "AddRef", true)?;

    let executable = spec.identity.executable.clone();
    let argv = vec![
        executable.clone(),
        "--ignored".to_owned(),
        "--exact".to_owned(),
        spec.identity.entry.clone(),
        "--nocapture".to_owned(),
        "--test-threads=1".to_owned(),
    ];
    insert_property(&mut properties, "ExecStart", vec![(
        executable, argv, false,
    )])?;
    insert_property(&mut properties, "Environment", spec.environment.clone())?;
    let mut properties: Vec<_> = properties.into_iter().collect();
    properties.sort_by(|left, right| left.0.cmp(&right.0));
    Ok(properties)
}

pub(super) fn insert_property<T>(
    properties: &mut HashMap<String, OwnedValue>,
    name: &str,
    value: T,
) -> Result<(), FixtureFailure>
where
    T: Into<Value<'static>> + zbus::zvariant::DynamicType,
{
    let value = Value::new(value)
        .try_to_owned()
        .map_err(|error| protocol_error(FixturePhase::Admission, error.to_string()))?;
    if properties.insert(name.to_owned(), value).is_some() {
        return Err(protocol_error(
            FixturePhase::Admission,
            format!("duplicate transient service property {name}"),
        ));
    }
    Ok(())
}

pub(super) fn session_unix_address() -> Result<SocketAddrUnix, FixtureFailure> {
    let address = Address::session().map_err(|error| {
        FixtureFailure::new(
            FixturePhase::Startup,
            FixtureFailureClass::Io,
            format!("resolve user D-Bus address: {error}"),
        )
    })?;
    match address.transport() {
        Transport::Unix(unix) => match unix.path() {
            UnixSocket::File(path) => SocketAddrUnix::new(path).map_err(|error| {
                FixtureFailure::new(
                    FixturePhase::Startup,
                    FixtureFailureClass::Io,
                    format!("parse user D-Bus socket path: {error}"),
                )
            }),
            #[cfg(target_os = "linux")]
            UnixSocket::Abstract(name) => {
                use std::os::unix::ffi::OsStrExt;
                SocketAddrUnix::new_abstract_name(name.as_os_str().as_bytes()).map_err(|error| {
                    FixtureFailure::new(
                        FixturePhase::Startup,
                        FixtureFailureClass::Io,
                        format!("parse abstract user D-Bus socket: {error}"),
                    )
                })
            },
            UnixSocket::Dir(_) | UnixSocket::TmpDir(_) => Err(FixtureFailure::new(
                FixturePhase::Startup,
                FixtureFailureClass::Admission,
                "user D-Bus address is not a connectable Unix socket",
            )),
            _ => Err(FixtureFailure::new(
                FixturePhase::Startup,
                FixtureFailureClass::Admission,
                "user D-Bus address uses an unsupported Unix socket form",
            )),
        },
        _ => Err(FixtureFailure::new(
            FixturePhase::Startup,
            FixtureFailureClass::Admission,
            "fixture requires the existing user manager on a Unix socket",
        )),
    }
}

async fn connect_manager_socket(
    address: &SocketAddrUnix,
    deadline: Instant,
) -> Result<UnixStream, FixtureFailure> {
    super::ensure_deadline(
        deadline,
        FixturePhase::Startup,
        "connect user-manager Unix socket",
    )?;
    let (fd, connected) = start_nonblocking_connect(address)?;
    let stream = StdUnixStream::from(fd);
    stream.set_nonblocking(true).map_err(|error| {
        FixtureFailure::new(
            FixturePhase::Startup,
            FixtureFailureClass::Io,
            format!("set manager socket nonblocking: {error}"),
        )
    })?;
    let stream = UnixStream::from_std(stream).map_err(|error| {
        FixtureFailure::new(
            FixturePhase::Startup,
            FixtureFailureClass::Io,
            format!("register manager socket with Tokio: {error}"),
        )
    })?;
    if !connected {
        timeout_value(
            deadline,
            async {
                stream.writable().await?;
                match stream.take_error()? {
                    Some(error) => Err(error),
                    None => Ok(()),
                }
            },
            FixturePhase::Startup,
            "connect user-manager Unix socket",
        )
        .await?;
    }
    super::ensure_deadline(
        deadline,
        FixturePhase::Startup,
        "connect user-manager Unix socket",
    )?;
    Ok(stream)
}

pub(super) async fn timeout_value<T, F, E>(
    deadline: Instant,
    future: F,
    phase: FixturePhase,
    label: &str,
) -> Result<T, FixtureFailure>
where
    F: Future<Output = Result<T, E>>,
    E: IntoFixtureFailure,
{
    tokio::time::timeout_at(deadline.into(), future)
        .await
        .map_err(|_| {
            FixtureFailure::new(
                phase,
                FixtureFailureClass::Deadline,
                format!("{label} exceeded its absolute deadline"),
            )
        })?
        .map_err(|error| error.into_fixture_failure(phase))
}

pub(super) fn decode_return<T>(message: Message, phase: FixturePhase) -> Result<T, FixtureFailure>
where
    T: zbus::zvariant::export::serde::de::DeserializeOwned + zbus::zvariant::Type,
{
    if message.header().message_type() != Type::MethodReturn {
        return Err(protocol_error(
            phase,
            "manager response was not a method return",
        ));
    }
    message.body().deserialize().map_err(|error| {
        protocol_error(phase, format!("decode user-manager method return: {error}"))
    })
}

pub(super) type StartServiceBody<'a> = (
    &'a str,
    &'a str,
    Vec<(String, OwnedValue)>,
    Vec<(String, Vec<(String, OwnedValue)>)>,
);
