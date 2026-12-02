//! Same tests compile against the pre-candidate public loader/list_nodes.
#[cfg(unix)]
mod unix {
    use std::{
        io::{BufRead, BufReader, Read, Write},
        os::unix::net::{UnixListener, UnixStream},
        sync::{
            Arc, Mutex,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
        thread,
    };
    struct Peer {
        path: std::path::PathBuf,
        stop: Arc<AtomicBool>,
        thread: Option<thread::JoinHandle<()>>,
        accepts: Arc<AtomicUsize>,
        hits: Arc<AtomicUsize>,
        active: Arc<Mutex<Vec<UnixStream>>>,
        /// Per-connection command-name trace, indexed by accept order. The
        /// message-bus read connection (C41) is the one that never sends a
        /// command: it carries only the go-redis init handshake.
        traces: Arc<Mutex<Vec<Vec<String>>>>,
    }
    impl Peer {
        fn new(mode: &'static str) -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let path = std::env::temp_dir().join(format!(
                "lk-retry-{}-{}.sock",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::SeqCst)
            ));
            let listener = UnixListener::bind(&path).unwrap();
            let stop = Arc::new(AtomicBool::new(false));
            let accepts = Arc::new(AtomicUsize::new(0));
            let hits = Arc::new(AtomicUsize::new(0));
            let active = Arc::new(Mutex::new(Vec::new()));
            let current = active.clone();
            let traces = Arc::new(Mutex::new(Vec::new()));
            let recorded = traces.clone();
            let (s, a, h) = (stop.clone(), accepts.clone(), hits.clone());
            let task = thread::spawn(move || {
                let mut workers = Vec::new();
                for item in listener.incoming() {
                    if s.load(Ordering::SeqCst) {
                        break;
                    }
                    let Ok(mut stream) = item else { break };
                    current.lock().unwrap().push(stream.try_clone().unwrap());
                    let n = a.fetch_add(1, Ordering::SeqCst);
                    let h = h.clone();
                    let rec = recorded.clone();
                    workers.push(thread::spawn(move || {
                        {
                            let mut t = rec.lock().unwrap();
                            if t.len() <= n {
                                t.resize(n + 1, Vec::new());
                            }
                        }
                        stream
                            .set_read_timeout(Some(std::time::Duration::from_secs(10)))
                            .unwrap();
                        let mut reader = BufReader::new(stream.try_clone().unwrap());
                        if mode == "setup-eof" && n < 3 {
                            assert!(read_command(&mut reader).is_some());
                            if let Err(error) = stream.shutdown(std::net::Shutdown::Write) {
                                assert!(
                                    matches!(
                                        error.kind(),
                                        std::io::ErrorKind::NotConnected
                                            | std::io::ErrorKind::BrokenPipe
                                    ),
                                    "unexpected half-close failure: {error}"
                                );
                            }
                            let mut drain = Vec::new();
                            let _ = reader.read_to_end(&mut drain);
                            return;
                        }
                        while let Some(args) = read_command(&mut reader) {
                            let cmd = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
                            rec.lock().unwrap()[n].push(cmd.clone());
                            let response: &[u8] = if cmd == "HELLO" {
                                b"-ERR unknown command 'hello'\r\n".as_slice()
                            } else if cmd == "PING" {
                                let n = if mode == "ping-loading" {
                                    h.fetch_add(1, Ordering::SeqCst)
                                } else {
                                    9
                                };
                                if n < 3 {
                                    b"-LOADING loading actual scripted dependency\r\n"
                                } else {
                                    b"+PONG\r\n"
                                }
                            } else if cmd == "HVALS" {
                                let n = if mode == "hvals-tryagain" {
                                    h.fetch_add(1, Ordering::SeqCst)
                                } else {
                                    9
                                };
                                if n < 3 {
                                    b"-TRYAGAIN actual scripted dependency\r\n"
                                } else {
                                    b"*0\r\n"
                                }
                            } else {
                                b"+OK\r\n"
                            };
                            if let Err(error) = stream.write_all(response) {
                                assert!(
                                    matches!(
                                        error.kind(),
                                        std::io::ErrorKind::NotConnected
                                            | std::io::ErrorKind::BrokenPipe
                                    ),
                                    "unexpected response-write failure: {error}"
                                );
                                break;
                            }
                        }
                    }));
                }
                for worker in workers {
                    worker.join().unwrap()
                }
            });

            Self {
                path,
                stop,
                thread: Some(task),
                accepts,
                hits,
                active,
                traces,
            }
        }
    }
    impl Drop for Peer {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::SeqCst);
            for stream in self.active.lock().unwrap().drain(..) {
                let _ = stream.shutdown(std::net::Shutdown::Both);
            }
            let _ = UnixStream::connect(&self.path);
            if let Some(t) = self.thread.take() {
                t.join().unwrap()
            }
            let _ = std::fs::remove_file(&self.path);
        }
    }
    fn read_command(reader: &mut BufReader<UnixStream>) -> Option<Vec<Vec<u8>>> {
        let mut line = String::new();
        reader.read_line(&mut line).ok()?;
        let count: usize = line.strip_prefix('*')?.trim_end().parse().ok()?;
        let mut args = Vec::new();
        for _ in 0..count {
            line.clear();
            reader.read_line(&mut line).ok()?;
            let len: usize = line.strip_prefix('$')?.trim_end().parse().ok()?;
            let mut data = vec![0; len];
            reader.read_exact(&mut data).ok()?;
            let mut crlf = [0; 2];
            reader.read_exact(&mut crlf).ok()?;
            if crlf != *b"\r\n" {
                return None;
            }
            args.push(data)
        }
        Some(args)
    }
    async fn list_nodes_against(peer: &Peer) -> Result<String, crate::cli_nodes::NodeListError> {
        let config = peer.path.with_extension("yaml");
        std::fs::write(
            &config,
            format!(
                "redis:\n  address: '{}'\nlogging:\n  level: error\n",
                peer.path.display()
            ),
        )
        .unwrap();
        let info = lk_config::ProgramInfo {
            binary_name: "livekit-server".into(),
            product_version: "1.13.10".into(),
            compat_version: "1.13.10",
        };
        let args = vec![
            "livekit-server".into(),
            "--config".into(),
            config.as_os_str().to_owned(),
            "list-nodes".into(),
        ];
        let lk_config::EntryAction::ListNodes(cfg) =
            lk_config::parse(args, &lk_config::Env::default(), &info).unwrap()
        else {
            panic!("public list-nodes action")
        };
        let result = crate::cli_nodes::list_nodes(&cfg).await;
        let _ = std::fs::remove_file(&config);
        result
    }
    async fn run(mode: &'static str) -> Peer {
        let peer = Peer::new(mode);
        let result = list_nodes_against(&peer).await;
        assert!(
            result.is_ok(),
            "genuine transient dependency must recover: {result:?}"
        );
        // C41: `list-nodes` builds the message bus (redisbus.New), whose read
        // worker dials a SECOND, dedicated pubsub connection. `spawn_message_bus`
        // is awaited before HVALS, so that connection is already established when
        // list_nodes returns — the accept count is deterministic, not a race.
        if mode == "setup-eof" {
            // 4 command-path dials (three half-closed setup EOFs then the working
            // connection) + 1 message-bus read connection.
            assert_eq!(peer.accepts.load(Ordering::SeqCst), 5)
        } else {
            // The command path reuses one pooled connection across its retries;
            // the message bus adds exactly one more. The bus connection sends no
            // PING/HVALS, so the retry hit count is unchanged at 4.
            assert_eq!(peer.hits.load(Ordering::SeqCst), 4);
            assert_eq!(peer.accepts.load(Ordering::SeqCst), 2)
        }
        peer
    }
    #[tokio::test]
    async fn old_public_recovers_three_real_setup_eofs() {
        run("setup-eof").await;
    }
    #[tokio::test]
    async fn old_public_recovers_three_real_ping_loading_replies() {
        run("ping-loading").await;
    }
    #[tokio::test]
    async fn old_public_recovers_three_real_hvals_tryagain_replies() {
        run("hvals-tryagain").await;
    }

    /// C41 `list-nodes.PSRPCMessageBusSecondRedisConnection`: the second connection
    /// the message-bus read worker dials is a pubsub READ connection — it carries
    /// only the go-redis init handshake (hello + the two `client setinfo` identity
    /// commands in this RESP2 mock) and never a PING, HVALS or SUBSCRIBE, because
    /// `list-nodes` never starts the router. The command connection is the one that
    /// runs PING + HVALS. Removing the bus dial drops accepts to 1 and leaves no
    /// init-only connection, so this assertion is falsifiable.
    #[tokio::test]
    async fn message_bus_read_connection_is_init_only() {
        // "bus-normal": PING and HVALS each succeed on the first reply, so the
        // command connection's trace is the clean init + Ping + HVals sequence.
        let peer = Peer::new("bus-normal");
        let result = list_nodes_against(&peer).await;
        assert!(result.is_ok(), "list-nodes must succeed: {result:?}");
        assert_eq!(peer.accepts.load(Ordering::SeqCst), 2);
        let traces = peer.traces.lock().unwrap().clone();
        assert_eq!(
            traces.len(),
            2,
            "command connection + message-bus connection"
        );
        let mut init_only = Vec::new();
        let mut command = Vec::new();
        for trace in &traces {
            if trace.iter().any(|c| c == "PING" || c == "HVALS") {
                command.push(trace.clone());
            } else {
                init_only.push(trace.clone());
            }
        }
        assert_eq!(command.len(), 1, "exactly one connection runs the commands");
        assert_eq!(
            command[0],
            vec!["HELLO", "CLIENT", "CLIENT", "PING", "HVALS"],
            "command connection: init handshake then Ping + HVals"
        );
        assert_eq!(init_only.len(), 1, "exactly one init-only read connection");
        assert_eq!(
            init_only[0],
            vec!["HELLO", "CLIENT", "CLIENT"],
            "message-bus connection carries only the init handshake, no subscribe/command"
        );
    }
}

/// C118-c2 `port`-semantics consumer coverage. The Go18 differential above
/// proves what the fixed oracle resolves `TCPAddr.Port` to; this proves the
/// number actually reaches the socket, which is the only way a wrong-but-
/// well-formed port could ever be caught from the Rust side. Everything here
/// lives outside the sealed oracle inputs (`SOURCE.json` targets/assets/context)
/// so no re-seal is required.
#[cfg(unix)]
mod tcp_port {
    use std::io::{BufRead, BufReader, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::thread;
    use std::time::Duration;

    /// One mock Redis: the kernel picks the port, every accepted connection
    /// records the destination address it was dialled to.
    struct Peer {
        port: u16,
        destinations: Arc<Mutex<Vec<String>>>,
        stop: Arc<AtomicBool>,
        commands: Arc<Mutex<Vec<String>>>,
    }

    impl Peer {
        fn bind() -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let port = listener.local_addr().unwrap().port();
            Self::listen(listener, port)
        }

        fn bind_to(sock: &str, port: u16) -> Self {
            Self::listen(TcpListener::bind((sock, port)).unwrap(), port)
        }

        fn listen(listener: TcpListener, port: u16) -> Self {
            listener.set_nonblocking(true).unwrap();
            let stop = Arc::new(AtomicBool::new(false));
            let destinations = Arc::new(Mutex::new(Vec::new()));
            let commands = Arc::new(Mutex::new(Vec::new()));
            let (s, d, c) = (stop.clone(), destinations.clone(), commands.clone());
            thread::spawn(move || {
                while !s.load(Ordering::SeqCst) {
                    let Ok((mut stream, _)) = listener.accept() else {
                        thread::sleep(Duration::from_millis(20));
                        continue;
                    };
                    // An accepted socket inherits the listener's non-blocking mode
                    // on macOS/BSD, which turns a normal read wait into WouldBlock.
                    stream.set_nonblocking(false).unwrap();
                    d.lock()
                        .unwrap()
                        .push(stream.local_addr().unwrap().to_string());
                    let (s, c) = (s.clone(), c.clone());
                    thread::spawn(move || {
                        let _ = serve(stream, s, c);
                    });
                }
            });
            Self {
                port,
                destinations,
                stop,
                commands,
            }
        }

        /// Ports as observed at the socket, so a shift by one is visible.
        fn observed_ports(&self) -> Vec<u16> {
            self.destinations
                .lock()
                .unwrap()
                .iter()
                .map(|entry| entry.rsplit(':').next().unwrap().parse().unwrap())
                .collect()
        }
    }

    impl Drop for Peer {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::SeqCst);
        }
    }

    fn serve(
        mut stream: TcpStream,
        stop: Arc<AtomicBool>,
        commands: Arc<Mutex<Vec<String>>>,
    ) -> std::io::Result<()> {
        stream.set_read_timeout(Some(Duration::from_secs(5)))?;
        let mut reader = BufReader::new(stream.try_clone()?);
        while !stop.load(Ordering::SeqCst) {
            let Some(args) = read_command(&mut reader) else {
                return Ok(());
            };
            let cmd = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
            commands.lock().unwrap().push(cmd.clone());
            let response: &[u8] = match cmd.as_str() {
                // The framing a real Redis 8 gives `hello 3`: a RESP3 map whose
                // `proto` says 3, which is what makes `Session::open` take its
                // resp3 branch and finish the go-redis init pipeline.
                "HELLO" => b"%3\r\n$6\r\nserver\r\n$5\r\nredis\r\n$7\r\nversion\r\n$6\r\n8.10.3\r\n\
                             $5\r\nproto\r\n:3\r\n",
                "PING" => b"+PONG\r\n",
                "HVALS" => b"*0\r\n",
                _ => b"+OK\r\n",
            };
            stream.write_all(response)?;
        }
        Ok(())
    }

    fn read_command<R: BufRead>(reader: &mut R) -> Option<Vec<Vec<u8>>> {
        let mut line = String::new();
        reader.read_line(&mut line).ok()?;
        let count: usize = line.strip_prefix('*')?.trim_end().parse().ok()?;
        let mut args = Vec::new();
        for _ in 0..count {
            line.clear();
            reader.read_line(&mut line).ok()?;
            let len: usize = line.strip_prefix('$')?.trim_end().parse().ok()?;
            let mut data = vec![0; len];
            reader.read_exact(&mut data).ok()?;
            let mut crlf = [0; 2];
            reader.read_exact(&mut crlf).ok()?;
            if crlf != *b"\r\n" {
                return None;
            }
            args.push(data);
        }
        Some(args)
    }

    async fn list_nodes_at(address: &str) -> Result<String, crate::cli_nodes::NodeListError> {
        let config = std::env::temp_dir().join(format!(
            "lk-port-{}-{}.yaml",
            std::process::id(),
            address.replace([':', '.'], "-")
        ));
        std::fs::write(
            &config,
            format!("redis:\n  address: '{address}'\nlogging:\n  level: error\n"),
        )
        .unwrap();
        let info = lk_config::ProgramInfo {
            binary_name: "livekit-server".into(),
            product_version: "1.13.10".into(),
            compat_version: "1.13.10",
        };
        let args = vec![
            "livekit-server".into(),
            "--config".into(),
            config.as_os_str().to_owned(),
            "list-nodes".into(),
        ];
        let lk_config::EntryAction::ListNodes(cfg) =
            lk_config::parse(args, &lk_config::Env::default(), &info).unwrap()
        else {
            panic!("public list-nodes action")
        };
        let result = crate::cli_nodes::list_nodes(&cfg).await;
        let _ = std::fs::remove_file(&config);
        result
    }

    /// The port the CLI actually puts on the wire, read back at the socket. A
    /// listener is bound to a kernel-chosen port, the config carries that literal
    /// host:port, and the full `list-nodes` consumer path (public loader ->
    /// emulated go-redis init -> `HVALS nodes`) completes over it. Every accepted
    /// connection reports its own destination address, and a second listener stays
    /// untouched, which is what rules out a `:6379`-style default.
    #[tokio::test]
    async fn real_consumer_tcp_dial_reaches_the_configured_port() {
        let target = Peer::bind();
        let canary = Peer::bind();
        assert_ne!(target.port, 6379, "an ephemeral port exposes any default");
        assert_ne!(target.port, canary.port, "two distinct ports are observable");
        let address = format!("127.0.0.1:{}", target.port);
        let result = list_nodes_at(&address).await;
        thread::sleep(Duration::from_millis(150));
        let ports = target.observed_ports();
        assert!(
            result.is_ok(),
            "mock Redis on {address} must serve list-nodes: {result:?} ports={ports:?} \
             cmds={:?}",
            target.commands.lock().unwrap().clone()
        );
        assert!(!ports.is_empty(), "the consumer must open a connection");
        assert!(
            ports.iter().all(|port| *port == target.port),
            "every dial must land on the configured port, got {ports:?}"
        );
        let commands = target.commands.lock().unwrap().clone();
        for expected in ["HELLO", "CLIENT", "PING", "HVALS"] {
            assert!(
                commands.iter().any(|cmd| cmd == expected),
                "the init pipeline must reach {expected} on the dialled socket: {commands:?}"
            );
        }
        assert!(
            canary.observed_ports().is_empty(),
            "no other port may be dialled"
        );
    }

    /// Go's `net.SplitHostPort` shape, used only to bind the listener that
    /// observes the dial; the port under test comes from the harness truth file.
    fn split_host_port(address: &str) -> (String, u16) {
        let (host, port) = address.rsplit_once(':').expect("host:port");
        (host.trim_start_matches('[').trim_end_matches(']').to_string(), port.parse().unwrap())
    }

    /// Two-sided live control: for these same address strings the fixed Go
    /// oracle reports `TCPAddr.Port`, the harness independently recorded which
    /// ports it bound, and the consumer is proven to dial exactly those.
    /// `truth.json` exists so a tampered `port` in the Go file has something
    /// non-self-referential to disagree with.
    #[tokio::test]
    #[ignore = "requires the live Go18 actual plus its independent bound-port truth"]
    async fn real_consumer_port_matches_the_live_go_actual() {
        let actual = std::env::var_os("LIVEKIT_REDIS_PORT_LIVE_ACTUAL").expect("live Go18 rows");
        let truth = std::env::var_os("LIVEKIT_REDIS_PORT_LIVE_TRUTH").expect("bound-port truth");
        let truth: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(truth).unwrap()).unwrap();
        let rows: Vec<serde_json::Value> = std::fs::read_to_string(actual)
            .unwrap()
            .lines()
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_str(line).expect("live Go18 JSONL row"))
            .collect();
        assert_eq!(rows.len(), 4, "complete live inventory");
        for row in &rows {
            let id = row["id"].as_str().unwrap();
            let go_port = row["port"].as_u64().unwrap();
            let bound = truth[id].as_u64().unwrap_or_else(|| panic!("{id}: no bound-port truth"));
            assert_eq!(go_port, bound, "{id}: Go TCPAddr.Port vs bound port");
            assert!(row["accepted"].as_bool().unwrap(), "{id}: live row must resolve");
            let address = row["address"].as_str().unwrap();
            let (host, _) = split_host_port(address);
            let peer = Peer::bind_to(&host, bound as u16);
            let result = list_nodes_at(address).await;
            thread::sleep(Duration::from_millis(150));
            let ports = peer.observed_ports();
            assert!(
                result.is_ok(),
                "{id}: list-nodes must complete over {address}: {result:?}"
            );
            assert!(
                !ports.is_empty() && ports.iter().all(|port| u64::from(*port) == go_port),
                "{id}: dial landed on {ports:?}, upstream port is {go_port}"
            );
        }
    }

    /// Success-path coverage against a real Redis: the address dials, the node
    /// table renders, and a co-resident listener proves no other port was
    /// touched. The same listener shifted by one port must be refused, which is
    /// what makes the positive case non-vacuous.
    #[tokio::test]
    #[ignore = "requires a live Redis (LIVEKIT_REDIS_LIVE_ADDR, host:port)"]
    async fn real_consumer_lists_nodes_on_live_redis_at_that_port() {
        let address = std::env::var("LIVEKIT_REDIS_LIVE_ADDR").expect("live Redis address");
        let (host, port) = address.rsplit_once(':').unwrap();
        let port: u16 = port.parse().unwrap();
        let canary = Peer::bind();
        let output = list_nodes_at(&address)
            .await
            .unwrap_or_else(|e| panic!("live Redis at {address} must serve list-nodes: {e:?}"));
        assert!(
            !output.contains("could not list nodes"),
            "a live Redis must render, not fail: {output}"
        );
        let shifted = format!("{host}:{}", port + 1);
        let refused = list_nodes_at(&shifted).await;
        assert!(
            refused.is_err(),
            "a port that is not Redis must fail: {refused:?}"
        );
        assert!(
            canary.observed_ports().is_empty(),
            "the live run must not touch any other listener"
        );
        assert_ne!(port, canary.port, "the canary port is distinct from Redis");
    }

    /// The socket observation above is only evidence if it can distinguish two
    /// neighbouring ports; a helper that always reported the same number would
    /// make the consumer assertions vacuous. Proven with real connects.
    #[tokio::test]
    async fn socket_port_observation_distinguishes_a_one_off() {
        let peer = Peer::bind();
        let other = Peer::bind();
        let _ = TcpStream::connect(("127.0.0.1", peer.port)).unwrap();
        let _ = TcpStream::connect(("127.0.0.1", other.port)).unwrap();
        thread::sleep(Duration::from_millis(150));
        assert_eq!(peer.observed_ports(), vec![peer.port]);
        assert_ne!(peer.observed_ports(), vec![peer.port + 1]);
        assert_eq!(other.observed_ports(), vec![other.port]);
    }
}
