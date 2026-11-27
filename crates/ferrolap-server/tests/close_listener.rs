//! M4 Q7 方案 C：附接协议监听且存在在途语句时，同步 `close` 必须在调用方
//! current-thread runtime 上也能结束；LOCK 释放后对象存储不再出现新文件。

use std::fmt;
use std::fs;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use async_trait::async_trait;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};

use ferrolap_common::{Config, ErrorKind};

const WAIT: Duration = Duration::from_secs(30);
const CLIENT_PROTOCOL_41: u32 = 1 << 9;
const CLIENT_SECURE_CONNECTION: u32 = 1 << 15;
const CLIENT_PLUGIN_AUTH: u32 = 1 << 19;

struct ScratchDir(PathBuf);

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn scratch(name: &str) -> ScratchDir {
    let dir = std::env::temp_dir().join(format!(
        "ferrolap-m4-q7c-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir_all(&dir).unwrap();
    ScratchDir(dir)
}

/// 挡住下一次匹配路径的 put：通知测试已到达，再等待放行或取消。
type HeldPut = (
    mpsc::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
    Box<dyn Fn(&str) -> bool + Send>,
);

/// 记录成功写入的对象，并可对匹配路径的 put 做可取消等待。
struct ObjectGate {
    inner: InMemory,
    paths: Mutex<Vec<String>>,
    late: AtomicUsize,
    sealed: AtomicBool,
    hold: Mutex<Option<HeldPut>>,
}

impl Default for ObjectGate {
    fn default() -> Self {
        Self {
            inner: InMemory::new(),
            paths: Mutex::new(Vec::new()),
            late: AtomicUsize::new(0),
            sealed: AtomicBool::new(false),
            hold: Mutex::new(None),
        }
    }
}

impl ObjectGate {
    /// 挡住下一个匹配 `needle` 的 put；调用方在另一端发送 release 才会继续写入。
    /// 协议侧取消只会丢掉调用方对这次 put 的等待；已准入栅栏的写入仍在
    /// 独立对象存储线程上做到完成，必须由测试放行后才会记入路径。
    fn arm_containing(
        &self,
        needle: &'static str,
    ) -> (mpsc::Receiver<()>, tokio::sync::oneshot::Sender<()>) {
        let (reached_tx, reached_rx) = mpsc::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        *self.hold.lock().unwrap() = Some((
            reached_tx,
            release_rx,
            Box::new(move |path| path.contains(needle)),
        ));
        (reached_rx, release_tx)
    }

    fn record(&self, path: &str) {
        self.paths.lock().unwrap().push(path.to_owned());
        if self.sealed.load(Ordering::SeqCst) {
            self.late.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn seal(&self) {
        self.sealed.store(true, Ordering::SeqCst);
    }

    fn late_puts(&self) -> usize {
        self.late.load(Ordering::SeqCst)
    }

    fn paths(&self) -> Vec<String> {
        self.paths.lock().unwrap().clone()
    }
}

impl fmt::Debug for ObjectGate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ObjectGate")
            .field("paths", &self.paths())
            .finish()
    }
}

impl fmt::Display for ObjectGate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ObjectGate")
    }
}

#[async_trait]
impl ObjectStore for ObjectGate {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let held = {
            let mut hold = self.hold.lock().unwrap();
            let matches = hold
                .as_ref()
                .is_some_and(|(_, _, pred)| pred(location.as_ref()));
            if matches { hold.take() } else { None }
        };
        if let Some((reached, release, _)) = held {
            let _ = reached.send(());
            // 可取消：close 取消在途语句时此 future 被丢弃，不会写入。
            if release.await.is_err() {
                return Err(object_store::Error::Generic {
                    store: "ObjectGate",
                    source: "upload cancelled".into(),
                });
            }
        }
        let result = self.inner.put_opts(location, payload, opts).await?;
        self.record(location.as_ref());
        Ok(result)
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &ObjectPath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<ObjectPath>>,
    ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await?;
        self.record(to.as_ref());
        Ok(())
    }
}

fn read_packet(stream: &mut TcpStream) -> std::io::Result<(u8, Vec<u8>)> {
    let mut header = [0u8; 4];
    stream.read_exact(&mut header)?;
    let len = u32::from_le_bytes([header[0], header[1], header[2], 0]) as usize;
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload)?;
    Ok((header[3], payload))
}

fn frame(seq: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = (payload.len() as u32).to_le_bytes().to_vec();
    out[3] = seq;
    out.extend_from_slice(payload);
    out
}

fn empty_root_handshake(capabilities: u32) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&capabilities.to_le_bytes());
    body.extend_from_slice(&0x00FF_FFFFu32.to_le_bytes());
    body.push(33);
    body.extend_from_slice(&[0u8; 23]);
    body.extend_from_slice(b"root\0");
    body.push(0);
    body.extend_from_slice(b"mysql_native_password\0");
    body
}

fn login(addr: std::net::SocketAddr) -> TcpStream {
    let mut stream = TcpStream::connect_timeout(&addr, WAIT).expect("connect listener");
    stream.set_read_timeout(Some(WAIT)).unwrap();
    stream.set_write_timeout(Some(WAIT)).unwrap();
    let _greeting = read_packet(&mut stream).expect("greeting");
    let caps = CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_PLUGIN_AUTH;
    stream
        .write_all(&frame(1, &empty_root_handshake(caps)))
        .unwrap();
    let (_seq, payload) = read_packet(&mut stream).expect("login reply");
    assert_eq!(
        payload.first().copied(),
        Some(0x00),
        "login failed: {payload:?}"
    );
    stream
}

fn com_query(stream: &mut TcpStream, sql: &str) {
    let mut body = vec![0x03];
    body.extend_from_slice(sql.as_bytes());
    stream.write_all(&frame(0, &body)).unwrap();
}

fn write_config(dir: &ScratchDir, data_dir: &std::path::Path) -> PathBuf {
    let path = dir.0.join("ferrolap.toml");
    fs::write(
        &path,
        format!(
            "[server]\nlisten_host = \"127.0.0.1\"\n[mysql]\nport = 0\n[storage]\ndata_dir = \"{}\"\n\
             [query]\nquery_timeout = \"120s\"\n",
            data_dir.display()
        ),
    )
    .unwrap();
    path
}

fn listen_cfg(path: &std::path::Path) -> Config {
    let mut config = Config::load_path(path).unwrap();
    config.mysql.port = 0;
    config
}

/// 回归：附接监听且 INSERT 在途时，调用方 current-thread runtime 上的同步
/// close 必须结束，且 LOCK 释放后对象存储不再出现新文件。
#[test]
fn close_joins_listener_on_current_thread_with_in_flight_statement() {
    let dir = scratch("close-listen");
    let data_dir = dir.0.join("data");
    let config_path = write_config(&dir, &data_dir);
    let objects = Arc::new(ObjectGate::default());
    let server = ferrolap_server::run_with_objects(&config_path, objects.clone()).unwrap();

    let setup = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    setup.block_on(async {
        let session = server.open_embedded_session();
        session
            .execute_sql("CREATE DATABASE CloseDb")
            .await
            .unwrap();
        session.execute_sql("USE CloseDb").await.unwrap();
        session
            .execute_sql("CREATE TABLE T (Id INT NOT NULL)")
            .await
            .unwrap();
    });
    drop(setup);

    let addr = server
        .listen(&listen_cfg(&config_path))
        .expect("listen on dedicated runtime");
    assert_eq!(server.listener_addr(), Some(addr));

    // 挡住段文件写入，使协议侧 INSERT 保持在途。对象存储的在途写入在独立
    // 线程上做到完成，调用方取消不会丢掉栅栏占用；close 会在 join 监听后
    // 于对象存储 close 处等待此次写入。
    let (reached, release) = objects.arm_containing("parquet");
    let (peer_tx, peer_rx) = mpsc::channel();
    let client = std::thread::spawn(move || {
        let mut stream = login(addr);
        com_query(&mut stream, "INSERT INTO CloseDb.T (Id) VALUES (1)");
        // 连接应被监听汇合掐掉；这里等到读结束即证明协议侧已停止该连接。
        let mut buf = [0u8; 1];
        let result = stream.read(&mut buf);
        let _ = peer_tx.send(result);
        stream
    });
    reached
        .recv_timeout(WAIT)
        .expect("in-flight INSERT reached object put");

    let (done_tx, done_rx) = mpsc::channel();
    let server_for_close = Arc::clone(&server);
    let objects_for_seal = objects.clone();
    // 同步 close 在独立 current-thread runtime 上调用，验证不会与监听汇合死锁。
    // 放在另一线程是为了观察汇合顺序，而不是为了避开 current-thread。
    let closer = std::thread::spawn(move || {
        let caller = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        caller.block_on(async move {
            server_for_close.close();
            // close 返回时 LOCK 已释放：在离开调用方运行时之前立刻封账。
            objects_for_seal.seal();
        });
        done_tx.send(()).unwrap();
    });
    // 监听汇合会取消连接；对象存储写入仍被挡住，因此 close 此时还不能返回。
    match peer_rx
        .recv_timeout(WAIT)
        .expect("listener join dropped the in-flight connection")
    {
        Ok(0) => {}
        Err(err)
            if matches!(
                err.kind(),
                std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::UnexpectedEof
            ) => {}
        other => panic!("expected the connection to close, got {other:?}"),
    }
    assert!(
        matches!(
            done_rx.recv_timeout(Duration::from_millis(500)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ),
        "close returned before the admitted object put was released"
    );
    let err = ferrolap_server::run_with(Some(&config_path)).unwrap_err();
    assert_eq!(
        err.kind(),
        &ErrorKind::Conflict,
        "LOCK must stay held until close finishes"
    );
    // 放行已准入的写入，让对象存储 close 汇合并释放 LOCK。
    let _ = release.send(());
    done_rx
        .recv_timeout(WAIT)
        .expect("close finished on current-thread runtime");
    closer.join().expect("close thread");
    assert!(server.is_closed());

    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(
        objects.late_puts(),
        0,
        "object store grew after LOCK release: {:?}",
        objects.paths()
    );

    // LOCK 已释放，同一 data_dir 可再次打开。
    let _next = ferrolap_server::run_with(Some(&config_path)).expect("lock released");
    drop(_next);

    let _ = client.join();
}

/// Drop 兜底只发停止信号，不 join，必须很快返回，且不释放 LOCK。
#[test]
fn drop_with_listener_returns_without_joining_or_releasing_lock() {
    let dir = scratch("drop-listen");
    let data_dir = dir.0.join("data");
    let config_path = write_config(&dir, &data_dir);
    let server = ferrolap_server::run_with(Some(&config_path)).unwrap();
    let _addr = server.listen(&listen_cfg(&config_path)).unwrap();

    let started = std::time::Instant::now();
    drop(server);
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "Drop joined the listener or blocked: {:?}",
        started.elapsed()
    );

    let err = ferrolap_server::run_with(Some(&config_path)).unwrap_err();
    assert_eq!(err.kind(), &ferrolap_common::ErrorKind::Conflict);
}

/// 无在途语句时 close 同样幂等，并可再次打开同一目录。
#[test]
fn close_without_in_flight_is_idempotent() {
    let dir = scratch("close-idle");
    let data_dir = dir.0.join("data");
    let config_path = write_config(&dir, &data_dir);
    let server = ferrolap_server::run_with(Some(&config_path)).unwrap();
    let _addr = server.listen(&listen_cfg(&config_path)).unwrap();

    let caller = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    caller.block_on(async {
        server.close();
        server.close();
    });
    assert!(server.is_closed());
    let _next = ferrolap_server::run_with(Some(&config_path)).expect("lock released");
}
