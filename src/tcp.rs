// 异步 TCP 客户端 — 基于 raw FFI socket + epoll 的非阻塞连接/读写
//
// 非阻塞 connect 流程：
//   socket() → set_nonblocking → connect() 返回 EINPROGRESS
//   → 注册 fd 到 reactor，等 EPOLLOUT（connect 完成的唯一可靠信号）
//   → getsockopt(SO_ERROR) == 0 才算连接成功
//
// std::net::TcpStream::connect 是阻塞调用，不满足 worker 线程不能阻塞的要求，
// 因此这里直接用 sys 的裸 FFI。

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::os::unix::io::RawFd;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::sync::Mutex;
use std::task::{Context, Poll};

use crate::executor::executor;
use crate::sys;
use crate::uintr::ConnWake;

// ── 连接对象池 ────────────────────────────────────────────────
// 每个被 UINTR 绑定的 socket 一个 ConnWake，地址作为内核 cookie。
// 内存永不还给分配器（handler 可能已取到 cookie 但尚未解引用），
// 关闭时 fd 置 -1 变回空闲槽，由下一个连接复用。
static CONN_POOL: Mutex<Vec<&'static ConnWake>> = Mutex::new(Vec::new());

/// 取一个连接对象（优先复用空闲槽）
fn conn_acquire(fd: RawFd) -> &'static ConnWake {
    let mut pool = match CONN_POOL.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    };
    for c in pool.iter() {
        if c.fd.load(Ordering::Acquire) < 0 {
            c.task.store(0, Ordering::Release);
            c.fd.store(fd, Ordering::Release);
            return c;
        }
    }
    let c: &'static ConnWake = Box::leak(Box::new(ConnWake::new(fd)));
    pool.push(c);
    c
}

pub struct AsyncTcpStream {
    fd:    RawFd,
    conn:  &'static ConnWake,
    /// 该 fd 的可读事件是否已交给 UINTR 路径（false = 走 epoll）
    uintr: bool,
}

impl AsyncTcpStream {
    /// 异步连接到 IPv4 地址
    pub async fn connect(addr: SocketAddr) -> io::Result<Self> {
        let v4 = match addr {
            SocketAddr::V4(a) => a,
            SocketAddr::V6(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "only IPv4 is supported",
                ))
            }
        };
        let fd = sys::tcp_connect_v4(*v4.ip(), v4.port())?;
        // 绑定到主线程（0 号线程）的 UINTR 向量，cookie = 连接对象地址：
        // 对端数据到达时内核先写 cookie 再投递用户态中断，中断里据此
        // 精确唤醒阻塞在该 fd 上的协程。绑定成功则 fd 的可读唤醒只走
        // UINTR（与 epoll 互斥）；失败则退回 epoll 路径
        let conn = conn_acquire(fd);
        let uintr = executor().bind_tcp_uintr(fd, conn);
        // 加入 epoll（初始关注 EPOLLIN；connect 完成等 EPOLLOUT 由 ConnectFuture 注册）
        executor().reactor.add(fd, if uintr { Some(conn) } else { None })?;
        ConnectFuture { fd, registered: false }.await?;
        Ok(AsyncTcpStream { fd, conn, uintr })
    }

    /// 包装 accept 得到的已连接 fd：注册进 epoll 即可读写，无需等 EPOLLOUT
    fn from_accepted(fd: RawFd) -> io::Result<Self> {
        let conn = conn_acquire(fd);
        let uintr = executor().bind_tcp_uintr(fd, conn);
        executor().reactor.add(fd, if uintr { Some(conn) } else { None })?;
        Ok(AsyncTcpStream { fd, conn, uintr })
    }

    pub fn read<'a>(&'a self, buf: &'a mut [u8]) -> ReadFuture<'a> {
        ReadFuture { stream: self, buf }
    }

    pub fn write_all<'a>(&'a self, buf: &'a [u8]) -> WriteAllFuture<'a> {
        WriteAllFuture { stream: self, buf, pos: 0 }
    }

    /// 底层 fd（自检/观测用）
    #[allow(dead_code)]
    pub fn raw_fd(&self) -> RawFd {
        self.fd
    }
}

impl Drop for AsyncTcpStream {
    fn drop(&mut self) {
        // 先解绑（内核清掉共享页里该 slot 的就绪位与 cookie），
        // 再让连接对象回到空闲态并交还等待者引用
        if self.uintr {
            executor().unbind_tcp_uintr(self.fd);
        }
        executor().release_wake_target(self.conn);
        executor().reactor.delete(self.fd);
        sys::close_fd(self.fd);
    }
}

// ── AsyncTcpListener ───────────────────────────────────────────

/// 异步 TCP 监听器：bind + listen 后加入 epoll，accept 在 ET 模式下驱动
pub struct AsyncTcpListener {
    fd:    RawFd,
    conn:  &'static ConnWake,
    /// 监听 fd 的可读事件是否已交给 UINTR 路径（false = 走 epoll）
    uintr: bool,
}

impl AsyncTcpListener {
    /// 绑定并监听 IPv4 地址
    pub fn bind(addr: SocketAddr) -> io::Result<Self> {
        let v4 = match addr {
            SocketAddr::V4(a) => a,
            SocketAddr::V6(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "only IPv4 is supported",
                ))
            }
        };
        let fd = sys::tcp_listen_v4(*v4.ip(), v4.port(), 128)?;
        // 绑定到主线程的 UINTR 向量：新连接到达（accept 队列非空）时，
        // 内核写 cookie 后投递用户态中断，中断里唤醒阻塞在 accept 的协程
        let conn = conn_acquire(fd);
        let uintr = executor().bind_tcp_uintr(fd, conn);
        // 加入 epoll（ET，关注可读 = 有新连接到达）
        executor().reactor.add(fd, if uintr { Some(conn) } else { None })?;
        Ok(AsyncTcpListener { fd, conn, uintr })
    }

    pub fn accept(&self) -> AcceptFuture<'_> {
        AcceptFuture { listener: self }
    }
}

impl Drop for AsyncTcpListener {
    fn drop(&mut self) {
        if self.uintr {
            executor().unbind_tcp_uintr(self.fd);
        }
        executor().release_wake_target(self.conn);
        executor().reactor.delete(self.fd);
        sys::close_fd(self.fd);
    }
}

pub struct AcceptFuture<'a> {
    listener: &'a AsyncTcpListener,
}

impl<'a> Future for AcceptFuture<'a> {
    type Output = io::Result<(AsyncTcpStream, SocketAddr)>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // TERM 唤醒（reactor.wake_all）后重新 poll：直接返回错误让 accept 循环退出
        if crate::signal::TERM.load(std::sync::atomic::Ordering::Relaxed) {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "terminated",
            )));
        }
        match sys::accept_v4(self.listener.fd) {
            Ok((fd, peer)) => Poll::Ready(AsyncTcpStream::from_accepted(fd).map(|s| (s, peer))),
            Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                executor().reactor.modify_readable(self.listener.fd, cx.waker());
                // 发布 waker 后再试一次：UINTR 路径下连接可能在 accept
                // 返回 EAGAIN 之后、发布等待者之前到达，且中断 handler
                // 已提前领走 ready 位，重试可避免丢失这次唤醒
                match sys::accept_v4(self.listener.fd) {
                    Ok((fd, peer)) => {
                        Poll::Ready(AsyncTcpStream::from_accepted(fd).map(|s| (s, peer)))
                    }
                    Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => Poll::Pending,
                    Err(e) => Poll::Ready(Err(e)),
                }
            }
            Err(e) => Poll::Ready(Err(e)),
        }
    }
}

// ── ConnectFuture ──────────────────────────────────────────────

struct ConnectFuture {
    fd: RawFd,
    registered: bool,
}

impl Future for ConnectFuture {
    type Output = io::Result<()>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if !self.registered {
            // 等 EPOLLOUT：非阻塞 connect 完成（成功或失败）的唯一可靠信号
            self.registered = true;
            executor().reactor.modify_writable(self.fd, cx.waker());
            return Poll::Pending;
        }
        match sys::socket_error(self.fd) {
            Ok(0) => Poll::Ready(Ok(())),
            Ok(code) => Poll::Ready(Err(io::Error::from_raw_os_error(code))),
            Err(e) => Poll::Ready(Err(e)),
        }
    }
}

// ── ReadFuture ─────────────────────────────────────────────────

pub struct ReadFuture<'a> {
    stream: &'a AsyncTcpStream,
    buf:    &'a mut [u8],
}

impl<'a> Future for ReadFuture<'a> {
    type Output = io::Result<usize>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match sys::raw_read(self.stream.fd, self.buf) {
            Ok(n) => Poll::Ready(Ok(n)), // 0 = EOF（对端关闭）
            Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                executor().reactor.modify_readable(self.stream.fd, cx.waker());
                // 发布 waker 后再试一次：UINTR 路径下数据可能在 read 返回
                // EAGAIN 之后、发布等待者之前到达，且中断 handler 已提前
                // 领走 ready 位，重试可避免丢失这次唤醒
                match sys::raw_read(self.stream.fd, self.buf) {
                    Ok(n) => Poll::Ready(Ok(n)),
                    Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => Poll::Pending,
                    Err(e) => Poll::Ready(Err(e)),
                }
            }
            Err(e) => Poll::Ready(Err(e)),
        }
    }
}

// ── WriteAllFuture ─────────────────────────────────────────────

pub struct WriteAllFuture<'a> {
    stream: &'a AsyncTcpStream,
    buf:    &'a [u8],
    pos:    usize,
}

impl<'a> Future for WriteAllFuture<'a> {
    type Output = io::Result<()>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        while self.pos < self.buf.len() {
            match sys::raw_write(self.stream.fd, &self.buf[self.pos..]) {
                Ok(n) => self.pos += n,
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                    executor().reactor.modify_writable(self.stream.fd, cx.waker());
                    return Poll::Pending;
                }
                Err(e) => return Poll::Ready(Err(e)),
            }
        }
        Poll::Ready(Ok(()))
    }
}
