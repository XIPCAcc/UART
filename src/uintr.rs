// 用户态中断（UINTR）与内核阻塞等待 — 参考 ayncIPC 分支 +
// tools/testing/selftests/uintr/syscall_wait_indefinite.c
//
// 组成：
//   - 定制内核 syscall 封装（x86_64 号 471 / 473 / 474 / 476）
//   - 指令封装：senduipi / stui / clui
//   - 内核阻塞等待：uintr_wait(INDEFINITE, 0) — 真正 0% CPU 休眠
//   - 中断入口：handler.c 的 ui_handler 回调 rust_interrupt_callback
//   - WAKE_FLAG：handler/入队方写 1，uintr_wait 返回后执行器据此 drain
//
// handler 注册带 UINTR_HANDLER_FLAG_WAITING_RECEIVER (0x1000)：
//   让内核支持 uintr_wait 阻塞等待路径（内核不直接在用户态投递 UINTR，
//   而是在 wait syscall 内检查 UPID.ON 后直接 wake_up，0xeb 通知路径）。
//   uintr_wait 返回时 handler 已执行并置 WAKE_FLAG，errno 为 EINTR。
//
// 约束：
//   - 中断上下文无锁、无 I/O、不可 panic：回调只做一次原子写；
//   - WAITPKG 已弃用，不再依赖 UMONITOR/UMWAIT。

use std::ffi::{c_char, c_int, c_long};
use std::io;
use std::os::unix::io::RawFd;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};

/// 全局唤醒标志：中断处理程序置 1，休眠方在 CLUI 临界区内 swap(0) 消费。
/// 目前 worker 0 与 I/O 线程共用（两者都被 UINTR 唤醒后都要重扫队列/epoll，
/// 多消费一次只会多一轮空转，不会丢事件）。真正的唤醒由内核 wake_up 完成，
/// 该标志只用于关闭「handler 已在 syscall 之前跑过」的 race window。
pub static WAKE_FLAG: AtomicU8 = AtomicU8::new(0);

/// 累计已接收的用户态中断次数（handler 内自增，供观测：STATUS 行打印）
pub static IRQ_COUNT: AtomicU64 = AtomicU64::new(0);

/// UINTR 栈帧（必须与内核布局一致）
#[repr(C)]
pub struct UintrFrame {
    pub rip: u64,
    pub rflags: u64,
    pub rsp: u64,
}

// 定制内核 syscall 号
const NR_UINTR_REGISTER_HANDLER: c_long = 471;
const NR_UINTR_CREATE_FD: c_long = 473;
#[allow(dead_code)] // 预留给发送方（register_sender / senduipi）
const NR_UINTR_REGISTER_SENDER: c_long = 474;
#[allow(dead_code)] // 预留给内核阻塞等待
const NR_UINTR_WAIT: c_long = 476;

/// uintr_register_handler flags：WAITING_RECEIVER 让内核支持阻塞等待路径
/// （arch/x86/include/uapi/asm/uintr.h）
const UINTR_HANDLER_FLAG_WAITING_RECEIVER: c_int = 0x1000;
/// uintr_wait 的无限超时（永久等 UINTR 或信号打断）
#[allow(dead_code)] // 供后续「彻底由 UINTR 驱动、无需超时兜底」的版本使用
pub const UINTR_WAIT_INDEFINITE: u64 = u64::MAX;

/// 向量 0：worker 0 的通用唤醒（任务入队方 senduipi；内核 tty isig 路径
/// 固定投递到最低注册向量，因此保留给 worker 0）
pub const UINTR_VECTOR: c_int = 0;
/// 向量 1：I/O 线程的 TCP 数据就绪/新连接通知（SIOCUINTR 绑定）
#[allow(dead_code)] // 预留给「把 TCP fd 绑到 UINTR」的下一步
pub const TCP_UINTR_VECTOR: c_int = 1;

extern "C" {
    fn syscall(num: c_long, ...) -> c_long;
    /// handler.c 中的 C 中断入口（由 build.rs 编译进本 crate）
    fn ui_handler(frame: *mut UintrFrame, vector: u64);
}

/// 为当前线程注册 UINTR handler（每个接收中断的线程各注册一次）。
/// flags = WAITING_RECEIVER：让内核支持 uintr_wait 阻塞等待路径，
/// senduipi/TCP 通知到达时内核直接 wake_up 等待线程（0xeb 通知路径），
/// handler 在 wait 返回后执行并置 WAKE_FLAG，wait 以 EINTR 返回。
pub fn register_handler_for_current_thread() -> io::Result<()> {
    let flags = UINTR_HANDLER_FLAG_WAITING_RECEIVER;
    let r = unsafe { syscall(NR_UINTR_REGISTER_HANDLER, ui_handler as usize, flags as c_long) };
    if r < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// 创建本线程的 UINTR 接收 fd，可交给其它线程/进程注册为发送目标
pub fn create_fd(vector: c_int) -> io::Result<RawFd> {
    let r = unsafe { syscall(NR_UINTR_CREATE_FD, vector as c_long, 0 as c_long) };
    if r < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(r as RawFd)
}

/// 把对端接收 fd 注册为发送目标，返回本线程 senduipi 使用的 uipi_index
#[allow(dead_code)] // 预留给发送方
pub fn register_sender(fd: RawFd) -> io::Result<u64> {
    let r = unsafe { syscall(NR_UINTR_REGISTER_SENDER, fd as c_long, 0 as c_long) };
    if r < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(r as u64)
}

/// handler.c 的中断回调：中断上下文只能做无锁原子写（不分配、不打印）
#[no_mangle]
pub extern "C" fn rust_interrupt_callback(_handler_name: *const c_char, _vector: u64) {
    // 计数只用于观测；中断上下文不能格式化/写日志，故由 worker 0 周期打印
    IRQ_COUNT.fetch_add(1, Ordering::Relaxed);
    WAKE_FLAG.store(1, Ordering::Release);
}

/// 向已注册的接收方投递用户态中断（用户态指令，无 syscall）
///
/// # Safety
/// index 必须是 uintr_register_sender 返回的有效值
#[allow(dead_code)] // 预留给发送方
pub unsafe fn senduipi(index: u64) {
    unsafe {
        core::arch::asm!(
            "senduipi {0}",
            in(reg) index,
            options(nostack, nomem)
        );
    }
}

/// 允许投递用户态中断（UIF=1）
///
/// # Safety
/// 需要当前线程已注册 handler
pub unsafe fn stui() {
    unsafe { core::arch::asm!("stui") };
}

/// 禁止投递用户态中断（UIF=0）：保护检查-休眠临界区不被中断插入
///
/// # Safety
/// 需要当前线程已注册 handler，且随后必须 STUI
#[allow(dead_code)] // 预留给检查-休眠临界区
pub unsafe fn clui() {
    unsafe { core::arch::asm!("clui") };
}

/// uintr_wait — 内核态阻塞等待 UINTR 或信号打断（syscall 476）。
///
/// usec: 超时微秒数，UINTR_WAIT_INDEFINITE (= u64::MAX) 表示永久等待。
/// flags: 目前固定传 0。
///
/// 返回：
///   - Ok(())     — wait 正常返回（handler 已执行并置 WAKE_FLAG）
///   - Err(EINTR) — 被信号（SIGTERM/SIGINT 等）打断，handler 未执行
///   - Err(EINVAL)— 内核不支持 indefinite wait（旧内核）
///
/// # Safety
/// 调用方必须先注册 handler 且带 WAITING_RECEIVER flag，否则返回 EINVAL。
/// 调用前必须 STUI（UIF=1），否则 wait 期间无法投递 UINTR。
#[allow(dead_code)] // 预留给「UINTR 驱动休眠」的版本
pub unsafe fn uintr_wait(usec: u64, flags: u32) -> io::Result<()> {
    let r = unsafe { syscall(NR_UINTR_WAIT, usec as c_long, flags as c_long, 0 as c_long) };
    if r < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}
