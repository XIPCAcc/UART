/**
 * UINTR 用户态中断入口（与 ayncIPC 分支的 handler.c 一致）
 *
 * 内核投递用户态中断时进入本函数：硬件已把 rip/rflags/rsp 压入 UINTR 栈，
 * 并以中断返回语义调用。general-regs-only 保证处理程序不触碰 XMM/YMM
 * （UINTR 只保存通用寄存器，被中断的 memcpy/AVX 现场不能被破坏）。
 */
#include <stdint.h>

typedef struct {
    uint64_t rip;
    uint64_t rflags;
    uint64_t rsp;
} UintrFrame;

/** Rust 回调（src/uintr.rs），只做一次 WAKE_FLAG 原子写 */
extern void rust_interrupt_callback(const char* handler_name, uint64_t vector);

void __attribute__((interrupt))
     __attribute__((target("general-regs-only", "inline-all-stringops")))
     ui_handler(UintrFrame* _ui_frame __attribute__((unused)),
                uint64_t vector __attribute__((unused)))
{
    rust_interrupt_callback(0, vector);
}
