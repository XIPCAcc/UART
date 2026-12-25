// 编译用户态中断处理程序 handler.c：ui_handler 需由 gcc 的 interrupt
// 属性生成完整现场保存 + uiret，Rust 侧只负责提供 rust_interrupt_callback。
fn main() {
    println!("cargo:rerun-if-changed=handler.c");
    cc::Build::new()
        .file("handler.c")
        .flag("-muintr")
        .flag("-O3")
        .flag("-std=gnu11")
        .compile("handler");
}
