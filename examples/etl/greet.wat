;; A tiny WASI command module: writes a line to stdout and exits.
;; Real tasks would be compiled from Rust/Go/C (e.g. `--target wasm32-wasip1`);
;; the runner accepts `.wasm` binaries and `.wat` text alike.
(module
  (import "wasi_snapshot_preview1" "fd_write"
    (func $fd_write (param i32 i32 i32 i32) (result i32)))
  (memory (export "memory") 1)
  (data (i32.const 16) "transformed inside the wasm sandbox\n")
  (func (export "_start")
    ;; iovec { buf = 16, len = 36 } at offset 0
    (i32.store (i32.const 0) (i32.const 16))
    (i32.store (i32.const 4) (i32.const 36))
    (drop (call $fd_write (i32.const 1) (i32.const 0) (i32.const 1) (i32.const 8)))))
