# Sender design notes (rdtSender.py, Paavan)

## Task 2 — Go-Back-N

- **Window:** WINDOW = 4. The buffer has 4 slots, so `putNext` lets up to 4 segments be out before `send()` blocks.
- **One timer:** `self.deadline` times the oldest unACKed segment (base).
  - `send()` only starts it if none is running, so new segments don't reset it.
  - When an ACK moves base: restart it if segments are still out, stop it (None) if none are.
- **Cumulative ACKs:** "ACK n" means everything up to n arrived. We work out `offset = (ackNum - mask(base)) % space()` and, if the ACK is for a segment still out, call `markAcked` on every index from base to n. Old ACKs are ignored.
- **Timeout:** log TIMEOUT once, resend every segment in [base, next) in order, restart the timer once.
- **Tested:** 20 kB on all profiles, 10 runs each on loss and hostile: identical, both exit 0. WINDOW=1 still works; 8 is faster than 4.

## Task 3 — Flow control

- **rcvWin:** every ACK from the receiver carries `rcvWin`, its free buffer space in segments.
- **Sender window:** `self.window = min(WINDOW, rcvWin)`, updated on every ACK, including old ACKs, because they still carry the latest rcvWin. `buffer.setLimit(self.window)` makes `putNext` block once that many segments are out.
- **Persist probe:** `send()` calls `putNext` with `timeout=PERSIST` (0.5 s). If it times out with the window at 0 and nothing out, we send one segment anyway with `putNext(force=True)`. Its ACK tells us the real rcvWin.
- **Traces:** SEND and RECV lines show `self.window`, not `config.WINDOW`, so `win=0` appears when the receiver is full.
- **Locks:** `self.lock` protects `self.deadline` and `self.window`; the buffer's `cv` protects slots, base and next.
- **Note:** right after a timeout, a trace line can show `next - base > win`. Those segments were sent before the receiver shrank its window. New segments never go past the window.
- **Tested:** 20 kB with `--slow 200` on loss and hostile: identical, both exit 0, `win` drops to 0 and recovers. Also passes with `RCV_BUF = 1`.
