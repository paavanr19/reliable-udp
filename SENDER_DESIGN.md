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


## Task 4 — Teardown (close)

- **close()** runs after every piece of the file has been passed to send(). Three steps:
  1. Wait until all data is ACKed (checks every 10 ms; the network thread keeps resending meanwhile).
  2. Build the FIN: seqNum = the index after the last data segment (e.g. data 0–199 → FIN 200).
  3. Send the FIN and wait up to RTO (150 ms) for FIN|ACK. Resend if it doesn't come. Give up after MAX_RETRIES (10) tries → return False → exit 1.
- **FIN|ACK detection:** the network thread recognizes flags 0x3 (FLAG_ACK | FLAG_FIN). If ackNum matches our FIN, it sets `self.fin_acked` (a threading.Event) and close() wakes up.
- **Dead receiver:** `self.timeouts_in_a_row` counts timeouts with no reply; any ACK resets it to 0. After MAX_RETRIES (10 × 150 ms = 1.5 s) the sender sets `self.failed`, calls `buffer.close()` to wake send(), and exits 1.
- **Why 10 tries:** 10 FINs in a row getting lost is very unlikely even on hostile, and 1.5 s is a quick exit.
- **Locks:** `self.lock` also protects `fin_index` and `timeouts_in_a_row`.
- **Needs from receiver (Samantha):** answer FIN with FIN|ACK (ackNum = FIN's seq), `buf.close()`, and linger ~2×RTO in waitClosed() answering repeated FINs.
- **Tested** (with a temporary receiver stand-in): all 6 profiles identical, exit 0; lost FIN is resent; killing the receiver makes the sender exit 1 in 1.6 s.
