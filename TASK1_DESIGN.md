# Task 1 Implementation Decisions

- **Packet format.** Use `!IIBxHHH` in network byte order. The 16-byte header contains `seqNum`, `ackNum`, `flags`, one padding byte, `checksum`, `rcvWin`, and `length`, in that order. The payload follows the header.

- **Validation.** Check the checksum first, then check that the header is complete, that the reserved flag bits are zero, and that the declared payload length matches the actual length. Discard invalid datagrams without sending an ACK.

- **Locks.** The buffer's `Condition` protects `slots`, `base`, and `next`. The sender's lock protects the retransmission deadline and coordinates sending with ACK handling. `putNext()` waits for space before the sender lock is acquired.

- **Retransmission.** With `WINDOW = 1`, keep one deadline using `time.monotonic() + config.RTO_INIT`. A matching ACK releases the segment and clears the deadline. If the deadline expires, log `TIMEOUT`, retransmit the same segment, and set a new deadline.


# Receiver

- **Sending ACKs:** After the receiver gets a segment, it sends an ACK back saying "I've received everything up to here." Each ACK also says how much free space the receiver has left.

- **Accepting segments in order:** The receiver keeps track of which segment it expects next. When that segment arrives, it's saved and ACKed. Segments are only accepted in order, so the file is written correctly.

- **Handling duplicates and out-of-order segments:** If the wrong segment arrives (a repeat or one that skipped ahead), the receiver throws it away and re-sends the last ACK. This matters because if an ACK was lost, the sender keeps resending, and the repeated ACK is what lets it move on. Before anything has arrived, the receiver sends no ACK at all.

- **Handling a full buffer:** If the application is reading slowly and there's no room, the segment is thrown away and the last ACK is re-sent, so the sender knows to slow down.

- **Rejecting damaged segments:** Every incoming segment is checked first. Corrupted or malformed ones are dropped silently, without an ACK.

- **Sequence number wraparound:** Internally the receiver counts segments normally (0, 1, 2, …). Numbers are only shortened to fit the header when they're sent or compared, which keeps things correct when the numbers wrap around in Task 5.

- **Two threads, no extra lock:** One thread reads from the network, and the other hands data to the application. They never write the same variable, so the buffer's built-in lock is the only one needed.

- **Logging:** The receiver logs every event the spec asks for (received, corrupted, dropped, ACK sent, delivered), so we can check its behaviour from the trace files.

## Key variables and functions

### Receiver (`rdtReceiver.py`)
- `self.buf`: the receive buffer, an `RdtBuffer` with `config.RCV_BUF` slots. Holds segments that arrived in order but the application hasn't read yet.
- `rcvBase = self.buf.firstEmpty()`: the next segment the receiver expects. Recalculated each time a segment arrives.
- `self.buf.base`: how far the application has read. Not the same as `rcvBase` when the application is slow.
- `self.delivered`: count of segments handed to the application. Used only by the application thread, for the DELIVER log.
- `self.window`: receive window size (`config.WINDOW`). Not used yet; Selective Repeat needs it in Task 5.
- Socket timeout: `0.05` s, so the network thread wakes regularly even when nothing arrives.

### Receiver functions
- `start()`: sets the socket timeout and starts the network thread.
- `_networkLoop()`: reads each datagram, validates it, drops bad ones, and passes valid data to `_handleGbn()`.
- `_handleGbn()`: accepts the expected segment and ACKs it; drops anything else and re-ACKs the last good one.
- `_sendAck(index)`: builds one ACK (ACK flag, `mask(index)`, `rcvWin`), logs it, and sends it.
- `receive()`: gives the application the next in-order payload using `getNext()`, and logs DELIVER.

# Task 2 — Go-Back-N sender (Paavan)

- **Window:** WINDOW = 4. The buffer has 4 slots, so `putNext` lets up to 4 segments be out before `send()` blocks. No buffer changes needed.
- **One timer:** `self.deadline` times the oldest unACKed segment (base).
  - `send()` only starts it if none is running, so new segments don't reset it.
  - When an ACK moves base: restart it if segments are still out, stop it (None) if none are.
- **Cumulative ACKs:** "ACK n" means everything up to n arrived. We work out `offset = (ackNum - mask(base)) % space()` and, if the ACK is for a segment still out, call `markAcked` on every index from base to n. Old ACKs are ignored.
- **Timeout:** log TIMEOUT once, resend every segment in [base, next) in order, restart the timer once.
- **Tested:** 20 kB file on loss, reorder and hostile: identical, both exit 0. Each TIMEOUT is followed by a SEND for every segment that was out. WINDOW=1 still works; 8 is faster than 4.
