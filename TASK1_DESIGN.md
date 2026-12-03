# Task 1 Implementation Decisions

- **Packet format.** Use `!IIBxHHH` in network byte order. The 16-byte header contains `seqNum`, `ackNum`, `flags`, one padding byte, `checksum`, `rcvWin`, and `length`, in that order. The payload follows the header.

- **Validation.** Check the checksum first, then check that the header is complete, that the reserved flag bits are zero, and that the declared payload length matches the actual length. Discard invalid datagrams without sending an ACK.

- **Locks.** The buffer's `Condition` protects `slots`, `base`, and `next`. The sender's lock protects the retransmission deadline and coordinates sending with ACK handling. `putNext()` waits for space before the sender lock is acquired.

- **Retransmission.** With `WINDOW = 1`, keep one deadline using `time.monotonic() + config.RTO_INIT`. A matching ACK releases the segment and clears the deadline. If the deadline expires, log `TIMEOUT`, retransmit the same segment, and set a new deadline.