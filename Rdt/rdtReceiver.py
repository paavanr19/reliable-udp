# Names: Paavan Randhawa (301614138), Yongxi Yang (301576062), Samantha Gan (301614044)
"""The receiving half of the protocol: Go-Back-N and Selective Repeat.

Go-Back-N keeps a receive window of one and buffers nothing. Selective Repeat
buffers out-of-order segments and acknowledges each one individually, and must
acknowledge again any segment it has already delivered.

Everything below the GIVEN line is written for you, including the argument
parser, the registration datagram and the writing of the output file.
Implement the class above it.
"""

import argparse
import socket
import sys
import threading
import time

import config
import segment
from segment import RDTSegment, RdtBuffer


class Receiver:
    """One direction of a connection, from the channel into the application.

    Two threads. The network thread you start in start() owns the socket and
    decides what to do with each arriving segment; the application thread calls
    receive() and blocks until there is something in order to hand it.

    Which lock protects what:
      * self.buf.cv protects the buffer and the number of segments delivered.
        Only the application thread advances that count, after logging DELIVER.
      * The network thread owns the socket and writes finIndex, finSeen and
        lingerUntil. The main thread reads finSeen and lingerUntil in waitClosed().
    """

    def __init__(self, sock, channelAddr, protocol):
        """Set up the receive buffer.

        One segment.RdtBuffer of config.RCV_BUF slots holds everything. A
        segment enters it at the index its sequence number names and leaves it
        when the application reads that index, so in-order, exactly-once
        delivery comes out of the buffer rather than out of code you write, and
        the space left in it is what rcvWin advertises.

        Two indices matter and they are not the same:

            buf.base          the next index the APPLICATION has not read
            buf.firstEmpty()  the next index YOU have not received  (rcvBase)

        A slow application leaves segments sitting between them. Compare an
        arriving segment against firstEmpty(), never against base.

        Selective Repeat also needs the width of its receive window, which is
        config.WINDOW until task 5 and segment.checkWindow(protocol) afterward.
        Go-Back-N never needs it: its receive window is one segment.
        """
        self.sock = sock                  # UDP socket, already registered with the channel
        self.channelAddr = channelAddr    # where every ACK is sent
        self.protocol = protocol          # "gbn" or "sr"

        # Holds segments that arrived in order but the application has not
        # read yet. Its free space is the rcvWin we advertise.
        self.buf = RdtBuffer(config.RCV_BUF)

        # Receive-window width N. checkWindow refuses to run (exits) when
        # config.WINDOW is too wide for the sequence space. Only Selective
        # Repeat uses N; Go-Back-N's receive window is always one.
        self.window = segment.checkWindow(protocol)

        # Logical index of the next segment receive() hands to the
        # application. Only the application thread writes it, under buf.cv; the
        # network thread reads it (under buf.cv) to see when delivery is done.
        # It is also used for the DELIVER trace, which shows unwrapped indices.
        self.delivered = 0

        # Task 4. Logical index where the stream ends, set when a valid FIN
        # arrives (None until then). The FIN|ACK is held back until the
        # application has delivered every segment below it, so nothing is
        # delivered after the FIN|ACK. Only the network thread writes it.
        self.finIndex = None

        # Task 4 (teardown). finSeen turns True when the first FIN|ACK has been
        # sent. lingerUntil is the time before which we must keep answering
        # FINs: it is pushed forward every time we answer one.
        # Only the network thread writes these two.
        self.finSeen = False
        self.lingerUntil = 0.0

        # How long to linger after the most recent FIN (like TCP's TIME_WAIT).
        # The sender retransmits its FIN once per RTO, but each lost FIN or
        # FIN|ACK adds another RTO to the gap before the next FIN reaches us.
        # We first tried 2 * RTO (0.3 s): on the hostile profile a corrupted
        # FIN|ACK followed by one dropped FIN left a gap of ~0.34 s, we had
        # already exited, and the sender gave up with "FIN not acknowledged".
        # 8 * RTO (1.2 s) survives seven lost FINs in a row, and every FIN that
        # does arrive restarts the clock. It is capped at 2 s so the wait is
        # always bounded.
        self.linger = min(8 * config.RTO_INIT, 2.0)

    def start(self):
        """Start the network thread.

        One loop: read a datagram, validate() it, and decide. Compare seqNum
        against firstEmpty() and branch on the protocol -- a receive window of
        one for Go-Back-N, of N for Selective Repeat. Every
        branch either acknowledges or deliberately says nothing, and which is
        which is the protocol; see each task for the rules.

        Task 5 adds one hazard worth knowing about now. When a gap is filled,
        several buffered segments become deliverable at once, and putSeqNum can
        block if the application has not kept up -- on this thread, which then
        stops reading the socket. That is not a bug to fix here; it is what
        flow control in task 3 exists to prevent. Keep the socket call and the
        delivery outside the buffer's Condition and it stays survivable.
        """
        self.sock.settimeout(0.05)
        threading.Thread(target=self._networkLoop, daemon=True).start()

    '''
    Below are 3 helper functions:
    - _newworkLoop(): network threads loop. reads datagram, checks with validate(), 
                      frops bad ones, and passes valid segments to _handleGbn()
    - _handleGbn(): applies Go-Back-N-Rules from task 2. accepts expected segement and ACKS it
                    anything else is dropped and the last good segment is ACKed again
    - _handleSr(): Selective Repeat rules from task 5. ACKs each segment individually,
                   buffers out-of-order ones, and re-ACKs ones already delivered
    - _handleFin(): task 4. answers a FIN with FIN|ACK and closes the buffer
    - _sendAck(): builds one ACK (ACK flag, mask() number and rcvWin), logs it, and sends
                  to channel.
    - _sendFinAck(): builds and sends the FIN|ACK that answers a FIN
    '''

    def _networkLoop(self): #passes segments to _handleGbn
        """Read, validate and handle datagrams until the socket is closed."""
        while True:
            if self.finIndex is not None and not self.finSeen:
                self._sendFinAck(segment.mask(self.finIndex))
            try:
                data, _addr = self.sock.recvfrom(65535)
            except socket.timeout:
                continue            # nothing arrived; go round again
            except OSError:
                return              # main() closed the socket: we are done

            if not data:
                continue            # empty datagram: not a segment

            # 1. Validate before trusting any header field.
            reason = RDTSegment.validate(data)
            if reason is not None:
                # The header may itself be damaged, so the seqNum we report is
                # only a best guess, and -1 when the header is incomplete.
                seq = RDTSegment.unpack(data).seqNum if len(data) >= segment.HEADER_LEN else -1
                if reason == "checksum":
                    segment.traceCorrupt(seq)
                else:
                    segment.traceDrop(seq, reason)
                continue            # discard silently: no ACK for a bad segment

            seg = RDTSegment.unpack(data)

            # 2. A receiver never receives ACKs (data only flows one way).
            if seg.isAck:
                continue

            # 3. Hand the segment to the right set of rules.
            if seg.isFin:
                self._handleFin(seg)
            elif self.finIndex is not None:
                continue            # the stream has ended: ignore stray data
            elif self.protocol == "sr":
                self._handleSr(seg)
            else:
                self._handleGbn(seg)

    def _handleGbn(self, seg):
        """Go-Back-N receiver rules (a window of 1 in task 1 is the same thing).

        Accept only the segment we expect next (rcvBase). Anything else is
        discarded and the last in-order segment is acknowledged again, which is
        what rescues the sender when an ACK was lost.
        """
        rcvBase = self.buf.firstEmpty()     # next index we have NOT received
        segment.traceRecv(seg, rcvBase, rcvBase, self.buf.freeSlots())

        # Sequence numbers on the wire are reduced into the sequence space,
        # so compare against mask(rcvBase), never against rcvBase itself.
        if seg.seqNum == segment.mask(rcvBase):
            # The expected segment. putSeqNum returns False only if the buffer
            # is full because the application is reading slowly; then we must
            # not accept it, and fall through to re-acknowledge.
            if self.buf.putSeqNum(seg, rcvBase):
                rcvBase += 1
                self._sendAck(rcvBase - 1)
                return

        # Not the expected segment (a duplicate, or one that arrived out of
        # order), or no room for it. Discard the payload.
        segment.traceDrop(seg.seqNum, "window")

        # Re-acknowledge the last in-order segment. If nothing has been
        # received yet (rcvBase == 0), there is nothing to acknowledge and
        # index -1 is not valid, so send no ACK at all.
        if rcvBase > 0:
            self._sendAck(rcvBase - 1)

    def _handleSr(self, seg):
        """Selective Repeat receiver rules (task 5).

        Three cases, sorted by where the segment's number falls relative to
        rcvBase (the lowest index not yet received). Both range tests go
        through segment.inWindow, which compares by distance so they stay
        correct after the sequence numbers wrap.

          1. inside [rcvBase, rcvBase + N): new data. Store it at its own
             index and ACK that one segment individually.
          2. inside [rcvBase - N, rcvBase): already delivered, so its ACK was
             lost. ACK it again and discard the payload (DROP reason=dup).
             Leaving this out is the classic Selective Repeat deadlock.
          3. anything else: discard and send nothing.
        """
        rcvBase = self.buf.firstEmpty()
        segment.traceRecv(seg, rcvBase, rcvBase, self.buf.freeSlots())
        space = segment.space()

        # Case 1: the segment is inside the receive window.
        if segment.inWindow(seg.seqNum, segment.mask(rcvBase), self.window):
            # Turn the wire number back into the logical index. The distance
            # ahead of rcvBase is (seq - mask(rcvBase)) mod space, and it is
            # added to the unwrapped rcvBase.
            index = rcvBase + (seg.seqNum - segment.mask(rcvBase)) % space
            if self.buf.putSeqNum(seg, index):
                self._sendAck(index)
                return
            # putSeqNum refused. Either that slot already holds this segment
            # (a duplicate of one we buffered out of order): ACK it again.
            if self.buf.get(index) is not None:
                segment.traceDrop(seg.seqNum, "dup")
                self._sendAck(index)
                return
            # ... or there is no room (the application is slow). Do NOT ACK
            # it, or the sender would think it arrived. Re-ACK the last
            # in-order segment so the sender learns our current rcvWin.
            segment.traceDrop(seg.seqNum, "window")
            if rcvBase > 0:
                self._sendAck(rcvBase - 1)
            return

        # Case 2: already delivered. mask(rcvBase - N) is the wire number N
        # places below rcvBase; mask() also handles a negative index.
        if segment.inWindow(seg.seqNum, segment.mask(rcvBase - self.window), self.window):
            index = rcvBase - (segment.mask(rcvBase) - seg.seqNum) % space
            segment.traceDrop(seg.seqNum, "dup")
            self._sendAck(index)
            return

        # Case 3: neither. Discard, send nothing.
        segment.traceDrop(seg.seqNum, "window")

    def _handleFin(self, seg):
        """Task 4: accept a FIN and answer it once delivery has finished.

        The FIN's seqNum is the index just after the last data segment, so it
        is only genuine once every data segment has arrived, i.e. when it
        equals mask(rcvBase). A FIN that arrives before that is ignored.

        We remember where the stream ends (finIndex) and ask _sendFinAck to
        reply. It only does so once the application has delivered everything
        below finIndex, so a slow application never delivers after the FIN|ACK.
        A repeated FIN is simply passed on again, which is what re-sends a lost
        FIN|ACK.
        """
        rcvBase = self.buf.firstEmpty()
        segment.traceRecv(seg, rcvBase, rcvBase, self.buf.freeSlots())

        if self.finIndex is None:
            if seg.seqNum != segment.mask(rcvBase):
                segment.traceDrop(seg.seqNum, "window")   # FIN ahead of the data
                return
            self.finIndex = rcvBase
        elif seg.seqNum != segment.mask(self.finIndex):
            segment.traceDrop(seg.seqNum, "window")
            return
        self._sendFinAck(seg.seqNum)

    def _sendAck(self, index):
        """Acknowledge logical index `index`, advertising our free space."""
        ack = RDTSegment(ackNum=segment.mask(index), flags=segment.FLAG_ACK,
                         rcvWin=self.buf.freeSlots())
        rcvBase = self.buf.firstEmpty()
        segment.traceSend(ack, rcvBase, rcvBase, ack.rcvWin)
        try:
            self.sock.sendto(ack.pack(), self.channelAddr)
        except OSError:
            pass                    # socket closed during shutdown

    def _sendFinAck(self, finSeq):
        """Send FIN|ACK whose ackNum is the FIN's own sequence number.

        Does nothing until the application has delivered every segment below
        finIndex. After each reply the linger clock restarts, and the first
        reply closes the buffer so receive() can return None.
        """
        with self.buf.cv:
            if self.delivered < self.finIndex:
                return              # still draining the buffer: not yet
        reply = RDTSegment(ackNum=finSeq, flags=segment.FLAG_ACK | segment.FLAG_FIN,
                           rcvWin=self.buf.freeSlots())
        rcvBase = self.buf.firstEmpty()
        segment.traceSend(reply, rcvBase, rcvBase, reply.rcvWin)
        try:
            self.sock.sendto(reply.pack(), self.channelAddr)
        except OSError:
            return                  # socket closed during shutdown
        self.lingerUntil = time.monotonic() + self.linger
        if not self.finSeen:
            self.finSeen = True
            # Everything has been delivered and no more segments are coming.
            self.buf.close()

    def receive(self):
        """Return one segment's payload, in order, blocking until there is one.

        Return None once the sender has closed the connection and everything
        has been handed over. Each segment must be returned exactly once, ever,
        however many times it arrives.
        """
        # getNext() blocks until the segment at base is present, removes it,
        # and returns None only after the buffer has been closed (by a FIN)
        # and nothing is left to hand over.
        seg = self.buf.getNext()
        if seg is None:
            return None
        segment.traceDeliver(self.delivered, seg.length)
        with self.buf.cv:
            self.delivered += 1     # the network thread reads this under buf.cv
        return seg.payload

    def waitClosed(self):
        """Block until the connection has been taken down, and report whether
        it was taken down cleanly.

        After acknowledging a FIN, do not exit immediately: if that
        acknowledgement is lost the sender will ask again, and there is nobody
        left to answer. Wait a bounded time, answer any further FIN, and only
        then return.
        """
        # The network thread keeps running while we sleep here, answering any
        # repeated FIN and pushing lingerUntil forward each time. We return
        # once a full linger period has passed with no new FIN. This is the
        # same idea as TCP's TIME_WAIT. Without a FIN there was no clean close.
        if not self.finSeen:
            return False
        while time.monotonic() < self.lingerUntil:
            time.sleep(0.02)
        return True


# ============================================================================
# GIVEN - do not modify anything below this line.
#
# Argument parsing, socket setup, registration with the channel and the writing
# of the output file, including the --slow pacing that fills the receive buffer.
# The grading script invokes exactly these options, and none of this is what the
# project is teaching, so it is handed to you rather than assigned.
# ============================================================================

def parseArgs(argv):
    ap = argparse.ArgumentParser(description="CMPT 371 Project 3 - RDT receiver")
    ap.add_argument("--channel", type=int, required=True,
                    help="the port channel.py printed for the receiver side")
    ap.add_argument("--out", required=True, help="write the received file here")
    ap.add_argument("--protocol", default="gbn", choices=("gbn", "sr"))
    ap.add_argument("--trace", default=None, help="write the event log here")
    ap.add_argument("--slow", type=int, default=0,
                    help="milliseconds the application spends on each segment")
    return ap.parse_args(argv)


def openSocket(channelPort):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((config.HOST, 0))
    # A generous receive buffer: a burst that arrives while this program is
    # busy elsewhere is otherwise dropped by the operating system, and looks
    # exactly like loss the channel never injected.
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 * 1024 * 1024)
    # One empty datagram announces this end to the channel, which has no other
    # way to learn where to forward. Empty datagrams are never forwarded.
    sock.sendto(b"", (config.HOST, channelPort))
    return sock


IDLE_EXIT = 5.0  # seconds without a delivered segment before giving up


def application(receiver, outPath, slowMs, progress):
    """Drain delivered payloads into the output file, optionally slowly."""
    with open(outPath, "wb") as out:
        while True:
            payload = receiver.receive()
            if payload is None:
                return
            out.write(payload)
            out.flush()
            progress[0] = time.monotonic()
            if slowMs:
                time.sleep(slowMs / 1000.0)


def main(argv=None):
    args = parseArgs(argv if argv is not None else sys.argv[1:])
    if (not isinstance(segment.SEED, int) or isinstance(segment.SEED, bool)
            or segment.SEED <= 0):
        sys.exit("set SEED at the top of segment.py to your Canvas group number")
    segment.traceOpen(args.trace)

    sock = openSocket(args.channel)
    receiver = Receiver(sock, (config.HOST, args.channel), args.protocol)
    receiver.start()

    # The application runs on its own thread so that this one can notice a
    # stream that has stopped arriving. Graceful teardown is task 4; until it is
    # written, nothing ever makes receive() return None and this program would
    # otherwise hang after the last segment, failing the earlier tasks as well.
    # Whatever was delivered has already been written, and the grading script
    # compares the file, so exiting here loses nothing that was received.
    progress = [time.monotonic()]
    worker = threading.Thread(target=application,
                              args=(receiver, args.out, args.slow, progress),
                              daemon=True)
    worker.start()
    while worker.is_alive():
        worker.join(timeout=0.25)
        if time.monotonic() - progress[0] > IDLE_EXIT:
            break
    ok = receiver.waitClosed() if not worker.is_alive() else True
    sock.close()
    if not ok:
        print("transfer failed: the sender stopped before closing", file=sys.stderr)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()