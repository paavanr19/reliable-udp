# Name: <your full name> (<your student number>), <partner> (<their number>)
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
        if protocol == "sr":
            raise NotImplementedError("Selective Repeat is in task 5")

        self.sock = sock                  # UDP socket, already registered with the channel
        self.channelAddr = channelAddr    # where every ACK is sent
        self.protocol = protocol          # "gbn" or "sr"

        # Holds segments that arrived in order but the application has not
        # read yet. Its free space is the rcvWin we advertise.
        self.buf = RdtBuffer(config.RCV_BUF)

        # Receive-window width, only used by Selective Repeat (task 5).
        self.window = config.WINDOW

        # Logical index of the next segment receive() hands to the
        # application. Only the application thread reads or writes it. It is
        # used for the DELIVER trace, which must show unwrapped indices.
        self.delivered = 0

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
    - _sendAck(): builds one ACK (ACK flag, mask() number and rcvWin), logs it, and sends
                  to channel.
    '''

    def _networkLoop(self): #passes segments to _handleGbn
        """Read, validate and handle datagrams until the socket is closed."""
        while True:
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

            # 2. Only data segments are handled here. A receiver never
            #    receives ACKs, and FIN handling is task 4.
            if seg.isAck or seg.isFin:
                continue

            self._handleGbn(seg)

    def _handleGbn(self, seg): # What happens to a valid segment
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
            # The expected segment. putSeqNum returns False only if buffer is full because the application is reading slowly; then
            # we must not accept it, and fall through to re-acknowledge.
            if self.buf.putSeqNum(seg, rcvBase):
                rcvBase += 1
                self._sendAck(rcvBase - 1)
                return

        # Not the expected segment (a duplicate, or one that arrived out of order), or no room for it. Discard
        segment.traceDrop(seg.seqNum, "window")

        # Re-acknowledge the last in-order segment. If nothing has been
        # received yet (rcvBase == 0), there is nothing to acknowledge and
        # index -1 is not valid, so send no ACK at all.
        if rcvBase > 0:
            self._sendAck(rcvBase - 1)

    def _sendAck(self, index): # sent to 2 places
        """Acknowledge logical index `index`, advertising our free space."""
        ack = RDTSegment(ackNum=segment.mask(index), flags=segment.FLAG_ACK,
                         rcvWin=self.buf.freeSlots())
        rcvBase = self.buf.firstEmpty()
        segment.traceSend(ack, rcvBase, rcvBase, ack.rcvWin)
        try:
            self.sock.sendto(ack.pack(), self.channelAddr)
        except OSError:
            pass                    # socket closed during shutdown


    def receive(self):
        """Return one segment's payload, in order, blocking until there is one.

        Return None once the sender has closed the connection and everything
        has been handed over. Each segment must be returned exactly once, ever,
        however many times it arrives.
        """
        # getNext() blocks until the segment at base is present, removes it,
        # and returns None only after the buffer has been closed (task 4).
        seg = self.buf.getNext()
        if seg is None:
            return None
        segment.traceDeliver(self.delivered, seg.length)
        self.delivered += 1
        return seg.payload

    def waitClosed(self):
        """Block until the connection has been taken down, and report whether
        it was taken down cleanly.

        After acknowledging a FIN, do not exit immediately: if that
        acknowledgement is lost the sender will ask again, and there is nobody
        left to answer. Wait a bounded time, answer any further FIN, and only
        then return.
        """
        # Task 4. Until then main() never calls this: receive() only returns
        # None after a FIN closes the buffer.
        raise NotImplementedError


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
