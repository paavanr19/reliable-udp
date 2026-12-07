# Name: <Paavan Randhawa> (<301614138>), <Yongxi Yang> (<301576062>), <Samantha Gan> (<301614044>)
"""The sending half of the protocol: Go-Back-N and Selective Repeat.

Stop-and-wait is Go-Back-N with a window of one, so build task 1 in a way that
task 2 can widen rather than replace.

Everything below the GIVEN line is written for you, including the argument
parser and the reading of the input file. Implement the class above it.
"""

import argparse
import socket
import sys
import threading
import time

import config
import segment
from segment import RDTSegment, RdtBuffer

MAX_RETRIES=10 #how long before we decide the receiver is gone

class Sender:
    """One direction of a connection, from the application into the channel.

    Two threads. The application thread calls send() and close(); the network
    thread you start in start() owns the socket, receives acknowledgements and
    runs the retransmission timers. They share the window, so decide which lock
    protects which variable and write it down here -- you will be asked.

        Locks:
      - self.buffer.cv (the buffer's Condition) protects slots, base and next
      - self.lock protects self.deadline, self.window, self.fin_index and self.timeouts_in_a_row
      - send() calls putNext before taking self.lock, so the network thread
        can still process ACKs while send() waits for room
    """

    def __init__(self, sock, channelAddr, protocol):
        """Set up the window and the timers.

        The window is a segment.RdtBuffer. Size it with config.WINDOW for now.
        In task 5 you replace that with segment.checkWindow(protocol), which
        returns the same number but refuses to run when the configured window is
        too wide for the sequence space; leave it as config.WINDOW until you
        have written windowLimit, because checkWindow asks windowLimit for the
        answer and cannot work before it exists.

        The buffer owns base, next and the segments themselves, so this class
        never touches slots directly: it calls putNext to admit a segment, get
        to fetch one for retransmission, markAcked when an ACK arrives, and
        setLimit when flow control or congestion control narrows the window.

        Beside it you need the receiver's advertised window and your timer
        deadlines, and one threading.Lock of your own to protect them. That lock
        is yours and is not the buffer's: RdtBuffer has its own Condition
        guarding slots, base and next, and never needs yours. Two primitives,
        two jobs -- a Condition where a thread has to wait for the buffer to
        change, a plain Lock where it only has to read and write your own
        fields without another thread doing so at the same time.

        The indices the buffer keeps never wrap; reduce them into the sequence
        space only when a segment is built, so exactly one place in your code
        has to think about wrapping.

        Timers are deadlines, not threads. Keep the time by which an ACK must
        arrive, and None when no timer is running: one deadline for the whole
        window under Go-Back-N, one per segment under Selective Repeat --
        RDTSegment already has a `deadline` attribute for exactly that.
        Cancelling a timer is then an assignment. The value is config.RTO_INIT
        and it does not change; measuring the path is the bonus.
        """
        #buffer which stores outgoing segments that have been transmitted but haven't been acknowledged yet
        #checkWindow returns WINDOW, or refuses to run if WINDOW is too big for the sequence space
        self.buffer=RdtBuffer(segment.checkWindow(protocol)) 

        #store the udp socket used to send/receive datagrams
        self.sock=sock

        #store receiver's address (ip address + port)
        self.channelAddr=channelAddr

        #store the protocol (go back n or selective repeat)
        self.protocol=protocol

        #create a lock to protect timer deadline and the window
        self.lock=threading.Lock()

        #store the retransmission deadline 
        self.deadline=None

        #current usable window: min(WINDOW, receiver's rcvWin). protected by self.lock
        self.window=segment.checkWindow(protocol) #initially, the window is the maximum allowed by the protocol 

        #the FIN's number (None until we send it)
        self.fin_index=None

        #a flag which turns on when the receiver acknowledges the FIN, so we can close the connection
        self.fin_acked=threading.Event() 

        #why the transfer failed (None if it doesn't)
        self.failed=None

        #how many timeouts since we last heard from the receiver
        self.timeouts_in_a_row=0



    def start(self):
        """Start the network thread.

        That thread is one loop and nothing else. Give the socket a short
        timeout -- a few milliseconds -- so it wakes whether or not a datagram
        arrived, and each time round:

            * if a datagram arrived, validate it and act on it: an ACK marks
              its segment, may advance base, and clears that segment's
              deadline. Task 3 also reads rcvWin off it and calls setLimit.
            * then compare time.monotonic() against the deadlines you kept and
              retransmit whatever has expired, emitting traceTimeout first.

        Do the socket call outside the buffer's Condition, never inside it.
        """

        # Limit how long each socket read waits for a datagram
        self.sock.settimeout(0.005)

        def network_loop():
            while True:
                try:
                    data, _address = self.sock.recvfrom(65535)
                except socket.timeout:
                    data = None  # Check the retransmission timer even without an ACK
                except OSError:
                    return

                ack = None
                fin_ack=None #set if the receiver replied to our FIN
                if data is not None and RDTSegment.validate(data) is None:
                    received = RDTSegment.unpack(data)
                    if received.flags == segment.FLAG_ACK: #normal ack (flags 0X1)
                        ack = received
                    elif received.flags == segment.FLAG_ACK | segment.FLAG_FIN:  #FIN|ACK (flags 0x3):receiver's reply to our FIN
                        fin_ack=received

                with self.lock:
                    with self.buffer.cv:
                        base = self.buffer.base
                        next_seq = self.buffer.next

                    #any reply means the receiver is still alive, so reset the timeout counter
                    if ack is not None or fin_ack is not None:
                        self.timeouts_in_a_row=0

                    #FIN|ACK: tell close() that our FIN got through
                    if fin_ack is not None:
                        segment.traceRecv(fin_ack, base, next_seq, self.window)
                        if self.fin_index is not None and fin_ack.ackNum == segment.mask(self.fin_index):
                            self.fin_acked.set() #tell close() that the FIN was acknowledged

                    # Go Back N's are cumulative - "ACK n" means every segment up to n arrived
                    if ack is not None: #if we received an ACK, mark the corresponding segment as acknowledged and update the deadline if necessary

                        self.window=min(config.WINDOW,ack.rcvWin) #update the window size based on the receiver's advertised window
                        self.buffer.setLimit(self.window) #update the buffer's limit based on the receiver's advertised window
                        segment.traceRecv(ack, base, next_seq, self.window)

                        #check how many places past base this ACK is
                        offset=(ack.ackNum - segment.mask(base)) % segment.space()

                        #check if the ACK is for a segment we're still waiting for
                        if self.protocol=="sr":
                            if segment.inWindow(ack.ackNum,segment.mask(base),next_seq-base):
                                i=base+offset
                                pending=self.buffer.get(i)
                                if pending is not None: #safety check: skip if the slot is empty
                                    pending.deadline=None #cancel the timer for this segment
                                self.buffer.markAcked(i) #mark the segment as acknowledged
                                with self.buffer.cv:
                                    base = self.buffer.base
                                    next_seq = self.buffer.next
                        elif segment.inWindow(ack.ackNum, segment.mask(base),next_seq-base): #go back n
                            #mark everything from base up to the ACK as received
                            for i in range(base, base + offset + 1):
                                self.buffer.markAcked(i)

                            #if we're still waiting on some, restart the timer
                            if self.buffer.outstanding()>0:
                                self.deadline = time.monotonic() + config.RTO_INIT
                            else: #if we're not waiting on any, stop the timer
                                self.deadline = None

                            #base changed after we updated the buffer, so we need to update it
                            with self.buffer.cv:
                                base = self.buffer.base
                                next_seq = self.buffer.next

                    if self.protocol=="sr":
                        now=time.monotonic()
                        expired=[]
                        for i in range(base,next_seq):
                            pending=self.buffer.get(i)
                            if pending is not None and not pending.acked and pending.deadline is not None and now >= pending.deadline: 
                                expired.append(pending) #if the segment is still waiting for an ACK and its deadline has passed, add it to the list of expired segments
                        if not expired:
                            continue #if no segments have expired, continue to the next iteration of the loop

                        #too many timeouts in a row with no reply: the receiver is gone
                        self.timeouts_in_a_row+=1
                        if self.timeouts_in_a_row>MAX_RETRIES:
                            self.failed="receiver is gone"
                            self.buffer.close() #wake send() if it's stuck waiting for room, so it returns False and we exit
                            continue

                        for pending in expired:
                            segment.traceTimeout(pending.seqNum,base,next_seq) #trace the timeout for the expired segment
                            try: #send the segment to the receiver
                                self.sock.sendto(pending.pack(),self.channelAddr)
                            except OSError: #if the socket is closed, stop the network thread and close the buffer
                                self.buffer.close()
                                return
                            segment.traceSend(pending,base,next_seq,self.window) #trace the segment being sent

                            #start a fresh timer after resending
                            pending.deadline=time.monotonic()+config.RTO_INIT
                        continue

                    if self.deadline is None or time.monotonic() < self.deadline:
                        continue

                    #too many timeouts in a row with no reply: the receiver is gone
                    self.timeouts_in_a_row+=1
                    if self.timeouts_in_a_row>MAX_RETRIES:
                        self.failed="receiver is gone"
                        self.deadline=None
                        self.buffer.close() #wake send() if it's stuck waiting for room, so it returns False and we exit
                        continue

                    #resend every segment we're still waiting on with the oldest first
                    segment.traceTimeout(segment.mask(base),base,next_seq) #trace the timeout for the oldest unACKed segment
                    for i in range(base,next_seq):
                        pending=self.buffer.get(i)
                        if pending is None: #safety check: skip if the slot is empty
                            continue
                        try: #send the segment to the receiver
                            self.sock.sendto(pending.pack(),self.channelAddr)
                        except OSError: #if the socket is closed, stop the network thread and close the buffer
                            self.deadline=None
                            self.buffer.close()
                            return
                        segment.traceSend(pending,base,next_seq,self.window) #trace the segment being sent

                    #start a fresh timer after resending
                    self.deadline=time.monotonic()+config.RTO_INIT

        threading.Thread(target=network_loop, daemon=True).start()


    def send(self, payload):
        """Hand one segment's worth of data to the protocol.

        Blocks while the window is full, and returns True once the segment has
        been accepted for transmission, or False if the transfer has failed.

        One exception to blocking: if the receiver has advertised a window of
        zero and nothing is outstanding, no acknowledgement will ever arrive to
        reopen it, because there is nothing left to acknowledge. After
        config.PERSIST seconds, transmit anyway.
        """

        with self.buffer.cv:
            next_sequence_number = segment.mask(self.buffer.next)
        data_segment = RDTSegment(seqNum=next_sequence_number, payload=payload)

        # wait for room in our window, but only PERSIST seconds at a time
        while not self.buffer.putNext(data_segment, timeout=config.PERSIST):
            if self.buffer.closed: #buffer closed, transfer failed
                return False
            if self.buffer.outstanding() == 0: #if the receiver's window is zero and nothing is outstanding, send anyway after PERSIST seconds
                #window is 0 and nothing is out, so no ACK will ever come to reopen it
                #send one segment anyway (the probe) - its ACK will tell us the real window (rcvWin)
                self.buffer.putNext(data_segment, force=True) #put the segment in the buffer so it can be sent
                break

        data = data_segment.pack()

        with self.lock:
            #transmit the segment
            self.sock.sendto(data, self.channelAddr)

            with self.buffer.cv:
                base = self.buffer.base
                next_seq = self.buffer.next

            segment.traceSend(data_segment, base, next_seq, self.window)

            #go back n uses a single timer for the oldest unACKed segment (base)
            #if a timer is already running, it's timing an older segment, so don't reset it
            #the network thread restarts or stops the timer when acks arrive
            if self.protocol=="sr":
                data_segment.deadline=time.monotonic()+config.RTO_INIT #start a timer for this segment
            elif self.deadline is None:  #if no timer is outstanding, start one for the oldest unACKed segment (base
                self.deadline = time.monotonic() + config.RTO_INIT

        return True


    def close(self):
        """Wait for every segment to be acknowledged, then take the connection
        down: send a FIN, retransmit it if it is lost, and return True once it
        has been acknowledged. Return False if the connection could not be
        closed. Must return within a bounded time in either case.
        """

        #wait until all the data has been ACKed
        while self.buffer.outstanding() > 0 and self.failed is None:
            time.sleep(0.01)
        if self.failed is not None:
            return False #if the transfer failed, return False

        #build the FIN
        with self.buffer.cv:
            fin_index=self.buffer.next #the FIN's sequence number is the next one after the last data segment
        with self.lock:
            self.fin_index=fin_index
        fin=RDTSegment(seqNum=segment.mask(fin_index), flags=segment.FLAG_FIN)

        #the receiver holds its FIN|ACK until its application has drained the
        #receive buffer, which can take RCV_BUF * (time per segment); allow for it
        fin_attempts = MAX_RETRIES + int(config.RCV_BUF * config.PERSIST / config.RTO_INIT) + 1

        #send the FIN, fait for the reply, respond if needed
        for attempt in range(fin_attempts):
            if attempt > 0: 
                segment.traceTimeout(segment.mask(fin_index), fin_index, fin_index) #trace the timeout for the FIN
            self.sock.sendto(fin.pack(), self.channelAddr) #send the FIN to the receiver
            segment.traceSend(fin, fin_index, fin_index, self.window) #trace the FIN being sent
            if self.fin_acked.wait(config.RTO_INIT): #wait for the receiver to acknowledge the FIN, with a timeout
                return True #if the FIN was acknowledged, return True

        self.failed="FIN not acknowledged" #if the FIN was not acknowledged after MAX_RETRIES, return False
        return False

        
        


# ============================================================================
# GIVEN - do not modify anything below this line.
#
# Argument parsing, socket setup and the reading of the input file. The grading
# script invokes exactly these options, and none of this is what the project is
# teaching, so it is handed to you rather than assigned.
# ============================================================================

def parseArgs(argv):
    ap = argparse.ArgumentParser(description="CMPT 371 Project 3 - RDT sender")
    ap.add_argument("--channel", type=int, required=True,
                    help="the port channel.py printed for the sender side")
    ap.add_argument("--in", dest="inPath", required=True, help="file to send")
    ap.add_argument("--protocol", default="gbn", choices=("gbn", "sr"))
    ap.add_argument("--trace", default=None, help="write the event log here")
    return ap.parse_args(argv)


def openSocket():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind((config.HOST, 0))
    # A generous receive buffer: a burst of acknowledgements that arrives while
    # this program is busy elsewhere is otherwise dropped by the operating
    # system, and looks exactly like loss the channel never injected.
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 * 1024 * 1024)
    return sock


def main(argv=None):
    args = parseArgs(argv if argv is not None else sys.argv[1:])
    if (not isinstance(segment.SEED, int) or isinstance(segment.SEED, bool)
            or segment.SEED <= 0):
        sys.exit("set SEED at the top of segment.py to your Canvas group number")
    segment.traceOpen(args.trace)

    data = open(args.inPath, "rb").read()
    sock = openSocket()
    sender = Sender(sock, (config.HOST, args.channel), args.protocol)
    sender.start()
    for i in range(0, len(data), config.MSS):
        if not sender.send(data[i:i + config.MSS]):
            break
    try:
        ok = sender.close()
    except NotImplementedError:
        # Graceful teardown is task 4. Until it is written, give the last window
        # time to be acknowledged and then exit cleanly, so that the tasks
        # before it are still graded on the bytes that arrived rather than on
        # how the connection ended. This costs two seconds and nothing else.
        time.sleep(2.0)
        ok = True
    sock.close()
    if not ok:
        print("transfer failed: %s" % (getattr(sender, "failed", None) or "unknown"),
              file=sys.stderr)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
