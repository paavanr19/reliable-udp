#!/usr/bin/env python3
"""Run the CMPT 371 RDT tests and save real traces and CSV summaries.

Run with Python 3.11+. Each trial uses a temporary copy of the protocol files.
The config.py in the original project is never edited by this program.
"""

import argparse
import ast
import csv
import random
import re
import runpy
import shutil
import subprocess
import sys
import time
import zipfile
from contextlib import ExitStack
from dataclasses import dataclass, replace
from pathlib import Path
from tempfile import TemporaryDirectory, mkdtemp

FILES = ("channel.py", "config.py", "segment.py", "rdtSender.py", "rdtReceiver.py")
PROFILES = ("clean", "loss", "corrupt", "dup", "reorder", "hostile")
TRACE_FIELD = re.compile(r"(\w+)=([^\s]+)")
CHANNEL_PACKET = re.compile(r"^([da]) (?:seq|ack) (\d+) attempt (\d+)\b")


@dataclass(frozen=True)
class Case:
    name: str
    task: str
    profile: str
    size: int
    window: int = 4
    mss: int = 100
    rcv_buf: int = 8
    bits: int = 16
    protocol: str = "gbn"
    slow: int = 0
    timeout: float = 40
    checks: tuple = ()
    target: int | None = None

    @property
    def segments(self):
        return (self.size + self.mss - 1) // self.mss

    @property
    def space(self):
        return 1 << self.bits

    def overrides(self):
        return dict(MSS=self.mss, WINDOW=self.window, RCV_BUF=self.rcv_buf, SEQ_BITS=self.bits)


def literal_setting(path, setting):
    for node in ast.parse(path.read_text(encoding="utf-8")).body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == setting:
                    return ast.literal_eval(node.value)
    raise ValueError(f"{path.name} has no assignment for {setting}")


def copy_project(source_dir, target_dir, overrides):
    target_dir.mkdir()
    for name in FILES:
        shutil.copyfile(source_dir / name, target_dir / name)

    path = target_dir / "config.py"
    text = path.read_text(encoding="utf-8")
    for setting, value in overrides.items():
        pattern = rf"(?m)^([ \t]*{setting}[ \t]*=[ \t]*)[^#\n]+"
        text, count = re.subn(pattern, lambda match: f"{match[1]}{value!r}  ", text, count=1)
        if count != 1:
            raise ValueError(f"Cannot override {setting} in config.py")
    path.write_text(text, encoding="utf-8")


def trace_fields(line):
    fields = dict(TRACE_FIELD.findall(line))
    if "ev" not in fields:
        return None
    return {
        "line": line.rstrip(),
        "ev": fields["ev"],
        **{key: int(value, 16 if key == "flags" else 10)
           for key, value in fields.items()
           if key in {"t_ms", "seed", "seq", "ack", "flags", "len", "base", "next", "win", "cwnd"}},
        **({"reason": fields["reason"]} if "reason" in fields else {}),
    }


def read_trace(path):
    if not path.is_file():
        return []
    events = []
    with path.open(encoding="utf-8") as trace:
        for line in trace:
            event = trace_fields(line)
            if event is not None:
                events.append(event)
    return events


def is_packet(event, direction, flags):
    return event["ev"] == direction and event.get("flags") == flags


def save_csv(path, fields, rows):
    with path.open("w", newline="", encoding="utf-8") as output:
        writer = csv.DictWriter(output, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def start_process(stack, children, project, run_dir, name, command):
    stdout = stack.enter_context((run_dir / f"{name}.stdout.log").open("wb"))
    log_name = "channel.log" if name == "channel" else f"{name}.stderr.log"
    stderr = stack.enter_context((run_dir / log_name).open("wb"))
    process = subprocess.Popen(
        [sys.executable, "-B", *command],
        cwd=project,
        stdout=stdout,
        stderr=stderr,
        stdin=subprocess.DEVNULL,
    )
    children.append(process)
    return process


def wait_for_channel(project, run_dir, stack, children, profile):
    process = start_process(
        stack, children, project, run_dir, "channel",
        ["channel.py", "--profile", profile, "--ports", "0,0"],
    )
    deadline = time.monotonic() + 5
    stdout = run_dir / "channel.stdout.log"
    while time.monotonic() < deadline:
        ports = dict((side, int(port)) for port, side in re.findall(
            r"Listening on port (\d+) side (sender|receiver)", stdout.read_text(encoding="utf-8")
        ))
        if "sender" in ports and "receiver" in ports:
            return ports
        if process.poll() is not None:
            raise RuntimeError(f"Channel exited with status {process.returncode}")
        time.sleep(0.01)
    raise TimeoutError("Channel did not publish both ports within five seconds")


def wait_for_registration(receiver, log_path):
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        if receiver.poll() is not None:
            raise RuntimeError(f"Receiver exited during startup with status {receiver.returncode}")
        if "receiver registered from " in log_path.read_text(encoding="utf-8"):
            return
        time.sleep(0.01)
    raise TimeoutError("Receiver did not register within five seconds")


def execute_trial(case, project, run_dir, source_file):
    children = []
    sender = receiver = None
    started = time.monotonic()
    times = {}
    error = None
    with ExitStack() as stack:
        try:
            ports = wait_for_channel(project, run_dir, stack, children, case.profile)
            receiver = start_process(
                stack, children, project, run_dir, "receiver",
                ["rdtReceiver.py", "--channel", str(ports["receiver"]),
                 "--protocol", case.protocol, "--slow", str(case.slow),
                 "--out", str(run_dir / "received.bin"),
                 "--trace", str(run_dir / "receiver.trace")],
            )
            wait_for_registration(receiver, run_dir / "channel.log")
            sender = start_process(
                stack, children, project, run_dir, "sender",
                ["rdtSender.py", "--channel", str(ports["sender"]),
                 "--protocol", case.protocol, "--in", str(source_file),
                 "--trace", str(run_dir / "sender.trace")],
            )
            deadline = time.monotonic() + case.timeout
            monitor = "teardown" in case.checks or "kill-receiver" in case.checks
            reader = None

            while True:
                now = time.monotonic()
                receiver_trace = run_dir / "receiver.trace"
                if monitor and reader is None and receiver_trace.is_file():
                    reader = stack.enter_context(receiver_trace.open(encoding="utf-8"))
                if reader is not None:
                    for line in reader:
                        event = trace_fields(line)
                        if event is None:
                            continue
                        if is_packet(event, "SEND", 3):
                            times["finack_seen"] = now
                        if (event["ev"] == "DELIVER" and "kill-receiver" in case.checks
                                and "receiver_killed" not in times and receiver.poll() is None):
                            receiver.kill()
                            times["receiver_killed"] = now

                if sender.poll() is not None:
                    times.setdefault("sender_exit", now)
                if receiver.poll() is not None:
                    times.setdefault("receiver_exit", now)
                if sender.returncode is not None and receiver.returncode is not None:
                    break
                if now >= deadline:
                    raise TimeoutError(f"Endpoints did not both exit within {case.timeout:g} seconds")
                time.sleep(0.01)

        except (OSError, RuntimeError, TimeoutError) as exc:
            error = str(exc)
            times["error_at"] = time.monotonic()
        finally:
            sender_status = sender.poll() if sender is not None else None
            receiver_status = receiver.poll() if receiver is not None else None
            for process in reversed(children):
                if process.poll() is None:
                    process.kill()
                process.wait()

    if "sender_exit" in times and "receiver_killed" in times:
        times["sender_exit_after_kill_s"] = round(times["sender_exit"] - times["receiver_killed"], 3)
    if "receiver_exit" in times and "finack_seen" in times:
        times["receiver_linger_ms"] = round(1000 * (times["receiver_exit"] - times["finack_seen"]))
    return sender_status, receiver_status, round(time.monotonic() - started, 3), times, error


def channel_entries(text):
    for line in text.splitlines():
        match = CHANNEL_PACKET.match(line)
        if match:
            direction, number, attempt = match.groups()
            yield direction, int(number), int(attempt), line


def reacknowledgements(receiver, case, reasons):
    """Return trace evidence and errors for drops that should be re-ACKed."""
    recent_base = None
    evidence = []
    errors = []
    events = [event for event in receiver if event["ev"] in {"RECV", "DROP", "SEND", "CORRUPT"}]
    for index, event in enumerate(events):
        if is_packet(event, "RECV", 0):
            recent_base = event.get("base")
        if event["ev"] != "DROP" or event.get("reason") not in reasons or recent_base is None:
            continue
        if "out-of-order" in case.checks and event["seq"] <= recent_base:
            continue

        following = events[index + 1:index + 2]
        ack = following[0] if following and is_packet(following[0], "SEND", 1) else None
        if case.protocol == "gbn" and recent_base == 0:
            if ack:
                errors.append("Receiver ACKed out-of-order data before any in-order data")
            continue

        expected = (recent_base - 1) % case.space if case.protocol == "gbn" else event["seq"]
        if ack is None or ack.get("ack") != expected:
            errors.append(f"Expected repeated ACK {expected} after {event['line']}")
        else:
            evidence.extend((event["line"], ack["line"]))
    return evidence, errors


def retransmissions(sender, case, rto_ms):
    """Check GBN timeout bursts and SR's single timed retransmissions."""
    problems = []
    evidence = []
    last_send = {}
    last_send_logical = set()
    count = 0
    for position, event in enumerate(sender):
        if is_packet(event, "SEND", 0):
            last_send[event["seq"]] = event["t_ms"]
            base = event["base"]
            logical = base + (event["seq"] - base) % case.space
            if logical < event["next"]:
                last_send_logical.add(logical)
        if event["ev"] != "TIMEOUT" or event["base"] == event["next"]:
            continue

        count += 1
        wire = event["seq"] % case.space
        if case.protocol == "gbn":
            expected = [index % case.space for index in range(event["base"], event["next"])]
        else:
            expected = [wire]
            earlier = last_send.get(wire)
            if earlier is None or event["t_ms"] - earlier < rto_ms - 5:
                problems.append(f"SR timeout for {wire} before one full RTO: {event['line']}")

        following = sender[position + 1:position + 1 + len(expected)]
        resent = [record["seq"] for record in following if is_packet(record, "SEND", 0)]
        if resent != expected:
            problems.append(f"TIMEOUT seq={wire}: expected retransmissions {expected}, saw {resent}")
        if case.protocol == "sr" and position + 2 < len(sender):
            extra = sender[position + 2]
            if is_packet(extra, "SEND", 0):
                base = extra["base"]
                logical = base + (extra["seq"] - base) % case.space
                if logical < extra["next"] and logical in last_send_logical:
                    problems.append(f"SR resent another segment without a TIMEOUT: {extra['line']}")
        if not evidence and len(expected) > 0:
            evidence.extend([event["line"], *(record["line"] for record in following)])
    return count, problems, evidence


def flow_control(sender, receiver):
    """Find a closed window, a single probe, and a later reopening ACK."""
    zero = probe = None
    seen_data = set()
    errors = []
    evidence = []
    for event in sender:
        if is_packet(event, "RECV", 1):
            if event["win"] == 0 and zero is None:
                zero = event
            if event["win"] > 0:
                if probe is not None and not evidence:
                    evidence = [zero["line"], probe["line"], event["line"]]
                zero = probe = None
        if is_packet(event, "SEND", 0):
            fresh = event["seq"] not in seen_data
            seen_data.add(event["seq"])
            outstanding = event["next"] - event["base"]
            if fresh and event["win"] == 0 and zero is not None:
                if outstanding != 1:
                    errors.append(f"Zero-window probe must occupy one slot: {event['line']}")
                if probe is None:
                    probe = event
            if fresh and event["win"] > 0 and outstanding > event["win"]:
                errors.append(f"New data exceeded the advertised window: {event['line']}")

    advertised = [event.get("win") for event in receiver if is_packet(event, "SEND", 1)]
    if 0 not in advertised:
        errors.append("Receiver did not log a zero-window advertisement")
    if not evidence:
        errors.append("No zero-window → data probe → reopening ACK sequence")
    return errors, evidence


def check_teardown(sender, receiver, case, entries, times):
    errors = []
    evidence = []
    expected = case.segments % case.space
    fins = [event for event in sender if is_packet(event, "SEND", 2)]
    replies = [event for event in receiver if is_packet(event, "SEND", 3)]
    received = [event for event in sender if is_packet(event, "RECV", 3)]

    if not (fins and replies and received):
        return ["Missing FIN, receiver FIN|ACK, or sender receipt of FIN|ACK"], evidence

    if any(event["seq"] != expected or event["len"] != 0 for event in fins):
        errors.append(f"FIN should have seq={expected} and no payload")
    if any(event["ack"] != expected for event in replies + received):
        errors.append(f"FIN|ACK should acknowledge {expected}")
    acknowledged = set()
    for ack in sender[:sender.index(fins[0])]:
        if not is_packet(ack, "RECV", 1):
            continue
        base = ack["base"]
        index = base + (ack["ack"] - base) % case.space
        if index >= ack["next"]:
            continue
        if case.protocol == "gbn":
            acknowledged.update(range(base, index + 1))
        else:
            acknowledged.add(index)
    if any(index not in acknowledged for index in range(case.segments)):
        errors.append("First FIN was sent before all data segments were acknowledged")
    if any(event["ev"] == "DELIVER" for event in receiver[receiver.index(replies[0]) + 1:]):
        errors.append("Receiver delivered data after its first FIN|ACK")
    # The parent observes the trace and process exit about every 10 ms.
    if times.get("receiver_linger_ms", 0) <= 0:
        errors.append("No receiver linger could be observed after its last FIN|ACK")

    if "lost-fin" in case.checks or "lost-finack" in case.checks:
        direction = "d" if "lost-fin" in case.checks else "a"
        lost = [line for side, number, attempt, line in entries
                if side == direction and number == expected and attempt == 0 and "DROP policy" in line]
        if not lost or len(fins) < 2:
            errors.append("Expected teardown loss and FIN retransmission were not observed")
        else:
            between = sender[sender.index(fins[0]) + 1:sender.index(fins[1])]
            retry_timeouts = [event for event in between
                              if event["ev"] == "TIMEOUT" and event.get("seq") == expected]
            if not retry_timeouts:
                errors.append("No FIN TIMEOUT was logged before its retransmission")
            evidence.extend(event["line"] for event in retry_timeouts)
        if direction == "a" and len(replies) < 2:
            errors.append("Receiver did not send a second FIN|ACK")
        evidence.extend(lost)

    evidence.extend(event["line"] for event in [*fins[:3], *replies[:3], received[-1]])
    return errors, evidence


def check_bonus(sender, entries, run_dir, rto_ms):
    errors = []
    notes = []
    evidence = []
    samples = []
    last_sent = {}
    last_ack = None
    duplicates = 0
    expected_fast = None
    fast = None
    timeout_reset = False
    post_timeout = False
    data_count_by_seq = {}
    send_by_attempt = {}

    for event in sender:
        if is_packet(event, "SEND", 0):
            wire = event["seq"]
            cwnd = event.get("cwnd")
            attempt = data_count_by_seq.get(wire, 0)
            data_count_by_seq[wire] = attempt + 1
            send_by_attempt[(wire, attempt)] = event
            samples.append({"t_ms": event["t_ms"], "seq": wire, "cwnd": cwnd})
            if post_timeout and cwnd == 1:
                timeout_reset = True
            post_timeout = False
            if wire == expected_fast and wire in last_sent:
                if event["t_ms"] - last_sent[wire] < rto_ms and cwnd is not None and cwnd > 1:
                    fast = event
                expected_fast = None
            last_sent[wire] = event["t_ms"]
        elif event["ev"] == "TIMEOUT":
            post_timeout = True
            expected_fast = None
        elif is_packet(event, "RECV", 1):
            ack = event["ack"]
            if ack == last_ack:
                duplicates += 1
                if duplicates == 3:
                    expected_fast = ack + 1
            elif last_ack is None or ack > last_ack:
                last_ack = ack
                duplicates = 0
                expected_fast = None

    save_csv(run_dir / "cwnd.csv", ("t_ms", "seq", "cwnd"), samples)
    values = [sample["cwnd"] for sample in samples if sample["cwnd"] is not None]
    if not values or len(values) != len(samples):
        errors.append("cwnd is missing on data SEND records")
    elif values[0] != 1 or max(values) <= 1:
        errors.append("cwnd did not start at 1 and grow")
    if not timeout_reset:
        notes.append("No data timeout followed by cwnd=1 was observed")
    if fast is None:
        notes.append("No fast retransmit above cwnd=1 was observed")
    else:
        evidence.append(fast["line"])

    queue_drop_cwnd = None
    for direction, number, attempt, line in entries:
        if direction == "d" and "DROP queue full" in line:
            evidence.append(line)
            sent = send_by_attempt.get((number, attempt))
            if sent is not None:
                queue_drop_cwnd = sent.get("cwnd")
                evidence.append(sent["line"])
            break
    if queue_drop_cwnd is None:
        notes.append("No data queue overflow could be matched to a SEND and its cwnd")
    return errors, notes, evidence, {
        "first_queue_drop_cwnd": queue_drop_cwnd,
        "timeout_reset": timeout_reset,
        "fast_retransmit": fast is not None,
    }


def evaluate(case, run_dir, source_file, seed, rto_ms, execution):
    sender_exit, receiver_exit, duration, times, launch_error = execution
    sender = read_trace(run_dir / "sender.trace")
    receiver = read_trace(run_dir / "receiver.trace")
    path = run_dir / "channel.log"
    entries = list(channel_entries(path.read_text(encoding="utf-8"))) if path.is_file() else []
    delivered = [event for event in receiver if event["ev"] == "DELIVER"]
    sends = [event for event in sender if event["ev"] == "SEND"]
    data_sends = [event for event in sends if event.get("flags") == 0]
    timeouts = [event for event in sender if event["ev"] == "TIMEOUT"]
    acks = [event for event in sender if is_packet(event, "RECV", 1)]
    fin_index = next((index for index, event in enumerate(sender) if is_packet(event, "SEND", 2)), len(sender))
    data_acks = [event for event in sender[:fin_index] if is_packet(event, "RECV", 1)]
    errors = [launch_error] if launch_error else []
    notes = []
    evidence = []
    received_file = run_dir / "received.bin"
    same = received_file.is_file() and subprocess.run(
        ["cmp", "-s", str(source_file), str(received_file)], check=False,
    ).returncode == 0
    metrics = {
        "sender_exit": sender_exit, "receiver_exit": receiver_exit, "identical": same,
        "SEND": len(sends), "DATA_SEND": len(data_sends), "DELIVER": len(delivered),
        "TIMEOUT": len(timeouts), "elapsed_s": duration,
        "peak_outstanding": max((event["next"] - event["base"] for event in data_sends), default=0),
        "data_span_ms": data_acks[-1]["t_ms"] - data_sends[0]["t_ms"] if data_sends and data_acks else None,
        "receiver_linger_ms": times.get("receiver_linger_ms"),
        "sender_exit_after_kill_s": times.get("sender_exit_after_kill_s"),
    }

    if "kill-receiver" in case.checks:
        if "receiver_killed" not in times or sender_exit in (0, None) or sender_exit < 0:
            errors.append("Sender did not exit with its own non-zero status after the receiver was killed")
        return metrics, errors, notes, evidence
    if sender_exit != 0 or receiver_exit != 0 or not same:
        errors.append("Expected two zero exit codes and files matching byte for byte")
        return metrics, errors, notes, evidence

    expected_lengths = [min(case.mss, case.size - offset)
                        for offset in range(0, case.size, case.mss)]
    if [event.get("len") for event in delivered] != expected_lengths:
        errors.append("DELIVER lengths are not the expected sequence of payload chunk sizes")
    if [event.get("seq") for event in delivered] != list(range(case.segments)):
        errors.append("DELIVER sequence numbers are not unique, in-order logical indices")
    if any(event.get("seed") != seed for event in sender + receiver):
        errors.append("A trace entry uses a different SEED than segment.py")

    if "window" in case.checks:
        invalid = [event for event in data_sends if event["next"] - event["base"] > event["win"]]
        if invalid:
            errors.append(f"Sender exceeded the recorded window: {invalid[0]['line']}")
        if case.size and not data_sends:
            errors.append("Sender trace has no data SEND records")
        if case.task == "2" and case.window > 1 and metrics["peak_outstanding"] <= 1:
            errors.append("The multi-segment GBN window was never used")

    if "retransmit" in case.checks:
        count, issues, excerpt = retransmissions(sender, case, rto_ms)
        if count == 0:
            notes.append("No data timeout was observed in this trial")
        errors.extend(issues)
        evidence.extend(excerpt)

    if "lost-data" in case.checks or "lost-ack" in case.checks:
        direction = "d" if "lost-data" in case.checks else "a"
        losses = [line for side, seq, attempt, line in entries
                  if side == direction and seq == case.target and attempt == 0 and "DROP policy" in line]
        if not losses or not any(event["seq"] == case.target for event in timeouts):
            errors.append(f"Did not observe the planned loss and timeout for {case.target}")
        if "lost-ack" in case.checks:
            excerpt, issues = reacknowledgements(receiver, case, {"window", "dup"})
            if not excerpt:
                errors.append("The lost ACK did not generate evidence of a repeated ACK")
            evidence.extend(excerpt[:2])
            errors.extend(issues)
        evidence.extend(losses)

    if "corrupt" in case.checks:
        data_hits = [line for side, _, _, line in entries
                     if side == "d" and "CORRUPT" in line.split()]
        logged = [event["line"] for event in receiver if event["ev"] == "CORRUPT"]
        metrics["channel_data_CORRUPT"] = len(data_hits)
        metrics["receiver_CORRUPT"] = len(logged)
        if not data_hits or len(data_hits) != len(logged):
            errors.append("Injected forward-path corruption and receiver CORRUPT counts do not match")
        evidence.extend([*data_hits[:3], *logged[:3]])

    if "duplicate" in case.checks:
        duplicates = [line for side, _, _, line in entries if side == "d" and "DUP" in line.split()]
        metrics["channel_data_DUP"] = len(duplicates)
        if not duplicates:
            notes.append("No forward-path duplication was observed in this trial")
        evidence.extend(duplicates[:3])

    if "out-of-order" in case.checks or "sr-reack" in case.checks:
        reasons = {"dup"} if case.protocol == "sr" else {"window"}
        excerpt, issues = reacknowledgements(receiver, case, reasons)
        if not excerpt:
            notes.append("No qualifying out-of-order or repeat-ACK evidence was observed")
        evidence.extend(excerpt[:6])
        errors.extend(issues)

    if "sr-out-of-order" in case.checks:
        network = [event for event in receiver if event["ev"] in {"RECV", "SEND", "DROP", "CORRUPT"}]
        found = False
        for index, event in enumerate(network[:-1]):
            if is_packet(event, "RECV", 0) and 0 < (event["seq"] - event["base"]) % case.space < case.window:
                reply = network[index + 1]
                if is_packet(reply, "SEND", 1) and reply["ack"] == event["seq"]:
                    evidence.extend((event["line"], reply["line"]))
                    found = True
                    break
        if not found:
            notes.append("No individually acknowledged out-of-order segment was observed")

    if "flow" in case.checks:
        issues, excerpt = flow_control(sender, receiver)
        errors.extend(issues)
        evidence.extend(excerpt)

    if "teardown" in case.checks:
        issues, excerpt = check_teardown(sender, receiver, case, entries, times)
        errors.extend(issues)
        evidence.extend(excerpt)

    if "wrap" in case.checks:
        if (not data_sends or any(not 0 <= event["seq"] < case.space for event in data_sends)
                or any(not 0 <= event["ack"] < case.space for event in acks)
                or max(event["next"] for event in data_sends) <= case.space):
            errors.append("Trace does not show bounded wire values and advancing logical indices across a wrap")
        else:
            evidence.extend(event["line"] for event in data_sends
                            if case.space - 1 <= event["next"] <= case.space + 2)
        if delivered:
            evidence.extend(event["line"] for event in delivered[-4:])

    if "bonus" in case.checks:
        issues, observations, excerpt, bonus_metrics = check_bonus(sender, entries, run_dir, rto_ms)
        errors.extend(issues)
        notes.extend(observations)
        evidence.extend(excerpt)
        metrics.update(bonus_metrics)

    return metrics, errors, notes, evidence


def plan_fixture(decide, seed, profile, predicate, *, start=0):
    for sequence in range(start, 256):
        d0 = decide(seed, profile, "d", sequence, 0)
        d1 = decide(seed, profile, "d", sequence, 1)
        a0 = decide(seed, profile, "a", sequence, 0)
        a1 = decide(seed, profile, "a", sequence, 1)
        if predicate(d0, d1, a0, a1):
            return sequence
    raise ValueError(f"No suitable deterministic {profile} fixture found for SEED={seed}")


def build_cases(task, repeats, decide, seed, report_bytes):
    cases = []
    if task in ("smoke", "all"):
        cases.append(Case("one-clean", "smoke", "clean", 375, window=1, checks=("window",)))
    active = {"1", "2", "3", "4", "5", "report"} if task == "all" else {task}

    def usable(packet):
        return not (packet["loss"] or packet["corrupt"] or packet["dup"])

    if "1" in active:
        lost_data = plan_fixture(decide, seed, "loss", lambda d0, d1, a0, a1: d0["loss"])
        lost_ack = plan_fixture(decide, seed, "loss", lambda d0, d1, a0, a1: a0["loss"])
        corrupt = plan_fixture(decide, seed, "corrupt",
                               lambda d0, d1, a0, a1: d0["corrupt"] and not d0["loss"])
        duplicate = plan_fixture(decide, seed, "dup",
                                 lambda d0, d1, a0, a1: d0["dup"] and not d0["loss"])
        cases.extend([
            Case("empty", "1", "clean", 0, window=1),
            Case("short-tail", "1", "clean", 2050, window=1, checks=("window",)),
            Case("lost-data", "1", "loss", max(2000, (lost_data + 1) * 100), window=1,
                 checks=("window", "lost-data", "retransmit"), target=lost_data),
            Case("lost-ack", "1", "loss", max(2000, (lost_ack + 1) * 100), window=1,
                 checks=("window", "lost-ack", "retransmit"), target=lost_ack),
            Case("corrupt-data", "1", "corrupt", max(2650, (corrupt + 1) * 100), window=1,
                 checks=("window", "corrupt")),
            Case("duplicate-data", "1", "dup", max(2050, (duplicate + 1) * 100), window=1,
                 checks=("window", "duplicate")),
            Case("mss40", "1", "clean", 105, window=1, mss=40, checks=("window",)),
        ])
        cases.extend(Case(f"hostile-{n:02}", "1", "hostile", 2000, window=1,
                          checks=("window",)) for n in range(1, repeats + 1))

    if "2" in active:
        for window in (1, 4, 8):
            cases.append(Case(f"clean-w{window}", "2", "clean", 20_000, window=window,
                              checks=("window",)))
        cases.append(Case("loss-w4", "2", "loss", 20_000, checks=("window", "retransmit")))
        cases.append(Case("reorder-w4", "2", "reorder", 20_000,
                          checks=("window", "out-of-order", "retransmit")))

    if "3" in active:
        cases.extend([
            Case("slow200", "3", "loss", 12_000, slow=200, timeout=120, checks=("flow",)),
            Case("slow200-buffer1", "3", "loss", 3000, rcv_buf=1, slow=200, timeout=120,
                 checks=("flow",)),
        ])

    if "4" in active:
        lost_fin = plan_fixture(
            decide, seed, "hostile",
            lambda d0, d1, a0, a1: d0["loss"] and usable(d1) and usable(a0),
            start=1,
        )
        lost_finack = plan_fixture(
            decide, seed, "hostile",
            lambda d0, d1, a0, a1: usable(d0) and a0["loss"] and usable(d1) and usable(a1),
            start=1,
        )
        cases.extend([
            Case("normal-fin", "4", "clean", 1100, checks=("teardown",)),
            Case("lost-fin", "4", "hostile", lost_fin * 100, checks=("teardown", "lost-fin")),
            Case("lost-finack", "4", "hostile", lost_finack * 100, checks=("teardown", "lost-finack")),
            Case("receiver-terminated", "4", "clean", 100_000, timeout=20, checks=("kill-receiver",)),
        ])
        cases.extend(Case(f"{profile}-{n:02}", "4", profile, 2000, checks=("teardown",))
                     for profile in PROFILES for n in range(1, repeats + 1))

    if "5" in active:
        cases.extend([
            Case("sr-loss", "5", "loss", 20_000, protocol="sr", checks=("retransmit",)),
            Case("sr-dup", "5", "dup", 12_000, protocol="sr", checks=("sr-reack", "duplicate", "retransmit")),
            Case("sr-reorder", "5", "reorder", 12_000, protocol="sr",
                 checks=("sr-out-of-order", "retransmit")),
            Case("sr-wrap-bits3", "5", "loss", 20_000, bits=3, protocol="sr",
                 timeout=120, checks=("wrap", "retransmit")),
            Case("gbn-wrap-w5-bits3", "5", "clean", 2050, window=5, bits=3, checks=("wrap", "window")),
            Case("hardest-sr-100kib", "5", "hostile", 102_400, bits=4, protocol="sr",
                 timeout=240, checks=("wrap", "retransmit")),
        ])

    if "report" in active:
        for profile in ("clean", "loss", "hostile"):
            for name, protocol, window in (("W1", "gbn", 1), ("GBN", "gbn", 4), ("SR", "sr", 4)):
                cases.append(Case(f"{profile}-{name}", "report", profile, report_bytes,
                                  window=window, protocol=protocol, timeout=240,
                                  checks=() if profile == "clean" else ("retransmit",)))

    if task == "bonus":
        for profile in ("clean", "loss", "hostile"):
            cases.append(Case(f"cwnd-{profile}", "bonus", profile, 40_000, window=64, rcv_buf=64,
                              timeout=180, checks=("bonus",)))
    return cases


TASK1_UNIT = """
from segment import FLAG_ACK, FLAG_FIN, HEADER_LEN, RDTSegment, RdtBuffer

assert HEADER_LEN == 16
data = RDTSegment(seqNum=7, payload=b"abc").pack()
assert len(data) == 19
assert data.hex() == "000000070000000000003b9300000003616263"
assert RDTSegment.validate(data) is None
assert RDTSegment.unpack(data).seqNum == 7
assert RDTSegment.unpack(data).payload == b"abc"
for flags in (FLAG_ACK, FLAG_FIN, FLAG_ACK | FLAG_FIN):
    assert RDTSegment.validate(RDTSegment(flags=flags).pack()) is None
damaged = bytearray(data)
damaged[-1] ^= 1
assert RDTSegment.validate(bytes(damaged)) == "checksum"
assert RDTSegment.validate(RDTSegment(flags=4, payload=b"abc").pack()) == "flags"
assert RDTSegment.validate(RDTSegment(length=2, payload=b"abc").pack()) == "length"
assert RDTSegment.validate(bytes.fromhex("ffff")) == "length"
buffer = RdtBuffer(2)
first, second = RDTSegment(seqNum=0), RDTSegment(seqNum=1)
assert buffer.putSeqNum(second, 1)
assert not buffer.putSeqNum(second, 1)
assert not buffer.putSeqNum(first, 2)
assert buffer.putSeqNum(first, 0)
assert [buffer.getNext(timeout=1).seqNum for _ in range(2)] == [0, 1]
assert buffer.putNext(first, timeout=1)
assert buffer.markAcked(2) and buffer.outstanding() == 0
assert not buffer.markAcked(2)

sender_buffer = RdtBuffer(2)
assert sender_buffer.putNext(RDTSegment(seqNum=0), timeout=1)
assert sender_buffer.putNext(RDTSegment(seqNum=1), timeout=1)
assert sender_buffer.markAcked(1) and sender_buffer.base == 0
assert sender_buffer.markAcked(0) and sender_buffer.base == 2
assert sender_buffer.outstanding() == 0
buffer.close()
assert buffer.getNext(timeout=1) is None
print("Header, checksum, packet validation, putSeqNum, getNext, and markAcked passed")
"""

TASK5_UNIT = """
from segment import inWindow, windowLimit, checkWindow

assert inWindow(7, 6, 4)
assert inWindow(1, 6, 4)
assert not inWindow(5, 6, 4)
assert windowLimit("gbn") == 7
assert windowLimit("sr") == 4
assert checkWindow("gbn") == 5
try:
    checkWindow("sr")
except SystemExit as error:
    assert "window" in str(error).lower()
else:
    raise AssertionError("An SR window of five should be rejected for SEQ_BITS=3")
print("Modular window membership and protocol limits passed")
"""


def run_command(project, run_dir, tag, command, timeout=20):
    with (run_dir / f"{tag}.log").open("wb") as output:
        try:
            return subprocess.run(
                [sys.executable, "-B", *command], cwd=project,
                stdout=output, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                check=False, timeout=timeout,
            ).returncode
        except subprocess.TimeoutExpired:
            output.write(f"\nHarness timeout after {timeout:g} seconds\n".encode())
            return None


def run_unit_tests(task, original, scratch, output):
    rows = []
    if task in ("1", "all"):
        run_dir = output / "task1-unit"
        run_dir.mkdir()
        project = scratch / "unit1"
        copy_project(original, project, {})
        code = run_command(project, run_dir, "checks", ["-c", TASK1_UNIT])
        rows.append(dict(task="1", case="unit", result="PASS" if code == 0 else "FAIL",
                         traces=str(run_dir), errors="" if code == 0 else "See checks.log"))
    if task in ("5", "all"):
        run_dir = output / "task5-unit"
        run_dir.mkdir()
        project = scratch / "unit5"
        copy_project(original, project, {"WINDOW": 5, "SEQ_BITS": 3})
        code = run_command(project, run_dir, "checks", ["-c", TASK5_UNIT])
        errors = [] if code == 0 else ["Window helper assertions failed"]
        input_file = run_dir / "source.bin"
        input_file.write_bytes(b"")
        for program, flag, path in (
            ("rdtSender.py", "--in", input_file),
            ("rdtReceiver.py", "--out", run_dir / "received.bin"),
        ):
            tag = Path(program).stem
            code = run_command(
                project, run_dir, tag,
                [program, "--channel", "9", flag, str(path), "--protocol", "sr"], timeout=8,
            )
            text = (run_dir / f"{tag}.log").read_text(encoding="utf-8", errors="replace").lower()
            if code in (0, None) or "window" not in text or "notimplementederror" in text:
                errors.append(f"{program} did not reject the unsafe SR window explicitly")
        rows.append(dict(task="5", case="window-limits", result="FAIL" if errors else "PASS",
                         traces=str(run_dir), errors=" | ".join(errors)))
    return rows


def check_archive(path):
    required = {
        "Rdt/segment.py", "Rdt/rdtSender.py", "Rdt/rdtReceiver.py", "Rdt/readme.pdf",
    }
    with zipfile.ZipFile(path) as archive:
        entries = archive.infolist()
        names = [entry.filename for entry in entries if not entry.is_dir()]
        missing = sorted(required - set(names))
        extra = sorted(set(names) - required | {entry.filename for entry in entries
                                                if entry.is_dir() and entry.filename != "Rdt/"})
        bad_checksum = archive.testzip()
    if missing:
        print("Missing:", ", ".join(missing))
    if extra:
        print("Unexpected:", ", ".join(extra))
    if len(names) != len(set(names)):
        print("Duplicate file entries")
    if bad_checksum:
        print("Bad ZIP member:", bad_checksum)
    ok = not (missing or extra or bad_checksum or len(names) != len(set(names)))
    print("Archive PASS" if ok else "Archive FAIL")
    return 0 if ok else 1


SUMMARY_FIELDS = (
    "task", "case", "profile", "protocol", "seed", "bytes", "window", "mss", "rcv_buf",
    "seq_bits", "slow_ms", "result", "sender_exit", "receiver_exit", "identical", "SEND",
    "DATA_SEND", "DELIVER", "TIMEOUT", "elapsed_s", "peak_outstanding", "data_span_ms", "receiver_linger_ms",
    "sender_exit_after_kill_s", "channel_data_CORRUPT", "receiver_CORRUPT", "channel_data_DUP",
    "first_queue_drop_cwnd", "timeout_reset", "fast_retransmit", "traces", "errors", "notes",
)


def run_case(case, source_dir, scratch, output, seed, rto_ms, timeout_override):
    if timeout_override is not None:
        case = replace(case, timeout=timeout_override)

    tag = f"task{case.task}-{case.name}"
    run_dir = output / tag
    run_dir.mkdir()
    source_file = run_dir / "source.bin"
    # Identical sizes produce identical source bytes across windows and protocols.
    source_file.write_bytes(random.Random(371).randbytes(case.size))

    with TemporaryDirectory(dir=scratch, prefix="trial-") as scratch_case:
        project = Path(scratch_case) / "Rdt"
        copy_project(source_dir, project, case.overrides())
        execution = execute_trial(case, project, run_dir, source_file)

    metrics, errors, notes, evidence = evaluate(case, run_dir, source_file, seed, rto_ms, execution)
    if evidence:
        (run_dir / "evidence.txt").write_text("\n".join(evidence) + "\n", encoding="utf-8")
    result = "FAIL" if errors else "INCONCLUSIVE" if notes and case.task != "bonus" else "PASS"
    return {
        "task": case.task, "case": case.name, "profile": case.profile, "protocol": case.protocol,
        "seed": seed, "bytes": case.size, "window": case.window, "mss": case.mss,
        "rcv_buf": case.rcv_buf, "seq_bits": case.bits, "slow_ms": case.slow,
        "result": result, **metrics, "traces": str(run_dir),
        "errors": " | ".join(errors), "notes": " | ".join(notes),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rdt-dir", type=Path, default=Path.cwd(), help="Path to Rdt or the repository root")
    parser.add_argument("--task", default="smoke",
                        choices=("smoke", "1", "2", "3", "4", "5", "report", "bonus", "setup", "all"))
    parser.add_argument("--output", type=Path, help="Empty output directory; a new temporary folder by default")
    parser.add_argument("--repeats", type=int, default=10, help="Hostile and teardown repetitions (default: 10)")
    parser.add_argument("--timeout", type=float, help="Override the per-trial endpoint timeout in seconds")
    parser.add_argument("--case", action="append", help="Run only this named trial; may be repeated")
    parser.add_argument("--list", action="store_true", help="Print trial names and configurations without running")
    parser.add_argument("--report-bytes", type=int, default=20_000)
    parser.add_argument("--archive", type=Path, help="Check the four submission files in a ZIP, then exit")
    args = parser.parse_args()

    if args.archive is not None:
        return check_archive(args.archive)
    if args.repeats < 1 or args.report_bytes < 1 or (args.timeout is not None and args.timeout <= 0):
        parser.error("Repetitions, report size, and any timeout must be positive")

    source = args.rdt_dir.resolve()
    if not (source / "channel.py").is_file():
        source /= "Rdt"
    missing = [name for name in FILES if not (source / name).is_file()]
    if missing:
        parser.error(f"Missing RDT files in {source}: {', '.join(missing)}")

    seed = literal_setting(source / "segment.py", "SEED")
    if type(seed) is not int or seed <= 0:
        parser.error("Set SEED to the positive Canvas group number before testing")
    rto_ms = float(literal_setting(source / "config.py", "RTO_INIT")) * 1000
    decide = runpy.run_path(str(source / "channel.py"), run_name="rdt_test_channel")["decide"]
    cases = build_cases(args.task, args.repeats, decide, seed, args.report_bytes)
    if args.case:
        unknown = set(args.case) - {case.name for case in cases}
        if unknown:
            parser.error(f"Unknown case name(s) for this task: {', '.join(sorted(unknown))}")
        cases = [case for case in cases if case.name in args.case]
    if args.list:
        for case in cases:
            print(f"Task {case.task:<6} {case.name:<24} {case.profile:<8} "
                  f"{case.protocol:<3} bytes={case.size:<6} W={case.window} MSS={case.mss} SEQ_BITS={case.bits}")
        return 0

    if args.output is None:
        output = Path(mkdtemp(prefix="rdt-suite-results-")).resolve()
    else:
        output = args.output.resolve()
        output.mkdir(parents=True, exist_ok=True)
        if any(output.iterdir()):
            parser.error(f"Select an empty output directory: {output}")
    print(f"Project: {source}\nSEED: {seed}\nResults: {output}", flush=True)
    counts = {"PASS": 0, "FAIL": 0, "INCONCLUSIVE": 0}

    with TemporaryDirectory(prefix="rdt-suite-code-") as folder:
        scratch = Path(folder)
        snapshot = scratch / "project"
        copy_project(source, snapshot, {})

        if args.task == "setup":
            shutil.copyfile(source / "checkSetup.py", snapshot / "checkSetup.py")
            if (source / "readme.pdf").is_file():
                shutil.copyfile(source / "readme.pdf", snapshot / "readme.pdf")
            code = run_command(snapshot, output, "checkSetup", ["checkSetup.py"], timeout=120)
            print((output / "checkSetup.log").read_text(encoding="utf-8", errors="replace"))
            return 0 if code == 0 else 1

        with (output / "summary.csv").open("w", encoding="utf-8", newline="") as report:
            writer = csv.DictWriter(report, fieldnames=SUMMARY_FIELDS)
            writer.writeheader()

            def record(row):
                writer.writerow(row)
                report.flush()
                counts[row["result"]] += 1
                print(
                    f"{row['result']:12} Task {row['task']} {row['case']}"
                    f"  {row.get('errors') or row.get('notes') or ''}",
                    flush=True,
                )

            if not args.case:
                for row in run_unit_tests(args.task, snapshot, scratch, output):
                    record(row)

            batch = []
            for case in cases:
                row = run_case(case, snapshot, scratch, output, seed, rto_ms, args.timeout)
                record(row)
                batch.append(row)

            if args.task == "bonus":
                observations = [
                    ("queue overflow with matching cwnd", any(row.get("first_queue_drop_cwnd") is not None for row in batch)),
                    ("timeout reset to cwnd=1", any(row.get("timeout_reset") for row in batch)),
                    ("fast retransmit with cwnd>1", any(row.get("fast_retransmit") for row in batch)),
                ]
                missing_evidence = [name for name, seen in observations if not seen]
                record(dict(task="bonus", case="combined-evidence",
                            result="INCONCLUSIVE" if missing_evidence else "PASS",
                            notes="Still to observe: " + ", ".join(missing_evidence) if missing_evidence else "",
                            traces=str(output)))

    print(f"PASS: {counts['PASS']} | FAIL: {counts['FAIL']} | INCONCLUSIVE: {counts['INCONCLUSIVE']}")
    print(f"Summary: {output / 'summary.csv'}")
    return 1 if counts["FAIL"] else 2 if counts["INCONCLUSIVE"] else 0


if __name__ == "__main__":
    sys.exit(main())
