#!/usr/bin/env python3
"""Acceptance harness for the Blood package `supervise`. See README.md. Run through run.sh."""
import argparse, hashlib, json, os, random, re, shlex, shutil, signal, subprocess, sys, tempfile, threading, time
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.realpath(__file__))
BLOOD = os.path.abspath(os.environ.get("BLOOD") or shutil.which("blood") or os.path.expanduser("~/.blood/bin/blood"))
SEED = 20261229
# Kept from the caller: which compiler, C compiler and std to use, and whether Blood may use the network.
KEEP = re.compile(r"BLOOD_(CC|STD_STORE|OFFLINE|TOOLCHAIN\w*)$")
FLOOR = {"exit-exact": 40, "output-exact": 30, "timeout-polite": 15, "timeout-kill": 15, "family-dead": 20,
         "errors": 6, "install-from-tag": 10}
MS = 1_000_000
MARGIN = int(os.environ.get("SUPERVISE_ACCEPTANCE_MARGIN_MS") or 500) * MS
MAX_ODD = 2            # cases in one check that may be late once and then on time twice
SLOP = 5 * MS          # allowed disagreement between the clocks of two processes
ALLOWED_NEEDS = {"std.sys.Process", "std.sys.Fs", "std.sys.Clock"}
TERM, KILL = int(signal.SIGTERM), int(signal.SIGKILL)
NOT_STDIN = b"this is the caller's stdin, not the child's\n"

def clean_environment(work):
    """Drops inherited settings that would move Blood's store or package cache, or point Git at another repo."""
    for name in list(os.environ):
        if (name.startswith("BLOOD") and not KEEP.match(name)) or name == "CDPATH" or (
                name.startswith("GIT_") and not name.startswith(("GIT_CONFIG_GLOBAL", "GIT_SSH", "GIT_ASKPASS"))):
            del os.environ[name]
    os.environ["XDG_CACHE_HOME"] = os.path.join(work, "cache")
    os.environ["SUPERVISE_GATE_MARK"] = "inherited"

def run(cmd, cwd, timeout=300):
    try:
        r = subprocess.run(cmd, cwd=cwd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=timeout)
    except subprocess.TimeoutExpired:
        return 124, f"timed out after {timeout}s"
    return r.returncode, r.stdout.decode(errors="replace").strip()

def write(path, data):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f:
        f.write(data if isinstance(data, bytes) else data.encode())

def read(path):
    with open(path, "rb") as f:
        return f.read()

# ---- processes ------------------------------------------------------------------------------------

def process_table():
    """pid -> (parent, group, state, command) for every process on the machine that is not a zombie."""
    out = subprocess.run(["/bin/ps", "-axo", "pid=,ppid=,pgid=,stat=,command="], capture_output=True, check=True, timeout=30).stdout
    table = {}
    for line in out.decode(errors="replace").splitlines():
        parts = line.split(None, 4)
        if len(parts) >= 4 and not parts[3].startswith("Z"):
            table[int(parts[0])] = (int(parts[1]), int(parts[2]), parts[3], parts[4] if len(parts) > 4 else "")
    if os.getpid() not in table:
        sys.exit("harness bug: ps does not show this process")
    return table

def signal_pid(pid):
    try:
        os.kill(pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        pass

class Children:
    """Everything the gate started. Signals go only to pids recorded here, and only while the table still shows our program."""
    def __init__(self, tmp):
        self.tmp, self.drivers, self.lock = tmp, set(), threading.Lock()

    def stop_driver(self, proc):
        """Kills a driver that is still running, and the children it had started."""
        kids = [pid for pid, row in process_table().items() if row[0] == proc.pid]
        proc.kill()
        proc.wait()
        for pid in kids:
            signal_pid(pid)

    def sweep(self):
        """Kills every fixture process that a broken library left behind."""
        with self.lock:
            for proc in list(self.drivers):
                if proc.poll() is None:
                    self.stop_driver(proc)
        for root, _, files in os.walk(f"{self.tmp}/cases"):
            if "events" in files:
                write(f"{root}/events.stop", "")   # ends a fixture that never stops forking
        for _ in range(5):   # a killed tree cannot fork again, but one still starting can
            pids = {e[1] for root, _, files in os.walk(f"{self.tmp}/cases") if "events" in files for e in read_events(f"{root}/events")}
            alive = [pid for pid, row in process_table().items() if pid in pids and row[3].startswith(self.tmp)]
            if not alive:
                return
            for pid in alive:
                signal_pid(pid)
            time.sleep(0.05)

def read_events(path):
    """(event, pid, group, time) for each line a fixture process wrote."""
    if not os.path.exists(path):
        return []
    out = []
    for line in read(path).decode(errors="replace").split("\n")[:-1]:
        name, pid, group, at = line.rsplit(" ", 3)
        out.append((name, int(pid), int(group), int(at)))
    return out

# ---- one case -------------------------------------------------------------------------------------

class Case:
    """One call of `supervise.run`. `ops` is a script for child.c; `program` runs something else instead.
    `log`: "new" (no such file yet), "old" (a longer file is there), "pipe" (a named
    pipe that no one reads for a while), None (no log option) or a path."""
    def __init__(self, name, judge, ops=None, program=None, timeout=None, grace=None, log="new", tail=None, cwd=None,
                 env=None, limit=6000, family=False):
        self.name, self.judge, self.ops, self.program = name, judge, ops, program
        self.timeout, self.grace, self.log, self.tail, self.cwd, self.env = timeout, grace, log, tail, cwd, env
        self.family, self.busy = family, bool(ops) and any(op.startswith("hop:") for op in ops)
        self.limit = limit + (timeout or 0) + (grace if grace is not None else 0)

    def describe(self):
        opts = [f"timeout {'none' if self.timeout is None else f'{self.timeout} ms'}", f"grace {'default' if self.grace is None else f'{self.grace} ms'}"]
        opts += [f"tail_bytes {self.tail}"] if self.tail is not None else []
        opts += [f"log {self.log}"]
        return f"{', '.join(opts)}; child: {shlex.join(self.program or self.ops)[:300]}"

class GiveUp(Exception):
    """The rest of a case cannot be judged. The reason is already in `wrong`."""

class Run:
    """What one case did. Times are nanoseconds; messages give them in ms from the moment `run` was called."""
    def __init__(self, case, home):
        self.case, self.home, self.wrong, self.late = case, home, [], []
        self.report, self.events, self.log = None, [], None
        self.reader_at, self.log_was_open = None, False
        self.slow = 0   # how many of `wrong` a machine that stalled could explain

    def bad(self, text):
        self.wrong.append(text)

    def bad_time(self, text):
        self.bad(text)
        self.slow += 1

    def stop(self, text):
        self.bad(text)
        raise GiveUp

    def at(self, t):
        return f"{(t - self.called) / MS:.0f} ms"

    @property
    def called(self): return int(self.report["called"])
    @property
    def returned(self): return int(self.report["returned"])
    @property
    def tail(self): return bytes.fromhex(self.report["tail"])

    def outcome(self, kind, exit, killed=None):
        want = f"{kind} {{ exit: {exit}{'' if killed is None else f', killed: {killed}'} }}"
        r = self.report
        got = f"{r['outcome']} {r['error']}" if r["outcome"] == "IoError" else (
            f"{r['outcome']} {{ exit: {r['exit']}{', killed: ' + r['killed'] if 'killed' in r else ''} }}")
        if got != want:
            self.bad(f"outcome: expected {want}, got {got}")
        if r["outcome"] == "IoError":
            raise GiveUp

    def times(self, name, pid=None):
        return [t for n, p, _, t in self.events if n == name and pid in (None, p)]

    def leader(self):
        if not self.events:
            self.stop("the child left no record: it never started")
        return self.events[0][1]

    def event(self, name, pid=None, last=False):
        """When the leader (or `pid`) recorded `name`."""
        pid = pid or self.leader()
        found = self.times(name, pid)
        if not found:
            what = f"never got signal {name[3:]}" if name.startswith("sig") else f"never reached '{name}'"
            self.stop(f"the {'leader' if pid == self.leader() else f'process {pid}'} {what}; it recorded {[e[0] for e in self.events if e[1] == pid and e[0] != 'beat']}")
        return found[-1 if last else 0]

    def not_before(self, what, t, bound, why):
        if t < bound - SLOP:
            self.bad(f"{what} too early: at {self.at(t)}, expected no earlier than {self.at(bound)} ({why})")

    def by(self, what, t, due, why):
        """`t` may be up to MARGIN after `due`."""
        self.late.append(((t - due) / MS, what))
        if t > due + MARGIN:
            self.bad_time(f"{what} too late: at {self.at(t)}, expected within {MARGIN // MS} ms of {self.at(due)} ({why})")

    def elapsed(self):
        """`elapsed` runs from the child's start to just before the return."""
        got, whole, least = int(self.report["elapsed"]), self.returned - self.called, self.returned - self.event("start") - MARGIN
        if not least <= got <= whole + SLOP:
            self.bad(f"elapsed: got {got / MS:.0f} ms; the whole call took {whole / MS:.0f} ms and the child started {self.at(self.event('start'))} into it")

    def stream(self, want):
        """The log, the count and the tail against the bytes the child wrote."""
        if self.case.log is not None:
            if self.log is None:
                self.bad("log: the file does not exist")
            elif self.log != want:
                self.bad(f"log: {difference(want, self.log)}")
        if int(self.report["bytes"]) != len(want):
            self.bad(f"bytes: expected {len(want)}, got {self.report['bytes']}")
        size = min(65536 if self.case.tail is None else self.case.tail, len(want))
        if self.tail != want[len(want) - size:]:
            self.bad(f"tail (tail_bytes {'default' if self.case.tail is None else self.case.tail}): {difference(want[len(want) - size:], self.tail)}")

def brief(b):
    return repr(b if len(b) <= 40 else b[:24] + b"..." + b[-12:])

def difference(want, got):
    same = next((i for i, (a, b) in enumerate(zip(want, got)) if a != b), min(len(want), len(got)))
    if len(want) <= 200 and len(got) <= 200:
        return f"expected {brief(want)}, got {brief(got)}"
    hint = "the end is missing" if same == len(got) else "there is more after the expected end" if same == len(want) else (
        "it is the end of the expected bytes" if want.endswith(got) else f"first difference at byte {same}")
    return (f"expected {len(want)} bytes (sha256 {hashlib.sha256(want).hexdigest()[:12]}), got {len(got)} "
            f"(sha256 {hashlib.sha256(got).hexdigest()[:12]}); {hint}")

class Gate:
    def __init__(self, tmp, starve):
        self.tmp, self.starve, self.children, self.serial = tmp, starve, Children(tmp), 0
        self.child, self.watchers = f"{tmp}/child", []

    def watch_machine(self):
        """Independent evidence of a machine too busy to time anything: processes that note when they are held up themselves."""
        self.watchers = [subprocess.Popen([self.child, f"{self.tmp}/stalls-{i}", "watch"], stdin=subprocess.DEVNULL) for i in range(3)]

    def stop_watching(self):
        for proc in self.watchers:
            proc.kill()
            proc.wait()

    def stall(self, since, until):
        """The longest time in ms that a watcher was held up during this span."""
        found = [(int(name[6:]), at) for i in range(len(self.watchers)) for name, _, _, at in read_events(f"{self.tmp}/stalls-{i}") if name.startswith("stall=")]
        return max((ms for ms, at in found if at > since and at - ms * MS < until), default=0)

    def settle(self, exe, case, home):
        """Runs a case. A wrong result stands. A result that is only late may be the machine's doing, so it runs again:
        - if the watchers saw the machine stall meanwhile, that run says nothing and does not count;
        - otherwise it counts as odd. The case then needs two runs on time, and a second odd one fails it.
        A library that is really late is late every time. One that is late now and then runs into MAX_ODD."""
        odd, clean, again = [], 0, 0
        for attempt in range(1, 7):
            began = time.time_ns()
            r = self.perform(exe, case, f"{home}-{attempt}")
            if r.wrong and r.slow == len(r.wrong):
                time.sleep(0.05)   # let the watchers write down what they saw
                held = self.stall(began, time.time_ns())
                if held:
                    again += 1
                    r.wrong.append(f"(run {attempt}; the machine itself stalled for {held} ms during it)")
                elif odd:
                    break
                else:
                    odd = r.wrong
            elif r.wrong or not odd:
                break
            else:
                clean += 1
                if clean == 2:
                    break
        r.stalled, r.odd = again, odd
        return r

    def perform(self, exe, case, home):
        """Runs one case and judges it. The result has `report` only if the driver finished and said `done`."""
        r = Run(case, home)
        os.makedirs(f"{home}/cwd")
        events, log = f"{home}/events", case.log
        if log in ("new", "old", "pipe"):
            log = f"{home}/log"
        if case.log == "old":
            write(log, b"old log line\n" * 20000)
        if case.log == "pipe":
            os.mkfifo(log)
        cmd = [exe, "run"]
        for flag, value in (("--timeout-ms", case.timeout), ("--grace-ms", case.grace), ("--log", log), ("--tail", case.tail), ("--cwd", case.cwd)):
            cmd += [flag, str(value)] if value is not None else []
        if case.env is not None:
            cmd += ["--no-env"] + [a for kv in case.env for a in ("--env", kv)]
        cmd += ["--"] + (case.program or [self.child, events, *case.ops])
        # The driver's own stdin is an open pipe with a line in it. A child that inherits it reads "data", not end-of-file.
        inlet, feed = os.pipe()
        os.write(feed, NOT_STDIN)
        out, code = f"{home}/report", None
        with open(out, "wb") as f, open(f"{home}/stderr", "wb") as err:
            with self.children.lock:
                proc = subprocess.Popen(cmd, cwd=f"{home}/cwd", stdin=inlet, stdout=f, stderr=err)
                self.children.drivers.add(proc)
            reader = self.read_late(r, proc, log, events) if case.log == "pipe" else None
            try:
                code = proc.wait(case.limit / 1000)
            except subprocess.TimeoutExpired:
                self.children.stop_driver(proc)
            self.children.drivers.discard(proc)
        for fd in (inlet, feed, reader):
            if fd is not None:
                os.close(fd)
        lines = read(out).decode(errors="replace").split("\n")
        note = " ".join(read(f"{home}/stderr").decode(errors="replace").split())[:300]
        if code is None:
            r.bad(f"`run` had not returned after {case.limit} ms, so the gate killed it")
        elif code != 0 or lines[-2:] != ["done", ""]:
            r.bad(f"the program calling `run` stopped with status {code} and no report: {note}")
        if r.wrong:
            return r
        r.report = dict(l.split("=", 1) for l in lines[:-2])
        r.log = read(log) if log and os.path.isfile(log) else None
        r.events = read_events(events)
        try:
            if case.family:
                self.judge_family(r, events)
            case.judge(r)
        except GiveUp:
            pass
        finally:
            write(f"{events}.stop", "")
        return r

    def read_late(self, r, proc, log, events):
        """Opening a pipe for writing waits for a reader. So give `run` 600 ms alone with it: a child that starts in
        that time started before the log was open. Returns the reading end."""
        end = time.monotonic() + 0.6
        while time.monotonic() < end and not os.path.exists(events) and proc.poll() is None:
            time.sleep(0.01)
        if os.path.exists(events):   # some ways to open a pipe do not wait; then the child may well be running
            try:
                proc.wait(0.3)
                r.log_was_open = True
            except subprocess.TimeoutExpired:
                r.log_was_open = log in subprocess.run(["/usr/sbin/lsof", "-p", str(proc.pid), "-Fn"], capture_output=True, text=True).stdout
        r.reader_at = time.time_ns()
        return os.open(log, os.O_RDONLY | os.O_NONBLOCK)

    def judge_family(self, r, events):
        """No process of the group may be running. A killed one can stay in the table for a moment, so ask for up to 1 s."""
        group, end = r.leader(), time.monotonic() + 1
        strays = [e for e in r.events if e[2] != group]
        if strays:
            r.stop(f"group: the leader {group} is not the leader of its own process group: {strays[0]}")
        while True:
            pids = {e[1] for e in read_events(events)}
            alive = {pid: row for pid, row in process_table().items() if row[1] == group or (pid in pids and row[3].startswith(self.tmp))}
            if not alive or time.monotonic() > end:
                break
            time.sleep(0.03)
        r.members = len(pids)
        if alive:
            r.bad(f"still running 1 s after `run` returned: {len(alive)} of {len(pids)} processes in group {group}: "
                  + ", ".join(f"pid {pid} ({'the leader' if pid == group else 'a descendant'}, state {row[2]})" for pid, row in alive.items()))

    def cases(self, name, exe, cases, workers=6):
        """Runs a check's cases, at most `workers` at a time, and reports it."""
        c = Check(name)
        cases = cases[:self.starve] if self.starve is not None else cases
        self.serial += 1
        homes = [f"{self.tmp}/cases/{self.serial}-{name}-{i}" for i in range(len(cases))]
        runs = []
        # Cases that fork without end run after the others, or they would be what makes the others slow.
        for busy, width in ((False, workers), (True, 2)):
            with ThreadPoolExecutor(width) as pool:
                try:
                    runs += pool.map(lambda ch: self.settle(exe, *ch), [ch for ch in zip(cases, homes) if ch[0].busy == busy])
                except BaseException:   # Ctrl-C or a harness bug: end what is running, so the pool can finish
                    self.children.sweep()
                    raise
        self.children.sweep()
        c.count("cases", sum(r.report is not None for r in runs), FLOOR[name])
        c.bad = [(r.case, r.wrong) for r in runs if r.wrong]
        odd = [r for r in runs if r.odd and not r.wrong]
        if len(odd) > MAX_ODD:
            c.bad += [(r.case, r.odd + ["(late once, then on time twice; too many cases did this)"]) for r in odd]
        late = [(t, f"{what} in '{r.case.name}'") for r in runs for t, what in r.late]
        again = sum(r.stalled > 0 for r in runs)
        shutil.rmtree(f"{self.tmp}/cases", ignore_errors=True)
        notes = []
        if late:
            worst, what = max(late)
            notes.append(f"latest event {worst:.0f} ms after it was due ({what}), margin {MARGIN // MS} ms")
        if again:
            notes.append(f"{again} run again because the machine stalled")
        if odd:
            notes.append(f"{len(odd)} late once for no visible reason, then on time twice ({MAX_ODD} allowed): " + ", ".join(f"'{r.case.name}'" for r in odd))
        return c.report("; ".join(notes))

class Check:
    def __init__(self, name):
        self.name, self.counts, self.bad, self.why = name, [], [], []

    def count(self, what, n, floor):
        self.counts.append(f"{n} {what}")
        if n < floor:
            self.why.append(f"only {n} {what} ran, floor {floor}")

    def report(self, note=""):
        if self.bad:
            self.why.insert(0, f"{len(self.bad)} wrong")
        print(f"CHECK {self.name} {'FAIL' if self.why else 'PASS'} {'; '.join(self.counts + self.why + ([note] if note else []))}")
        for what, wrong in self.bad[:10]:
            if isinstance(what, Case):
                print(f"  case: {what.name}\n    {what.describe()}")
            else:
                print(f"  {what}")
            for text in wrong:
                print(f"    - {text}")
        if len(self.bad) > 10:
            print(f"  and {len(self.bad) - 10} more")
        sys.stdout.flush()
        return not self.why

# ---- the cases ------------------------------------------------------------------------------------

def ended(exit, killed=None, want=b"", kind="Exited"):
    """The leader ended by itself and nothing else holds the stream: right outcome, prompt return."""
    def judge(r):
        r.outcome(kind, exit, killed)
        r.by("`run` returned", r.returned, r.event("end"), "the leader's end, which was also the end of the stream")
        r.elapsed()
        r.stream(want)
    return judge

def recorded(exit, *wants):
    """The leader ended with `exit` after recording each of `wants` (an event name, or key=value)."""
    def judge(r):
        r.outcome("Exited", exit)
        names = [e[0] for e in r.events if e[1] == r.leader()]
        for want in wants:
            if want not in names:
                r.bad(f"the child should have recorded {want!r}; it recorded {names}")
    return judge

def exit_cases(tmp):
    r = random.Random(SEED)
    codes = [0, 1, 2, 3, 126, 127, 128, 129, 130, 137, 143, 254, 255]
    codes += r.sample([c for c in range(256) if c not in codes], 12)
    out = [Case(f"exit code {c}", ended(f"code {c}"), [f"exit:{c}"], timeout=[None, 20000][i % 2], grace=[None, 0, 300][i % 3]) for i, c in enumerate(codes)]
    out += [Case(f"/bin/sh exits {c}", lambda r, c=c: r.outcome("Exited", f"code {c}"), program=["/bin/sh", "-c", f"exit {c}"]) for c in (0, 7, 200)]
    # Signals that end a process without a crash report.
    for i, s in enumerate(("HUP", "INT", "KILL", "PIPE", "ALRM", "TERM", "XCPU", "XFSZ", "VTALRM", "PROF", "USR1", "USR2")):
        n = int(getattr(signal, "SIG" + s))
        out.append(Case(f"leader dies by SIG{s}", ended(f"signal {n}"), [f"die:{n}"], timeout=[20000, None][i % 2]))
    def long_run(r):
        ended("code 9")(r)
        r.not_before("`run` returned", r.returned, r.event("end"), "the leader's end")
    out += [Case("no timeout, 3 s of work", long_run, ["sleep:3000", "exit:9"], grace=200),
            Case("no timeout, grace zero, 700 ms of work", long_run, ["sleep:700", "exit:9"], grace=0),
            Case("ends just inside its limit", long_run, ["sleep:600", "exit:9"], timeout=1600, grace=200),
            Case("closes its output, then works for 700 ms", long_run, ["close", "sleep:700", "exit:9"]),
            Case("handles SIGTERM but is never sent one", recorded("code 4"), ["trap:15", "sleep:300", "exit:4"], timeout=20000)]
    out += [Case(f"stdin is at end-of-file ({t})", recorded("code 6", "eof"), ["stdin", "exit:6"], timeout=ms) for t, ms in (("no limit", None), ("with a limit", 20000))]
    def group(r):
        r.outcome("Exited", "code 0")
        if (r.events[0][1] if r.events else None) != r.leader() or r.events[0][2] != r.leader():
            r.bad(f"the child {r.leader()} is in group {r.events[0][2]}, expected its own group")
    out.append(Case("the child leads its own group", group, ["exit:0"]))
    for name in ("plain", "with space é"):
        d = f"{tmp}/dirs/{name}"
        os.makedirs(d, exist_ok=True)
        out.append(Case(f"cwd {name!r}", recorded("code 0", f"cwd={os.path.realpath(d)}"), ["cwd", "exit:0"], cwd=d))
    out += [Case("env as given", recorded("code 0", "A=1", "B=two words é", "SUPERVISE_GATE_MARK=(unset)"), ["env:A", "env:B", "env:SUPERVISE_GATE_MARK", "exit:0"], env=["A=1", "B=two words é"]),
            Case("env empty", recorded("code 0", "HOME=(unset)", "SUPERVISE_GATE_MARK=(unset)"), ["env:HOME", "env:SUPERVISE_GATE_MARK", "exit:0"], env=[]),
            Case("env inherited", recorded("code 0", "SUPERVISE_GATE_MARK=inherited"), ["env:SUPERVISE_GATE_MARK", "exit:0"]),
            Case("args as given", recorded("code 0", "arg=", "arg=a b", "arg=$HOME", "arg='\"\\", "arg=*", "arg=日本"), ["argv:END", "", "a b", "$HOME", "'\"\\", "*", "日本", "END", "exit:0"]),
            Case("program found on PATH", lambda r: (r.outcome("Exited", "code 5"), r.stream(b"hi")), program=["sh", "-c", "printf hi; exit 5"])]
    return out

def output_cases(tmp):
    r = random.Random(SEED + 1)
    os.makedirs(f"{tmp}/blobs", exist_ok=True)
    out = []
    def add(label, data, chunk, mode="o", tail=None, log="new", **kw):
        path = f"{tmp}/blobs/{len(out)}"
        write(path, data)
        def judge(r, data=data):
            r.outcome("Exited", "code 0")
            if len(r.case.ops) == 2:
                r.event("end")   # the child wrote everything
            r.stream(data)
            extra = sorted(set(os.listdir(r.home)) - {"cwd", "events", "log", "report", "stderr"}) + os.listdir(f"{r.home}/cwd")
            if extra or (r.case.log is None and os.path.exists(f"{r.home}/log")):
                r.bad(f"files: `run` left files it was not asked for: {extra or ['log']}")
        out.append(Case(f"{label}, {len(data)} bytes", judge, [f"cat:{path}:{chunk}:{mode}", "exit:0"], log=log, tail=tail, limit=20000, **kw))
    streams = {"o": "to stdout", "e": "to stderr", "x": "stdout and stderr by turns"}
    for i, size in enumerate((0, 1, 2, 100, 4095, 4096, 4097, 65535, 65536, 65537, 131072, 200001)):
        mode = "oex"[i % 3]
        add(f"random bytes {streams[mode]}", r.randbytes(size), 65536, mode, tail=[0, 1, max(1, size // 2), 65536, size + 1000][i % 5])
    body = r.randbytes(150000)
    for i, tail in enumerate((0, 1, 2, 1000, 65535, 65536, 65537, 149999, 150000, 150001, 10_000_000)):
        add(f"tail_bytes {tail}", body, 7000, "oex"[i % 3], tail=tail)
    every = bytes(range(256))
    add("every byte value", every, 256, "o", tail=256)
    add("every byte value, by turns", every * 40, 100, "x", tail=300)
    add("lines of text by turns", b"".join(b"line %d\n" % i for i in range(5000)), 9, "x", tail=77)
    add("one byte at a time", r.randbytes(12000), 1, "o", tail=5000)
    add("three bytes at a time, by turns", r.randbytes(30000), 3, "x", tail=4096)
    add("1 MB in big writes", r.randbytes(1_048_576), 262144, "o", tail=70000)
    big = r.randbytes(8_388_608 + 12345)
    add("over 8 MB", big, 65536, "o", tail=65536)
    add("over 8 MB by turns, all of it in the tail", big, 30011, "x", tail=len(big) + 1)
    add("over an old, longer log", b"new\n" * 5, 20, "o", log="old")
    add("nothing, over an old log", b"", 20, "o", log="old")
    add("no log option", b"kept in memory only\n" * 10, 50, "x", log=None)
    add("no log option, more than the tail", r.randbytes(100000), 5000, "o", log=None, tail=1234)
    add("default tail_bytes", r.randbytes(70000), 7000, "o")
    def slow(r):
        r.outcome("Exited", "code 0")
        r.stream(b"onetwothree")
    out.append(Case("writes with pauses between", slow, ["out:one", "sleep:150", "err:two", "sleep:150", "out:three", "exit:0"], tail=8))
    out.append(Case("a grandchild writes after the leader has ended", slow, ["[", "ready", "sleep:150", "out:two", "sleep:150", "err:three", "]", "out:one", "exit:0"], grace=3000))
    return out

def polite_cases():
    out = []
    def term(r, pid=None):
        """SIGTERM reached the process at the limit."""
        got = r.event(f"sig{TERM}", pid)
        r.not_before("SIGTERM", got, r.called + r.case.timeout * MS, "the timeout")
        r.by("SIGTERM", got, r.event("start") + r.case.timeout * MS, "the timeout")
        return got
    for i, (timeout, grace, d, code) in enumerate(((200, 600, 0, 0), (200, 700, 50, 1), (300, 800, 150, 3), (300, 1000, 300, 42), (400, 900, 200, 143), (500, 1200, 400, 255), (250, 3000, 100, 9), (900, 700, 20, 15))):
        def judge(r, code=code):
            term(r)
            ended(f"code {code}", "false", b"working\ncleaned up\n", "TimedOut")(r)
        out.append(Case(f"cleans up for {d} ms after SIGTERM, then exits {code}", judge,
                        ["trap:15", "out:working\n", "await:9000", f"sleep:{d}", f"{'err' if i % 2 else 'out'}:cleaned up\n", f"exit:{code}"], timeout=timeout, grace=grace))
    def unhandled(r):
        r.outcome("TimedOut", f"signal {TERM}", "false")
        r.stream(b"working")
        r.not_before("`run` returned", r.returned, r.called + r.case.timeout * MS, "the timeout")
        r.by("`run` returned", r.returned, r.event("start") + r.case.timeout * MS + MARGIN, "the latest moment for SIGTERM, which ended the leader")
        r.elapsed()
    for timeout, grace in ((150, 500), (300, 2500), (600, 800), (400, None)):
        out.append(Case("does not handle SIGTERM", unhandled, ["out:working", "sleep:9000"], timeout=timeout, grace=grace))
    out.append(Case("/bin/sleep past its limit", lambda r: r.outcome("TimedOut", f"signal {TERM}", "false"), program=["/bin/sleep", "8"], timeout=200, grace=1000))
    out.append(Case("ends by SIGHUP while cleaning up", ended("signal 1", "false", b"", "TimedOut"), ["trap:15", "await:9000", "die:1"], timeout=250, grace=900))
    out.append(Case("closes its output, then stops when asked", ended("code 8", "false", b"early", "TimedOut"), ["trap:15", "out:early", "close", "await:9000", "sleep:100", "exit:8"], timeout=300, grace=900))
    # SIGTERM goes to the whole group, not only to the leader.
    def whole_group(r):
        for pid in dict.fromkeys(e[1] for e in r.events):
            term(r, pid)
        ended("code 2", "false", b"grandchild stopping\n", "TimedOut")(r)
    stopper = ["trap:15", "ready", "await:9000", "out:grandchild stopping\n"]
    for depth in (1, 2, 3):
        ops = ["["] + stopper + ["]"]
        for _ in range(depth - 1):
            ops = ["[", "trap:15", *ops, "ready", "await:9000", "sleep:50", "]"]
        out.append(Case(f"SIGTERM reaches the whole group, {depth} deep", whole_group, ["trap:15", *ops, "await:9000", "sleep:250", "exit:2"], timeout=350, grace=1200))
    # Rule 7: after the leader stops, output from the others still counts until the stream ends.
    def last_words(r):
        r.outcome("TimedOut", f"signal {TERM}", "false")
        r.stream(b"last words")
        other = next(e[1] for e in r.events if e[1] != r.leader())
        r.by("`run` returned", r.returned, r.event("said", other), "the end of the stream")
        r.elapsed()
    for wait in (100, 400):
        out.append(Case(f"the leader stops at once, a grandchild writes {wait} ms later", last_words,
                        ["[", "trap:15", "ready", "await:9000", f"sleep:{wait}", "out:last words", "rec:said", "]", "sleep:9000"], timeout=300, grace=1500))
    return out

def killed_at(r, trapped):
    """SIGKILL landed at the limit plus the grace period, and `run` returned promptly after it."""
    timeout, grace = r.case.timeout * MS, r.case.grace * MS
    asked = 0 if not grace else r.event(f"sig{TERM}") if trapped else r.event("start") + timeout + MARGIN
    due = asked + grace if grace else r.event("start") + timeout
    why = "the timeout plus the grace period" if grace else "the timeout; grace is zero"
    last = r.event("beat", last=True)
    r.not_before("`run` returned", r.returned, r.called + timeout + grace, why)
    if last < r.called + timeout + grace - 250 * MS:
        r.bad_time(f"SIGKILL too early: the leader was last alive at {r.at(last)}, expected until {r.at(r.called + timeout + grace)} ({why})")
    r.by("SIGKILL", last, due, f"{why}; the leader was still alive")
    r.by("`run` returned", r.returned, last, "the leader's last sign of life before SIGKILL")

def kill_cases():
    out = []
    def killed(trapped, want=b"working"):
        def judge(r):
            r.outcome("TimedOut", f"signal {KILL}", "true")
            killed_at(r, trapped)
            r.elapsed()
            r.stream(want)
        return judge
    for timeout, grace in ((200, 300), (300, 600), (400, 900), (250, 1300), (600, 200)):
        out.append(Case("ignores SIGTERM", killed(False), [f"ignore:{TERM}", "out:working", "beat:9000"], timeout=timeout, grace=grace))
        out.append(Case("notes SIGTERM and carries on", killed(True), [f"trap:{TERM}", "out:working", "beat:9000"], timeout=timeout, grace=grace))
    out.append(Case("closes its output and ignores SIGTERM", killed(False), [f"ignore:{TERM}", "out:working", "close", "beat:9000"], timeout=300, grace=500))
    out.append(Case("needs longer to clean up than the grace period", killed(True, b"workingcleaning"), [f"trap:{TERM}", "out:working", "await:9000", "out:cleaning", "beat:2500", "out:too late", "exit:0"], timeout=300, grace=700))
    def no_term(r):
        for pid in dict.fromkeys(e[1] for e in r.events):
            if r.times(f"sig{TERM}", pid):
                r.bad(f"grace is zero, but process {pid} got SIGTERM at {r.at(r.times(f'sig{TERM}', pid)[0])}")
        killed(False)(r)
    for timeout in (150, 300, 500, 800):
        out.append(Case("grace zero, would handle SIGTERM", no_term, [f"trap:{TERM}", "out:working", "beat:9000"], timeout=timeout, grace=0))
    three = ["[", f"trap:{TERM}", "ready", "beat:9000", "]"] * 2
    out.append(Case("grace zero, a family that would handle SIGTERM", no_term, [f"trap:{TERM}", *three, "out:working", "beat:9000"], timeout=300, grace=0))
    def flood(r):
        r.outcome("TimedOut", f"signal {KILL}", "true")
        r.not_before("`run` returned", r.returned, r.called + (r.case.timeout + r.case.grace) * MS, "the timeout plus the grace period")
        r.by("`run` returned", r.returned, r.event(f"sig{TERM}") + r.case.grace * MS + MARGIN, "the latest moment for SIGKILL")
        if int(r.report["bytes"]) != len(r.log or b"") or not (r.log or b"").startswith(b"f" * 10000):
            r.bad(f"bytes: {r.report['bytes']}, but the log has {len(r.log or b'')} bytes")
    for timeout, grace in ((300, 400), (200, 700)):
        out.append(Case("writes without a pause and carries on after SIGTERM", flood, [f"trap:{TERM}", "flood:9000"], timeout=timeout, grace=grace))
    return out

def family_cases():
    out = []
    ignore = [f"ignore:{TERM}", "ignore:1", "ignore:2"]
    hold = lambda *ops: ["[", *ignore, *ops, "ready", "sleep:9000", "]"]    # keeps the stream open
    silent = lambda *ops: ["[", *ignore, "close", *ops, "ready", "sleep:9000", "]"]
    def add(name, members, judge, ops, **kw):
        def both(r):
            if members and r.members != members:
                r.bad(f"{r.members} processes started, expected {members}: the family was stopped before it was complete; events {[e[:2] for e in r.events if e[0] != 'beat']}")
            judge(r)
        out.append(Case(name, both, ops, family=True, **kw))

    def prompt(exit):
        def judge(r):
            r.outcome("Exited", exit)
            r.by("`run` returned", r.returned, r.event("end"), "the leader's end; no one else holds the stream")
        return judge
    add("exits, leaving a silent child", 2, prompt("code 0"), [*silent(), "exit:0"], grace=3000)
    add("exits, leaving a silent child, with a limit", 2, prompt("code 7"), [*silent(), "exit:7"], timeout=6000, grace=2000)
    add("dies by SIGKILL, leaving a silent child", 2, prompt("signal 9"), [*silent(), "die:9"], grace=2500)
    add("exits, leaving a silent tree", 4, prompt("code 3"), [*silent(*silent(*silent())), "exit:3"], grace=2500)

    def held(exit, want=b""):
        def judge(r):
            r.outcome("Exited", exit)
            due = r.event("end") + r.case.grace * MS
            r.not_before("`run` returned", r.returned, due, "the leader's end plus the grace period, while a descendant held the stream")
            r.by("`run` returned", r.returned, due, "the leader's end plus the grace period; it must not wait longer for the stream")
            r.elapsed()
            if want is not None:
                r.stream(want)
        return judge
    for code, grace, timeout in ((0, 400, None), (5, 700, None), (6, 1100, 8000), (143, 900, None)):
        add(f"exits {code}, a grandchild holds the stream", 2, held(f"code {code}", b"bye"), [*hold(), "out:bye", f"exit:{code}"], grace=grace, timeout=timeout)
    add("dies by SIGTERM, a grandchild holds the stream", 2, held("signal 15"), [*hold(), "die:15"], grace=600)
    add("exits before the limit, a grandchild holds the stream past it", 2, held("code 4"), [*hold(), "exit:4"], timeout=500, grace=1000)
    add("exits, a tree three deep holds the stream", 4, held("code 1"), [*hold(*hold(*hold())), "exit:1"], grace=600)
    add("exits, a grandchild writes without a pause", 2, held("code 2", None), ["[", *ignore, "ready", "flood:9000", "]", "exit:2"], grace=500)
    def dripping(r):
        held("code 0", None)(r)
        cut = r.event("end") + (r.case.grace - 100) * MS
        need = b"".join(b"%d," % i for i in range(20) for t in r.times(f"said{i}") if t < cut)
        full = b"".join(b"%d," % i for i in range(20))
        if not need or not (r.log or b"").startswith(need) or not full.startswith(r.log):
            r.bad_time(f"log: the grandchild had written {need!r} well before the deadline; the log has {r.log!r}")
    add("exits, a grandchild writes every 100 ms", 2, dripping, ["[", *ignore, "ready", *[op for i in range(20) for op in (f"out:{i},", f"rec:said{i}", "sleep:100")], "]", "exit:0"], grace=850)

    def stopped(exit, holds):
        def judge(r):
            r.outcome("TimedOut", exit, "false")
            limit = r.case.timeout * MS
            if holds:
                r.not_before("`run` returned", r.returned, r.called + limit + r.case.grace * MS, "the limit plus the grace period, while a descendant held the stream")
                r.by("`run` returned", r.returned, r.event("start") + limit + MARGIN + r.case.grace * MS, "the latest end of the grace period")
            else:
                r.by("`run` returned", r.returned, r.event("start") + limit + MARGIN, "the latest moment for SIGTERM, which ended the leader and the stream")
            r.elapsed()
        return judge
    polite = [f"trap:{TERM}", "await:9000", "exit:9"]
    add("stops when asked, a grandchild ignores SIGTERM and holds the stream", 2, stopped("code 9", True), [f"trap:{TERM}", *hold(), "await:9000", "exit:9"], timeout=300, grace=700)
    add("killed by SIGTERM, a grandchild ignores it and holds the stream", 2, stopped("signal 15", True), [*hold(), "sleep:9000"], timeout=400, grace=500)
    add("killed by SIGTERM, a tree ignores it and holds the stream", 4, stopped("signal 15", True), [*hold(*hold()), *hold(), "sleep:9000"], timeout=300, grace=600)
    add("stops when asked, a silent grandchild ignores SIGTERM", 2, stopped("code 9", False), [f"trap:{TERM}", *silent(), "await:9000", "exit:9"], timeout=300, grace=2500)
    add("killed by SIGTERM, a silent grandchild ignores it", 2, stopped("signal 15", False), [*silent(), "sleep:9000"], timeout=300, grace=2000)
    add("killed by SIGTERM, a silent tree ignores it", 5, stopped("signal 15", False), [*silent(*silent()), *silent(*silent()), "sleep:9000"], timeout=350, grace=2000)

    def killed(r):
        r.outcome("TimedOut", f"signal {KILL}", "true")
        killed_at(r, False)
    for name, members, kids in (("a child", 2, hold()), ("a silent child", 2, silent()), ("a tree four deep", 5, hold(*hold(*hold(*hold())))), ("six children", 7, hold() * 3 + silent() * 3)):
        add(f"ignores SIGTERM, with {name} that ignores it too", members, killed, [*ignore, *kids, "beat:9000"], timeout=300, grace=400)
    # One SIGKILL to the group misses a process that is being forked at that moment. These descendants never stop
    # forking, so there is always one. How long ending them takes does not matter here; that nothing is left does.
    for i in range(8):
        add("exits while its descendants are still forking", None, lambda r: r.outcome("Exited", "code 0"),
            [*["[", *ignore, "close", "ready", "hop:6000:1", "]"] * 6, "sleep:20", "exit:0"], grace=2000)
    add("grace zero, with a tree", 4, killed, [*hold(*silent()), *hold(), "beat:9000"], timeout=300, grace=0)
    return out

def error_cases(tmp):
    os.makedirs(f"{tmp}/dirs", exist_ok=True)
    write(f"{tmp}/dirs/not-a-program", "just text\n")
    os.chmod(f"{tmp}/dirs/not-a-program", 0o644)
    def fails(r):
        if r.report["outcome"] != "IoError":
            r.bad(f"expected `run` to fail with std.sys.IoError, got {r.report['outcome']} with exit {r.report['exit']}")
    def never_started(r):
        fails(r)
        time.sleep(0.3)   # a child started by mistake may still be on its way
        if os.path.exists(f"{r.home}/events"):
            r.bad("the log could not be opened, but the child was started: it left its marker file")
    def log_first(r):
        started = r.times("start")
        if started and started[0] < r.reader_at and not r.log_was_open:
            r.bad(f"the child started at {r.at(started[0])}, while `run` was still opening the log (it was held up until {r.at(r.reader_at)})")
    missing = f"{tmp}/dirs/no-such-program"
    out = [Case("program path does not exist", fails, program=[missing]),
           Case("program path does not exist, no log", fails, program=[missing, "x"], log=None),
           Case("program path does not exist, with a limit", fails, program=[missing], timeout=500, grace=200),
           Case("program name is not on PATH", fails, program=["supervise-gate-no-such-program"]),
           Case("program is not executable", fails, program=[f"{tmp}/dirs/not-a-program"])]
    for i, (path, what) in enumerate(((f"{tmp}/dirs/missing/log", "in a missing folder"), (f"{tmp}/dirs/missing/deeper/log", "two missing folders down"), (f"{tmp}/dirs", "that is a folder"), (f"{tmp}/dirs/not-a-program/log", "under a plain file"))):
        for timeout in (None, 2000):
            out.append(Case(f"log path {what}", never_started, ["out:hello", "sleep:200", "exit:0"], log=path, timeout=timeout, grace=300))
    out += [Case("the log is slow to open", log_first, ["out:hello", "exit:0"], log="pipe", timeout=timeout) for timeout in (None, 5000)]
    return out

# ---- building -------------------------------------------------------------------------------------

def lib_sources(lib):
    """The package's own .blood files: no hidden folders, no nested packages, not this harness."""
    out = []
    for root, dirs, files in os.walk(lib):
        dirs[:] = sorted(d for d in dirs if not d.startswith(".") and os.path.join(root, d) != HERE
                         and not os.path.exists(os.path.join(root, d, "package.blood")))
        out += [os.path.join(root, f) for f in sorted(files) if f.endswith(".blood") and f not in ("package.blood", "workspace.blood")]
    return out

def is_test(path):
    return bool(re.search(r"(_tests|_spec|(^|/)tests)\.blood$", path))

def build_driver(lib, tmp):
    """A workspace with a copy of the library as one member and the driver as another."""
    ws = f"{tmp}/ws"
    write(f"{ws}/workspace.blood", 'Workspace { members: ["supervise", "driver"] }\n')
    write(f"{ws}/driver/package.blood", 'Package {\n    name: "driver"\n    entry: "driver.main"\n    deps: [Dep { name: "supervise", source: .Path { path: "../supervise" } }]\n}\n')
    shutil.copy(f"{HERE}/driver.blood.in", f"{ws}/driver/driver.blood")
    # a workspace member may not pin a toolchain
    write(f"{ws}/supervise/package.blood", re.sub(r'toolchain:\s*"[^"]*",?', "", read(f"{lib}/package.blood").decode()))
    for src in lib_sources(lib):
        write(os.path.join(ws, "supervise", os.path.relpath(src, lib)), read(src))
    code, out = run([BLOOD, "build", "driver.main", "-o", f"{tmp}/driver"], ws)
    return (f"{tmp}/driver", "") if code == 0 else (None, f"the driver did not build against the library:\n{out}")

# ---- checks on the source -------------------------------------------------------------------------

def check_gates(lib):
    c, done = Check("gates"), 0
    for verb in ("check", "lint", "test"):
        code, out = run([BLOOD, "--no-color", "--format=compact", verb], lib)
        passed = re.search(r"\bpassed=(\d+)", out)
        findings = re.search(r"\b([1-9]\d*) lint finding", out) if verb == "lint" else None
        if code == 0 and not findings and (verb != "test" or passed and int(passed[1]) > 0):
            done += 1
        else:
            c.bad.append((f"blood {verb}", ["expected exit 0" + (" with at least one test passed" if verb == "test" else ""), f"got exit {code}: {out[-1500:]}"]))
    c.count("of 3 commands passed", done, 3)
    return c.report()

TOKEN = re.compile(r'''r(#*)".*?"\1|"""[\s\S]*?"""|"(?:\\.|[^"\\\n])*"|'(?:\\.[^'\n]*|[^'\\\n])'|//[^\n]*''')

def code_only(text):
    """Source with comments dropped and string and character literals emptied."""
    return TOKEN.sub(lambda m: "" if m[0].startswith("//") else '""', text)

API_ITEMS = {"struct supervise.Options", "enum supervise.Outcome", "struct supervise.Report", "fn supervise.run"}
API_MEMBERS = {
    "Options": ["timeout: Option<std.time.Duration>", "grace: std.time.Duration", "log: Option<str>", "tail_bytes: u64"],
    "Outcome": ["Exited { exit: std.sys.Exit }", "TimedOut { exit: std.sys.Exit, killed: bool }"],
    "Report": ["outcome: Outcome", "tail: Vec<u8>", "bytes: u64", "elapsed: std.time.Duration"],
}
RUN_SIG = "run(cmd: std.sys.Command, options: Options) -> Report"

def short(text):
    return re.sub(r"\bstd\.(Option|Vec)\b", r"\1", re.sub(r"\bsupervise\.", "", " ".join(text.split())))

def service_set(text):
    return {n.strip() for n in text.split(",") if n.strip()}

def check_no_ffi(lib, exe):
    c = Check("no-ffi")
    wrong = lambda what, want, got: c.bad.append((what, [f"expected {want}", f"got {got}"]))
    manifests = [p for p in (f"{lib}/package.blood", f"{lib}/workspace.blood") if os.path.exists(p)]
    for path in manifests:
        text = read(path).decode()
        for m in re.finditer(r"\b(deps|test_deps|ffi|grants|allow_ffi|allow_callbacks|trust)\s*:\s*(\[\s*\]|false\b)?", code_only(text)):
            if not m[2]:   # an empty list declares nothing
                wrong(f"{os.path.basename(path)}, field `{m[1]}`", "it to be absent or empty", "a value")
    manifest = read(f"{lib}/package.blood").decode()
    for field, want in (("name", "supervise"), ("version", "0.1.0")):
        got = re.search(rf'\b{field}\s*:\s*"([^"]*)"', manifest)
        if not got or got[1] != want:
            wrong(f"package.blood, field `{field}`", repr(want), repr(got[1]) if got else "nothing")
    sources, clauses = lib_sources(lib), 0
    for path in sources:
        text, name = code_only(read(path).decode()), os.path.relpath(path, lib)
        for m in re.finditer(r"\bextern\b|@c_fn\b|\bstd\s*\.\s*os\s*\.\s*Libc\b", text):
            wrong(f"{name}, line {text[:m.start()].count(chr(10)) + 1}", "no foreign declarations and no std.os.Libc", m[0])
        if is_test(path):
            continue
        for m in re.finditer(r"\bneeds\s*\{([^{}]*)\}", text):
            clauses += 1
            extra = service_set(m[1]) - ALLOWED_NEEDS
            if extra:
                wrong(f"{name}, needs clause", f"only {sorted(ALLOWED_NEEDS)}", sorted(extra))
    if not clauses:
        wrong("needs clauses", "at least one in the source", "none")
    # The public API, as the compiler sees it. An item without `priv` counts as public.
    code, out = run([BLOOD, "--no-color", "--json", "map", "--sig", "--limit", "100000"], lib)
    try:
        items = json.loads(out)["sigs"] if code == 0 else []
    except (ValueError, KeyError):
        items = []
    public = [i for i in items if i["kind"] != "impl" and i["kind"] != "test" and i["visibility"] != "priv" and not is_test(i["file"])]
    names = {f"{i['kind']} {i['name']}" for i in public}
    if names != API_ITEMS:
        wrong("public API", sorted(API_ITEMS), f"missing {sorted(API_ITEMS - names)}, not in the contract {sorted(names - API_ITEMS)}" + ("" if items else f" (blood map exited {code}: {out[-500:]})"))
    for i in public:
        if i["name"] == "supervise.run":
            m = re.fullmatch(r"(?:pub )?fn (.*?)(?: needs \{([^}]*)\})?(?: fails \{([^}]*)\})?", i["sig"])
            if not m or short(m[1]) != RUN_SIG or not service_set(m[2] or "") <= ALLOWED_NEEDS or service_set(m[3] or "") != {"std.sys.IoError"}:
                wrong("signature of run", f"{RUN_SIG} needs {{ a subset of {', '.join(sorted(ALLOWED_NEEDS))} }} fails {{ std.sys.IoError }}", i["sig"])
    for name, want in API_MEMBERS.items():
        code, out = run([BLOOD, "--no-color", "show", "--docs", f"supervise.{name}"], lib)
        got = [short(l.split("  //")[0]) for l in out.partition("Members:\n")[2].split("\n") if re.match(r"  \S", l)]
        got = [g for g in got if not g.startswith("priv ")]
        if got != want:
            wrong(f"public members of {name}", want, got if code == 0 else out[-500:])
    if exe:
        c.bad += check_defaults(exe)
    c.count("source files", len(sources), 1)
    c.count("needs clauses", clauses, 1)
    c.count("public items", len(public), len(API_ITEMS))
    return c.report()

def check_defaults(exe):
    """The contract's default values, as the caller of `Options {}` gets them."""
    code, out = run([exe, "defaults"], HERE, 20)
    want = "timeout=none\ngrace=5000000000\nlog=none\ntail_bytes=65536\ndone"
    return [] if (code, out) == (0, want) else [("Options {}", [f"expected {want.split()[:-1]}", f"got {out.split()} (exit {code})"])]

def tag_copy(lib, tmp):
    """A Git repo with the library's files as they are now, tagged."""
    repo = f"{tmp}/tagged/blood-supervise"
    shutil.copytree(lib, repo, ignore=shutil.ignore_patterns(".git", ".blood"))
    git = ["git", "-c", "init.defaultBranch=main", "-c", "user.name=gate", "-c", "user.email=gate@example.invalid", "-c", "commit.gpgsign=false", "-c", "tag.gpgsign=false", "-c", "core.hooksPath=/dev/null"]
    for cmd in (["init", "-q"], ["add", "-A"], ["commit", "-qm", "gate"], ["tag", "gate"]):
        code, out = run(git + cmd, repo)
        if code:
            sys.exit(f"harness bug: git {cmd[0]} failed: {out}")
    return f"{repo}@gate"

def check_install(gate, lib, source, sample):
    tmp, label = gate.tmp, source or "a temporary Git tag of the library folder"
    url, _, tag = (source or tag_copy(lib, tmp)).rpartition("@")
    if not url or not tag:
        sys.exit("--install-source wants /abs/repo@TAG, file:///abs/repo@TAG or github:owner/name@TAG")
    spec = [f"{url}@{tag}"] if url.startswith("github:") else [("file://" + os.path.realpath(url)) if os.path.isdir(url) else url, "--tag", tag]
    project = f"{tmp}/consumer"
    write(f"{project}/package.blood", 'Package {\n    name: "driver"\n    entry: "driver.main"\n}\n')
    shutil.copy(f"{HERE}/driver.blood.in", f"{project}/driver.blood")
    # The project grants the library the contract's three services and nothing else.
    for cmd in (["pkg", "add", *spec, "--name", "supervise", "--caps", "Process,Fs,Clock"], ["build", "driver.main", "-o", f"{tmp}/consumer-exe"]):
        code, out = run([BLOOD, *cmd], project)
        if code:
            return failed("install-from-tag", f"0 cases; from {label}; blood {' '.join(cmd[:2])} exited {code}: {out[-1500:]}")
    print(f"  installed from {label}")
    return gate.cases("install-from-tag", f"{tmp}/consumer-exe", sample)

def failed(name, why):
    c = Check(name)
    c.why.append(why)
    return c.report()

# ---- main -----------------------------------------------------------------------------------------

def main():
    ap = argparse.ArgumentParser(prog="run.sh")
    ap.add_argument("library")
    ap.add_argument("--install-source", metavar="SRC", help="file:///abs/repo@TAG, /abs/repo@TAG or github:owner/name@TAG")
    args = ap.parse_args()
    lib = os.path.realpath(args.library)
    if not os.path.isfile(f"{lib}/package.blood"):
        sys.exit(f"no package.blood in {lib}")
    # For the self-test: run some checks only (the run then never exits 0), or cut every case list short.
    only = [n for n in (os.environ.get("SUPERVISE_ACCEPTANCE_ONLY") or "").split(",") if n]
    starve = os.environ.get("SUPERVISE_ACCEPTANCE_STARVE")
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    signal.signal(signal.SIGHUP, lambda *_: sys.exit(129))
    began = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="supervise-acceptance-") as tmp:
        tmp = os.path.realpath(tmp)
        work = os.path.abspath(os.environ.get("SUPERVISE_ACCEPTANCE_WORK") or tmp)   # share this to reuse Blood's cache
        os.makedirs(work, exist_ok=True)
        clean_environment(work)
        os.environ["TMPDIR"] = tmp   # Blood keeps some files there
        gate = Gate(tmp, int(starve) if starve else None)
        try:
            code, out = run([os.environ.get("BLOOD_CC") or "cc", "-O1", "-o", gate.child, f"{HERE}/child.c"], HERE)
            if code:
                sys.exit(f"harness bug: child.c did not compile: {out}")
            run([gate.child, f"{tmp}/warm-up", "exit:0"], tmp)   # the first start of a new program is slow
            exe, why = build_driver(lib, tmp)
            gate.watch_machine()
            lists = {"exit-exact": exit_cases(tmp), "output-exact": output_cases(tmp), "timeout-polite": polite_cases(),
                     "timeout-kill": kill_cases(), "family-dead": family_cases(), "errors": error_cases(tmp)}
            sample = [c for name, step in (("exit-exact", 10), ("output-exact", 9), ("timeout-polite", 6), ("timeout-kill", 6), ("family-dead", 7), ("errors", 6)) for c in lists[name][1::step]]
            checks = {"gates": lambda: check_gates(lib), "no-ffi": lambda: check_no_ffi(lib, exe)}
            for name, cases in lists.items():
                checks[name] = (lambda name=name, cases=cases: gate.cases(name, exe, cases)) if exe else (lambda name=name: failed(name, "0 cases; " + why))
            checks["install-from-tag"] = lambda: check_install(gate, lib, args.install_source, sample)
            if set(only) - set(checks):
                sys.exit(f"no such check: {sorted(set(only) - set(checks))}")
            ok = [check() for name, check in checks.items() if not only or name in only]
        finally:
            gate.stop_watching()
            gate.children.sweep()
    print(f"{sum(ok)} of {len(ok)} checks passed in {time.monotonic() - began:.0f} s, margin {MARGIN // MS} ms" + ("; partial run, not a release verdict" if only else ""))
    sys.exit(1 if not all(ok) else 3 if only else 0)

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(130)
