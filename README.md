# supervise

Runs one command and looks after it: writes its output to a log, keeps the last bytes in memory, and stops it and the processes it started when a time limit passes. Tested on macOS arm64 with Blood 0.0.26. Untested on Linux.

    blood pkg add github:heyjawrsh/supervise@v0.1.0

Add `--caps Clock,Fs,Process` to that line. Blood will not compile a package that needs the clock, files and child processes until your project grants them.

```blood
namespace app

pub fn main() fails { std.sys.IoError } {
    provide { std.sys.Host } {
        let cmd = std.sys.command("/bin/sh")
        cmd.args = ["-c", "echo working; exec sleep 60"]
        let report = supervise.run(cmd, .{
            timeout: .Some(std.time.seconds(2)),
            log: .Some("job.log"),
        })?
        let ending = match report.outcome {
            .Exited { exit: .Code { code } } => "exited with $code",
            .Exited { .. } => "died from a signal",
            .TimedOut { killed: false, .. } => "stopped when asked",
            .TimedOut { killed: true, .. } => "had to be killed",
        }
        std.sys.Stdio.write_out("$ending, ${report.bytes} bytes in job.log\n")?
    }
}
```

After two seconds this prints `stopped when asked, 8 bytes in job.log`.

The child leads its own process group. At the limit the whole group gets SIGTERM, then SIGKILL if the child is still running after `grace`, which is 5 seconds by default. With a `grace` of zero there is no SIGTERM. When `run` returns, in every outcome, it has killed everything left in the child's process group.

If the child ends but something it started still holds its output open, `run` reads on for at most `grace`.

It sends SIGTERM by running `/bin/kill`, because the standard library has no FFI-free way to signal a group. It also runs `/bin/ps` to check that the group is gone.

## What it does not do

- Let background processes outlive the command. Only one that moved to another process group, for example with `setsid`, survives.
- Stop early when the caller asks. The time limit is the only trigger.
- Feed the child any input. It reads an empty stdin.
- Keep stdout and stderr apart. Both go to one stream, and `cmd.stdout`, `cmd.stderr` and `cmd.timeout_ns` are ignored.
- Give the child a terminal.
