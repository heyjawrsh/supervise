# Release gate

From the repo root: `acceptance/run.sh .`, or for a release `acceptance/run.sh . --install-source "$PWD@v0.1.0"` (a local tag).
A hosted tag is `--install-source github:owner/name@TAG`. Without one, the install check tags a temporary copy of the folder.
Exit 0 means every check passed. Needs macOS, Blood 0.0.26, Python 3, Git and a C compiler. If a signature changes, edit `driver.blood.in`.

`driver.blood.in` calls `supervise.run` once and prints the `Report`. `child.c` is the scripted child: it records when it started, was signalled and ended, and the gate compares those records with the report.

- **gates**: `blood check`, `lint` and `test` succeed, with at least one test.
- **no-ffi**: no dependencies or FFI, only the three services, and exactly the contract's public API and default options.
- **exit-exact**: exit codes and signals come back as they were; stdin is at end-of-file; args, cwd and env apply.
- **output-exact**: the log, `bytes` and `tail` match what the child wrote, byte for byte.
- **timeout-polite**: SIGTERM reaches the whole group at the limit, and a child that stops in time keeps its own exit and last output.
- **timeout-kill**: SIGKILL lands after the grace period; with a grace of zero there is no SIGTERM.
- **family-dead**: nothing in the group is running after `run` returns, and a held-open stream delays it by the grace period at most.
- **errors**: a program that cannot start and a log that cannot be opened fail with `IoError`; the log is open before the child starts.
- **install-from-tag**: a new project adds the library from a Git tag, builds, and passes a sample of the cases above.

Upper time bounds allow the contract's 500 ms. On a loaded machine, set `SUPERVISE_ACCEPTANCE_MARGIN_MS` higher; the margin used is printed.
A case that is only late runs again. If the gate's own watcher processes saw the machine stall, the late run does not count. If not, the case needs two runs on time, and at most 2 cases per check may do that. The CHECK line says when it happened.
The gate signals only processes it started, and removes its temporary folder and any leftover children when it ends.
