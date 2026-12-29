// child.c: the scripted child process the gate runs under the library. Built by harness.py with cc.
//
//   child REC OP...
//
// Runs OPs in order. Events go to the file REC, one line per write:
//   <event> <pid> <pgid> <nanoseconds since 1970>
// Every process kills itself after 40 seconds, so nothing outlives a broken library for long.
//
//   rec:NAME       record an event                 trap:SIG   on SIG record "sigSIG" and carry on
//   ignore:SIG     ignore SIG                      await:MS   wait until a trapped signal, or MS
//   sleep:MS       sleep, whatever signals come    beat:MS    sleep, recording "beat" every 5 ms
//   out:TEXT       write TEXT to stdout            err:TEXT   write TEXT to stderr
//   cat:FILE:N:M   write FILE in N-byte writes. M is o (stdout), e (stderr) or x (turn about)
//   flood:MS       write 1 KB to stdout about every millisecond for MS
//   close          close stdout and stderr         stdin      record "eof", "data" or "blocked"
//   env:NAME  cwd  argv:END  pgrp   record a value. argv records the args up to END, one a line
//   [ ... ]        fork a child that runs the ops in the brackets and then exits 0; go on once it says
//                  ready (or ends)
//   ready          see [
//   hop:MS:N       for MS, keep moving: fork every N ms and let the child carry on, so the group always has a
//                  process being born. Stops when the file REC.stop appears
//   watch          until the parent is gone, record "stall=MS" whenever a 10 ms sleep, or starting and
//                  ending a process, takes over 60 ms longer than it should
//   exit:N         exit with N                     die:SIG    kill this process with SIG
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

static int rec = -1, ready_fd = -1;
static volatile sig_atomic_t got;

static long long now(void) {
    struct timespec t;
    clock_gettime(CLOCK_REALTIME, &t);
    return t.tv_sec * 1000000000LL + t.tv_nsec;
}

static char *put_num(char *p, long long n) {
    char d[24];
    int k = 0;
    do d[k++] = '0' + n % 10; while (n /= 10);
    while (k) *p++ = d[--k];
    return p;
}

// Safe in a signal handler: one write, no stdio.
static void record(const char *name) {
    char line[1200], *p = line;
    long long t = now();
    size_t n = strlen(name);
    if (n > 1000) n = 1000;
    memcpy(p, name, n);
    p += n;
    *p++ = ' ', p = put_num(p, getpid());
    *p++ = ' ', p = put_num(p, getpgrp());
    *p++ = ' ', p = put_num(p, t);
    *p++ = '\n';
    if (write(rec, line, p - line) < 0) _exit(98);
}

static void on_signal(int sig) {
    int saved = errno;
    char name[16] = "sig";
    *put_num(name + 3, sig) = 0;
    record(name);
    got = 1;
    errno = saved;
}

static void pause_ms(long long ms, int until_signal, int beat) {
    long long end = now() + ms * 1000000, left;
    while ((left = end - now()) > 0 && !(until_signal && got)) {
        if (beat) record("beat");
        long long step = beat || until_signal ? 5000000 : left;
        if (step > left) step = left;
        struct timespec t = {step / 1000000000, step % 1000000000};
        nanosleep(&t, NULL);
    }
}

static void put_all(int fd, const char *p, size_t n) {
    while (n) {
        ssize_t k = write(fd, p, n);
        if (k < 0 && errno == EINTR) continue;
        if (k <= 0) {
            record("writefail");
            _exit(97);
        }
        p += k, n -= k;
    }
}

static void cat(char *spec) {
    char *path = strtok(spec, ":"), *size = strtok(NULL, ":"), *mode = strtok(NULL, ":");
    size_t chunk = strtoul(size, NULL, 10);
    char *buf = malloc(chunk);
    int fd = open(path, O_RDONLY), turn = 0;
    if (fd < 0) _exit(96);
    for (ssize_t n; (n = read(fd, buf, chunk)) > 0; turn ^= 1)
        put_all(*mode == 'e' || (*mode == 'x' && turn) ? 2 : 1, buf, n);
    close(fd);
    free(buf);
}

static void flood(long long ms) {
    char kb[1024];
    memset(kb, 'f', sizeof kb);
    struct timespec t = {0, 1000000};
    for (long long end = now() + ms * 1000000; now() < end; nanosleep(&t, NULL)) put_all(1, kb, sizeof kb);
}

static void check_stdin(void) {
    struct pollfd p = {0, POLLIN, 0};
    char c;
    if (poll(&p, 1, 1500) == 0) record("blocked");
    else record(read(0, &c, 1) > 0 ? "data" : "eof");
}

static void text(const char *key, const char *value) {
    char line[1100];
    snprintf(line, sizeof line, "%s=%s", key, value ? value : "(unset)");
    record(line);
}

static int value_of(const char *op) { return atoi(strchr(op, ':') + 1); }

static void hop(const char *stop, char *spec) {
    long long end = now() + atoll(spec) * 1000000, gap = atoll(strchr(spec, ':') + 1);
    while (now() < end && access(stop, F_OK) != 0) {
        pause_ms(gap, 0, 0);
        pid_t pid = fork();
        if (pid > 0) {
            pause_ms(3 * gap, 0, 0);
            _exit(0);
        }
        if (pid == 0) alarm(40), record("start");
    }
    _exit(0);
}

static void stalled(long long since, long long fair) {
    char name[40];
    long long ms = (now() - since) / 1000000;
    if (ms <= fair + 60) return;
    snprintf(name, sizeof name, "stall=%lld", ms);
    record(name);
}

static void watch(char *self) {
    alarm(0);
    for (int i = 0; getppid() != 1; i++) {
        long long t = now();
        pause_ms(10, 0, 0);
        stalled(t, 10);
        if (i % 10) continue;
        t = now();
        pid_t pid = fork();
        if (pid == 0) {
            execl(self, self, "/dev/null", "exit:0", (char *)NULL);
            _exit(89);
        }
        if (pid > 0) waitpid(pid, NULL, 0);
        stalled(t, 10);
    }
}

static char **skip(char **op) {  // op is just past a "["; returns just past its "]"
    for (int depth = 1; *op; op++) {
        if (!strcmp(*op, "[")) depth++;
        if (!strcmp(*op, "]") && !--depth) return op + 1;
    }
    _exit(95);
}

int main(int argc, char **argv) {
    (void)argc;
    signal(SIGALRM, SIG_DFL);
    alarm(40);
    rec = open(argv[1], O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
    if (rec < 0) _exit(94);
    record("start");
    char arg[4096];
    for (char **op = argv + 2; *op; op++) {
        strlcpy(arg, *op, sizeof arg);
        char *val = strchr(arg, ':');
        val = val ? val + 1 : arg + strlen(arg);
#define IS(name) (!strncmp(arg, name, strlen(name)))
        if (!strcmp(arg, "[")) {
            int p[2];
            char c;
            if (pipe(p)) _exit(93);
            for (int i = 0; i < 2; i++) {  // out of the way of 1 and 2, which "close" closes
                int high = fcntl(p[i], F_DUPFD, 20);
                close(p[i]);
                p[i] = high;
            }
            pid_t pid = fork();
            if (pid < 0) {
                record("forkfail");
                _exit(92);
            }
            if (pid == 0) {
                close(p[0]);
                if (ready_fd >= 0) close(ready_fd);
                ready_fd = p[1];
                got = 0;
                alarm(40);
                record("start");
                continue;
            }
            close(p[1]);
            while (read(p[0], &c, 1) < 0 && errno == EINTR) {}
            close(p[0]);
            op = skip(op + 1) - 1;
        } else if (!strcmp(arg, "]")) {
            _exit(0);
        } else if (IS("ready")) {
            record("ready");
            close(ready_fd);
            ready_fd = -1;
        } else if (IS("rec:")) record(val);
        else if (IS("ignore:")) signal(atoi(val), SIG_IGN);
        else if (IS("trap:")) {
            struct sigaction a = {.sa_handler = on_signal, .sa_flags = SA_RESTART};
            sigaction(atoi(val), &a, NULL);
        } else if (IS("sleep:")) pause_ms(atoll(val), 0, 0);
        else if (IS("await:")) pause_ms(atoll(val), 1, 0);
        else if (IS("beat:")) pause_ms(atoll(val), 0, 1);
        else if (IS("out:")) put_all(1, val, strlen(val));
        else if (IS("err:")) put_all(2, val, strlen(val));
        else if (IS("flood:")) flood(atoll(val));
        else if (IS("cat:")) cat(val);
        else if (IS("hop:")) {
            char stop[2048];
            snprintf(stop, sizeof stop, "%s.stop", argv[1]);
            hop(stop, val);
        }
        else if (IS("watch")) watch(argv[0]);
        else if (IS("close")) close(1), close(2);
        else if (IS("stdin")) check_stdin();
        else if (IS("env:")) text(val, getenv(val));
        else if (IS("cwd")) text("cwd", getcwd(arg, sizeof arg));
        else if (IS("argv:")) {
            for (op++; *op && strcmp(*op, val); op++) text("arg", *op);
            if (!*op) _exit(91);
        } else if (IS("exit:")) {
            record("end");
            _exit(value_of(arg));
        } else if (IS("die:")) {
            int sig = value_of(arg);
            sigset_t none;
            sigemptyset(&none);
            signal(sig, SIG_DFL);
            sigprocmask(SIG_SETMASK, &none, NULL);
            record("end");
            kill(getpid(), sig);
            pause();
        } else _exit(90);
    }
    record("end");
    return 0;
}
