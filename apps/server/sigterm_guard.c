#define _GNU_SOURCE
#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <poll.h>
#include <stdatomic.h>
#include <stddef.h>
#include <stdint.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#ifdef __linux__
#include <pthread.h>
#include <sched.h>
#include <sys/eventfd.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#endif

/*
 * Dedicated page-locked, zero-allocation SIGTERM/SIGINT guard thread for Linux
 * cgroup v2 memory.high throttling.
 *
 * Under Linux cgroup v2 memory.high pressure, any thread that takes a page fault
 * (including a filemap fault on reclaimed .text pages) or allocates memory while
 * memory.current > memory.high is placed into uninterruptible-by-SIGTERM
 * TASK_KILLABLE sleep inside __mem_cgroup_handle_over_high() for up to 2 seconds.
 *
 * Running this watcher on its own OS pthread outside Blood's PoolTasks scheduler:
 *   1. Consumes zero PoolTasks runnable tokens (safe on 1-vCPU guests).
 *   2. Pins its ~24 KiB of code, state, and active stack frame with mlock().
 *   3. Blocks indefinitely in inline SYS_ppoll on (signalfd, eventfd) with zero
 *      libc/PLT/heap calls in the hot path, guaranteeing <=36 ms clean SIGTERM exit.
 */

struct SanguineGuardState {
    _Atomic int shutdown_requested;
    _Atomic int boot_done;
    _Atomic int stop_requested;
    _Atomic int ready;
    int sig_fd;
    int wake_fd;
    int thread_started;
    size_t page_size;
    size_t shutdown_line_len;
    char shutdown_line[256];
#ifdef __linux__
    pthread_t tid;
#endif
};

static struct SanguineGuardState g_guard __attribute__((aligned(4096))) = {
    .sig_fd = -1,
    .wake_fd = -1,
    .thread_started = 0,
    .page_size = 4096u,
};

#ifdef __linux__

extern const char __start_sanguine_sigterm_text[];
extern const char __stop_sanguine_sigterm_text[];

static inline __attribute__((always_inline)) long raw_syscall1(long nr, long a1) {
#if defined(__x86_64__)
    long ret;
    __asm__ volatile("syscall"
                     : "=a"(ret)
                     : "a"(nr), "D"(a1)
                     : "rcx", "r11", "memory");
    return ret;
#elif defined(__aarch64__)
    register long x8 __asm__("x8") = nr;
    register long x0 __asm__("x0") = a1;
    __asm__ volatile("svc #0" : "+r"(x0) : "r"(x8) : "memory");
    return x0;
#else
    return syscall(nr, a1);
#endif
}

static inline __attribute__((always_inline)) long raw_syscall2(long nr, long a1, long a2) {
#if defined(__x86_64__)
    long ret;
    __asm__ volatile("syscall"
                     : "=a"(ret)
                     : "a"(nr), "D"(a1), "S"(a2)
                     : "rcx", "r11", "memory");
    return ret;
#elif defined(__aarch64__)
    register long x8 __asm__("x8") = nr;
    register long x0 __asm__("x0") = a1;
    register long x1 __asm__("x1") = a2;
    __asm__ volatile("svc #0" : "+r"(x0) : "r"(x8), "r"(x1) : "memory");
    return x0;
#else
    return syscall(nr, a1, a2);
#endif
}

static inline __attribute__((always_inline)) long raw_syscall3(
    long nr, long a1, long a2, long a3) {
#if defined(__x86_64__)
    long ret;
    __asm__ volatile("syscall"
                     : "=a"(ret)
                     : "a"(nr), "D"(a1), "S"(a2), "d"(a3)
                     : "rcx", "r11", "memory");
    return ret;
#elif defined(__aarch64__)
    register long x8 __asm__("x8") = nr;
    register long x0 __asm__("x0") = a1;
    register long x1 __asm__("x1") = a2;
    register long x2 __asm__("x2") = a3;
    __asm__ volatile("svc #0" : "+r"(x0) : "r"(x8), "r"(x1), "r"(x2) : "memory");
    return x0;
#else
    return syscall(nr, a1, a2, a3);
#endif
}

static inline __attribute__((always_inline)) long raw_syscall5(
    long nr, long a1, long a2, long a3, long a4, long a5) {
#if defined(__x86_64__)
    long ret;
    register long r10 __asm__("r10") = a4;
    register long r8 __asm__("r8") = a5;
    __asm__ volatile("syscall"
                     : "=a"(ret)
                     : "a"(nr), "D"(a1), "S"(a2), "d"(a3), "r"(r10), "r"(r8)
                     : "rcx", "r11", "memory");
    return ret;
#elif defined(__aarch64__)
    register long x8 __asm__("x8") = nr;
    register long x0 __asm__("x0") = a1;
    register long x1 __asm__("x1") = a2;
    register long x2 __asm__("x2") = a3;
    register long x3 __asm__("x3") = a4;
    register long x4 __asm__("x4") = a5;
    __asm__ volatile("svc #0"
                     : "+r"(x0)
                     : "r"(x8), "r"(x1), "r"(x2), "r"(x3), "r"(x4)
                     : "memory");
    return x0;
#else
    return syscall(nr, a1, a2, a3, a4, a5);
#endif
}

static void lock_range_best_effort(uintptr_t start, uintptr_t end, size_t page_sz) {
    if (page_sz == 0 || end <= start) {
        return;
    }
    uintptr_t mask = (uintptr_t)(page_sz - 1);
    uintptr_t lo = start & ~mask;
    uintptr_t hi = (end + mask) & ~mask;
    if (hi > lo) {
        (void)mlock((const void *)lo, (size_t)(hi - lo));
    }
}

__attribute__((noinline, section("sanguine_sigterm_text")))
#if defined(__has_attribute)
#if __has_attribute(no_stack_protector)
__attribute__((no_stack_protector))
#endif
#endif
static void *guard_thread_main(void *arg) {
    (void)arg;

    struct {
        volatile unsigned char pad[16384];
        unsigned char siginfo_buf[128];
        struct pollfd fds[2];
        struct timespec ts;
        struct timespec start_ts;
        struct timespec now_ts;
        uint64_t drain_val;
    } frame;

    frame.pad[0] = 0;
    frame.pad[4096] = 0;
    frame.pad[8192] = 0;
    frame.pad[12288] = 0;
    frame.pad[sizeof(frame.pad) - 1] = 0;
    frame.siginfo_buf[0] = 0;
    frame.siginfo_buf[sizeof(frame.siginfo_buf) - 1] = 0;
    frame.fds[0].fd = -1;
    frame.fds[1].fd = -1;
    frame.ts.tv_sec = 0;
    frame.ts.tv_nsec = 0;
    frame.start_ts.tv_sec = 0;
    frame.start_ts.tv_nsec = 0;
    frame.now_ts.tv_sec = 0;
    frame.now_ts.tv_nsec = 0;
    frame.drain_val = 0;

    size_t ps = g_guard.page_size;
    if (ps == 0) {
        ps = 4096u;
    }
    uintptr_t mask = (uintptr_t)(ps - 1);
    uintptr_t sp_lo = ((uintptr_t)&frame) & ~mask;
    uintptr_t sp_hi = (((uintptr_t)&frame + sizeof(frame)) + mask) & ~mask;
    if (sp_hi > sp_lo) {
        (void)raw_syscall2(SYS_mlock, (long)sp_lo, (long)(sp_hi - sp_lo));
    }

    int sig_fd = g_guard.sig_fd;
    int wake_fd = g_guard.wake_fd;
    atomic_store_explicit(&g_guard.ready, 1, memory_order_release);

    int got_signal = 0;
    for (;;) {
        if (atomic_load_explicit(&g_guard.stop_requested, memory_order_acquire) != 0) {
            break;
        }

        frame.fds[0].fd = sig_fd;
        frame.fds[0].events = POLLIN;
        frame.fds[0].revents = 0;
        frame.fds[1].fd = wake_fd;
        frame.fds[1].events = POLLIN;
        frame.fds[1].revents = 0;

        nfds_t nfds = (wake_fd >= 0) ? 2u : 1u;
        long prc = raw_syscall5(SYS_ppoll, (long)frame.fds, (long)nfds, 0, 0, 8);
        if (prc == -EINTR) {
            continue;
        }
        if (prc < 0) {
            break;
        }

        if ((frame.fds[0].revents & POLLIN) != 0) {
            long sr = raw_syscall3(
                SYS_read,
                (long)sig_fd,
                (long)frame.siginfo_buf,
                (long)sizeof(frame.siginfo_buf));
            if (sr > 0) {
                got_signal = 1;
                break;
            }
        }

        if (atomic_load_explicit(&g_guard.stop_requested, memory_order_acquire) != 0) {
            break;
        }

        if (wake_fd >= 0 && (frame.fds[1].revents & POLLIN) != 0) {
            (void)raw_syscall3(
                SYS_read, (long)wake_fd, (long)&frame.drain_val, (long)sizeof(frame.drain_val));
        }
    }

    if (!got_signal) {
        return NULL;
    }

    atomic_store_explicit(&g_guard.shutdown_requested, 1, memory_order_release);

    /*
     * Wait up to 36 ms in a single SYS_ppoll on wake_fd instead of 18x
     * SYS_nanosleep(2ms): under heavy 1-vCPU runqueue contention (e.g.
     * simultaneous node reboots after power_loss), 18 separate wakeups pay
     * CFS scheduling latency 18 times (~30 ms each -> >500 ms SIGKILL).
     * A single relative ppoll timeout pays wakeup latency once, wakes
     * immediately when sanguine_sigterm_guard_stop() sets boot_done and
     * writes wake_fd, uses the kernel's monotonic hrtimer (immune to
     * CLOCK_REALTIME clock_jump), and bounds EINTR retries via CLOCK_MONOTONIC.
     */
    const int64_t drain_budget_ns = 36000000LL;
    int64_t rem_ns = drain_budget_ns;
#ifdef SYS_clock_gettime
    int have_mono = (raw_syscall2(SYS_clock_gettime, CLOCK_MONOTONIC, (long)&frame.start_ts) == 0);
#endif
    for (int attempt = 0; attempt < 4 && rem_ns > 0; attempt++) {
        if (atomic_load_explicit(&g_guard.boot_done, memory_order_acquire) != 0) {
            break;
        }
        frame.ts.tv_sec = 0;
        frame.ts.tv_nsec = (long)rem_ns;
        long wrc;
        if (wake_fd >= 0) {
            frame.fds[0].fd = wake_fd;
            frame.fds[0].events = POLLIN;
            frame.fds[0].revents = 0;
            wrc = raw_syscall5(SYS_ppoll, (long)frame.fds, 1, (long)&frame.ts, 0, 8);
        } else {
            wrc = raw_syscall2(SYS_nanosleep, (long)&frame.ts, 0);
        }
        if (atomic_load_explicit(&g_guard.boot_done, memory_order_acquire) != 0) {
            break;
        }
        if (wrc != -EINTR) {
            break;
        }
#ifdef SYS_clock_gettime
        if (!have_mono ||
            raw_syscall2(SYS_clock_gettime, CLOCK_MONOTONIC, (long)&frame.now_ts) != 0) {
            break;
        }
        int64_t elapsed_ns = (int64_t)(frame.now_ts.tv_sec - frame.start_ts.tv_sec) * 1000000000LL
            + (int64_t)(frame.now_ts.tv_nsec - frame.start_ts.tv_nsec);
        if (elapsed_ns < 0 || elapsed_ns >= drain_budget_ns) {
            break;
        }
        rem_ns = drain_budget_ns - elapsed_ns;
#else
        break;
#endif
    }

    size_t off = 0;
    size_t total = g_guard.shutdown_line_len;
    while (off < total) {
        long w = raw_syscall3(
            SYS_write, 2, (long)(g_guard.shutdown_line + off), (long)(total - off));
        if (w > 0) {
            off += (size_t)w;
        } else if (w == -EINTR) {
            continue;
        } else {
            break;
        }
    }

    (void)raw_syscall1(SYS_exit_group, 0);
    for (;;) {
        (void)raw_syscall1(SYS_exit_group, 0);
    }
}

#endif /* __linux__ */

int32_t sanguine_sigterm_guard_start(int32_t sig_fd, const uint8_t *line, size_t line_len) {
    atomic_store_explicit(&g_guard.shutdown_requested, 0, memory_order_release);
    atomic_store_explicit(&g_guard.boot_done, 0, memory_order_release);
    atomic_store_explicit(&g_guard.stop_requested, 0, memory_order_release);
    atomic_store_explicit(&g_guard.ready, 0, memory_order_release);

    size_t copy_len = line_len;
    if (copy_len > sizeof(g_guard.shutdown_line)) {
        copy_len = sizeof(g_guard.shutdown_line);
    }
    for (size_t i = 0; i < copy_len; i++) {
        g_guard.shutdown_line[i] = (char)line[i];
    }
    g_guard.shutdown_line_len = copy_len;

#ifdef __linux__
    if (sig_fd < 0 || g_guard.thread_started) {
        return -1;
    }

    long ps = sysconf(_SC_PAGESIZE);
    g_guard.page_size = (ps > 0) ? (size_t)ps : 4096u;

    int efd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (efd < 0) {
        return -1;
    }
    g_guard.sig_fd = sig_fd;
    g_guard.wake_fd = efd;

    lock_range_best_effort(
        (uintptr_t)&g_guard,
        (uintptr_t)&g_guard + sizeof(g_guard),
        g_guard.page_size);
    lock_range_best_effort(
        (uintptr_t)__start_sanguine_sigterm_text,
        (uintptr_t)__stop_sanguine_sigterm_text,
        g_guard.page_size);

    pthread_attr_t attr;
    int attr_ok = (pthread_attr_init(&attr) == 0);
    if (attr_ok) {
        (void)pthread_attr_setstacksize(&attr, 131072u);
    }

    int rc = pthread_create(&g_guard.tid, attr_ok ? &attr : NULL, guard_thread_main, NULL);
    if (attr_ok) {
        (void)pthread_attr_destroy(&attr);
    }
    if (rc != 0) {
        close(efd);
        g_guard.sig_fd = -1;
        g_guard.wake_fd = -1;
        return -1;
    }

    g_guard.thread_started = 1;
    /* Wait briefly for the guard thread to mlock its stack frame and enter SYS_ppoll. */
    for (int i = 0; i < 200; i++) {
        if (atomic_load_explicit(&g_guard.ready, memory_order_acquire) != 0) {
            break;
        }
        (void)sched_yield();
    }
    return 0;
#else
    (void)sig_fd;
    return -1;
#endif
}

void sanguine_sigterm_guard_stop(void) {
#ifdef __linux__
    if (!g_guard.thread_started) {
        return;
    }
    atomic_store_explicit(&g_guard.boot_done, 1, memory_order_release);
    if (atomic_load_explicit(&g_guard.shutdown_requested, memory_order_acquire) == 0) {
        atomic_store_explicit(&g_guard.stop_requested, 1, memory_order_release);
    }
    if (g_guard.wake_fd >= 0) {
        uint64_t one = 1;
        (void)write(g_guard.wake_fd, &one, sizeof(one));
    }
    (void)pthread_join(g_guard.tid, NULL);
    g_guard.thread_started = 0;
    if (g_guard.wake_fd >= 0) {
        close(g_guard.wake_fd);
        g_guard.wake_fd = -1;
    }
    g_guard.sig_fd = -1;
#endif
}

int32_t sanguine_sigterm_guard_is_shutdown(void) {
    return (int32_t)atomic_load_explicit(&g_guard.shutdown_requested, memory_order_acquire);
}

int32_t sanguine_peer_ip(int32_t fd, uint8_t *buf, size_t cap) {
    if (fd < 0 || buf == NULL || cap == 0) {
        return 0;
    }
    struct sockaddr_storage ss;
    socklen_t len = (socklen_t)sizeof(ss);
    if (getpeername((int)fd, (struct sockaddr *)&ss, &len) != 0) {
        return 0;
    }
    char tmp[INET6_ADDRSTRLEN];
    const char *res = NULL;
    if (ss.ss_family == AF_INET) {
        const struct sockaddr_in *sin = (const struct sockaddr_in *)&ss;
        res = inet_ntop(AF_INET, &sin->sin_addr, tmp, sizeof(tmp));
    } else if (ss.ss_family == AF_INET6) {
        const struct sockaddr_in6 *sin6 = (const struct sockaddr_in6 *)&ss;
        if (IN6_IS_ADDR_V4MAPPED(&sin6->sin6_addr)) {
            struct in_addr v4;
            memcpy(&v4, sin6->sin6_addr.s6_addr + 12, sizeof(v4));
            res = inet_ntop(AF_INET, &v4, tmp, sizeof(tmp));
        } else {
            res = inet_ntop(AF_INET6, &sin6->sin6_addr, tmp, sizeof(tmp));
        }
    }
    if (res == NULL) {
        return 0;
    }
    size_t n = strlen(tmp);
    if (n == 0 || n > cap) {
        return 0;
    }
    memcpy(buf, tmp, n);
    return (int32_t)n;
}
