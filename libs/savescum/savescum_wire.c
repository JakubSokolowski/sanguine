#define _GNU_SOURCE
#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>
#if defined(__linux__) || defined(__APPLE__)
#include <execinfo.h>
#endif
#if defined(__linux__)
#include <elf.h>
#include <link.h>
#endif
#if defined(__APPLE__)
#include <mach-o/dyld.h>
#include <mach-o/loader.h>
#endif

/*
 * Savescum Assertions v2 C11 POSIX wire transport for Blood SUT SDK (`sdk/blood`).
 *
 * Strictly adheres to the SUT capability boundary:
 *   - Preferred transport: `/run/savescum/sdk.sock` (`SAVESCUM_SDK_SOCK`), newline-delimited
 *     JSON with 5s send/recv timeouts and `MSG_NOSIGNAL` so a hung or disconnected supervisor
 *     never blocks SUT threads forever or kills the process with SIGPIPE.
 *   - Fallback transport: `/dev/savescum` (`SAVESCUM_CHANNEL_PATH`), DMA-framed single write(2)
 *     used ONLY on transport/connect failure (NEVER on supervisor semantic `err` replies).
 *   - Separate lock (`g_rng_mu`) for `/dev/savescum-fault-rng` so socket I/O cannot block buggify.
 *   - Built-in pass deduplication table (boolean passes, bound margins, bitmask vectors) matching
 *     `sdk/ts` so hot-path Raft/storage checks stay zero-overhead after first pass.
 *   - Full `buggify` parity with `sdk/ts`: per-site 50% swarm coin flip, unconditional RNG draw
 *     before override checks (keeps snapshot minimization in phase), 64 KiB looped `/dev/savescum-config`
 *     reads, and `buggify_enable` / `buggify_disable` / `fault_suppress_all` overrides.
 *   - Outside Savescum guests: atomic-int fast-path returns immediately with zero syscalls.
 *   - Never reads `/dev/savescum-choice` and never emits `sdk setup_complete`.
 */

#define SAVESCUM_MAX_RECORD_BYTES 16384u
#define SAVESCUM_MAX_CONFIG_BYTES 65536u
#define SAVESCUM_SOCK_TIMEOUT_SEC 5
#define SAVESCUM_DEFAULT_SOCK_PATH "/run/savescum/sdk.sock"
#define SAVESCUM_DEFAULT_CHANNEL_PATH "/dev/savescum"
#define SAVESCUM_DEFAULT_FAULT_RNG_PATH "/dev/savescum-fault-rng"
#define SAVESCUM_DEFAULT_CONFIG_PATH "/dev/savescum-config"

#define SAVESCUM_EMIT_OK 1
#define SAVESCUM_EMIT_DROPPED 0
#define SAVESCUM_EMIT_TOO_LARGE -1
#define SAVESCUM_EMIT_REJECTED -2

#define SAVESCUM_MAX_DEDUP_ENTRIES 4096u
#define SAVESCUM_MAX_SWARM_SITES 1024u
#define SAVESCUM_SOCK_BACKOFF_NS (30ULL * 1000000000ULL)

/* 0 = uninitialized, 1 = inactive (no-op), 2 = active */
static _Atomic int g_state = 0;
static _Atomic uint64_t g_sock_backoff_until_ns = 0;
static pthread_mutex_t g_sock_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t g_rng_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_mutex_t g_dedup_mu = PTHREAD_MUTEX_INITIALIZER;

static int g_sock_fd = -1;
static int g_chan_fd = -1;
static int g_fault_rng_fd = -1;
static char g_sock_path[256] = SAVESCUM_DEFAULT_SOCK_PATH;
static char g_chan_path[256] = SAVESCUM_DEFAULT_CHANNEL_PATH;
static char g_fault_rng_path[256] = SAVESCUM_DEFAULT_FAULT_RNG_PATH;
static char g_config_path[256] = SAVESCUM_DEFAULT_CONFIG_PATH;
static int g_sock_timeout_ms = SAVESCUM_SOCK_TIMEOUT_SEC * 1000;

/* Pass dedup entry keyed by dual 64-bit hashes + exact key length (avoids 191-byte truncation collisions). */
typedef struct {
    uint64_t hash1;
    uint64_t hash2;
    size_t key_len;
    uint8_t used;
    uint8_t has_margin;
    int64_t best_margin;
} dedup_entry_t;

static dedup_entry_t g_dedup[SAVESCUM_MAX_DEDUP_ENTRIES];
static size_t g_dedup_count = 0;

/* Per-site swarm coin-flip cache for `buggify`. */
typedef struct {
    uint8_t used;
    uint8_t enabled;
    char site[128];
} swarm_site_t;

static swarm_site_t g_swarm_sites[SAVESCUM_MAX_SWARM_SITES];
static size_t g_swarm_site_count = 0;

static uint64_t monotonic_now_ns(void) {
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0) {
        return 0;
    }
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

static uint64_t fnv1a64(const uint8_t *s, size_t len) {
    uint64_t h = 14695981039346656037ULL;
    for (size_t i = 0; i < len; i++) {
        h ^= s[i];
        h *= 1099511628211ULL;
    }
    return h;
}

static uint64_t fnv1a64_alt(const uint8_t *s, size_t len) {
    uint64_t h = 0x9e3779b97f4a7c15ULL ^ (uint64_t)len;
    for (size_t i = len; i > 0; i--) {
        h ^= (uint64_t)s[i - 1] + 0x517cc1b727220a95ULL;
        h *= 0xbf58476d1ce4e5b9ULL;
        h ^= h >> 31;
    }
    return h;
}

static int path_exists(const char *p) {
    struct stat st;
    return p && *p && stat(p, &st) == 0;
}

static void copy_env_or_default(char *dst, size_t dst_len, const char *env_name, const char *fallback) {
    const char *v = getenv(env_name);
    if (!v || !*v) {
        v = fallback;
    }
    snprintf(dst, dst_len, "%s", v);
}

static int connect_unix_sock(const char *path) {
    if (!path || !*path) {
        return -1;
    }
#ifdef SOCK_CLOEXEC
    int fd = socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
#else
    int fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (fd >= 0) {
        (void)fcntl(fd, F_SETFD, FD_CLOEXEC);
    }
#endif
    if (fd < 0) {
        return -1;
    }
#ifdef SO_NOSIGPIPE
    int one = 1;
    (void)setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one));
#endif
    struct timeval tv;
    tv.tv_sec = g_sock_timeout_ms / 1000;
    tv.tv_usec = (g_sock_timeout_ms % 1000) * 1000;
    (void)setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    (void)setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

    struct sockaddr_un addr;
    memset(&addr, 0, sizeof(addr));
    addr.sun_family = AF_UNIX;
    if (strlen(path) >= sizeof(addr.sun_path)) {
        close(fd);
        return -1;
    }
    snprintf(addr.sun_path, sizeof(addr.sun_path), "%s", path);
    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        close(fd);
        return -1;
    }
    return fd;
}

static int ensure_initialized(void) {
    int st = atomic_load_explicit(&g_state, memory_order_acquire);
    if (st != 0) {
        return st == 2;
    }
    pthread_mutex_lock(&g_sock_mu);
    st = atomic_load_explicit(&g_state, memory_order_relaxed);
    if (st == 0) {
        copy_env_or_default(g_sock_path, sizeof(g_sock_path), "SAVESCUM_SDK_SOCK", SAVESCUM_DEFAULT_SOCK_PATH);
        copy_env_or_default(g_chan_path, sizeof(g_chan_path), "SAVESCUM_CHANNEL_PATH", SAVESCUM_DEFAULT_CHANNEL_PATH);
        copy_env_or_default(g_fault_rng_path, sizeof(g_fault_rng_path), "SAVESCUM_FAULT_RNG_PATH", SAVESCUM_DEFAULT_FAULT_RNG_PATH);
        copy_env_or_default(g_config_path, sizeof(g_config_path), "SAVESCUM_CONFIG_PATH", SAVESCUM_DEFAULT_CONFIG_PATH);

        const char *to_env = getenv("SAVESCUM_SDK_TIMEOUT_MS");
        if (to_env && *to_env) {
            long parsed = strtol(to_env, NULL, 10);
            if (parsed >= 50 && parsed <= 60000) {
                g_sock_timeout_ms = (int)parsed;
            }
        } else {
            g_sock_timeout_ms = SAVESCUM_SOCK_TIMEOUT_SEC * 1000;
        }

        if (path_exists(g_sock_path) || path_exists(g_chan_path)) {
            st = 2;
        } else {
            st = 1;
        }
        atomic_store_explicit(&g_state, st, memory_order_release);
    }
    pthread_mutex_unlock(&g_sock_mu);
    return st == 2;
}

int32_t savescum_wire_is_active(void) {
    return ensure_initialized() ? 1 : 0;
}

static int send_all_sock(int fd, const uint8_t *buf, size_t len) {
    size_t off = 0;
#ifdef MSG_NOSIGNAL
    int flags = MSG_NOSIGNAL;
#else
    int flags = 0;
#endif
    while (off < len) {
        ssize_t n = send(fd, buf + off, len - off, flags);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return -1;
        }
        if (n == 0) {
            return -1;
        }
        off += (size_t)n;
    }
    return 0;
}

/*
 * Reads one reply line from `compose-supervisor`:
 *   returns  0 on `ok`
 *   returns  1 on semantic `err` (connection is healthy; payload was rejected)
 *   returns -1 on I/O error, EOF, or socket timeout
 */
static int read_reply_line(int fd) {
    char buf[256];
    size_t used = 0;
    while (used < sizeof(buf) - 1) {
        ssize_t n = recv(fd, buf + used, 1, 0);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return -1;
        }
        if (n == 0) {
            return -1;
        }
        if (buf[used] == '\n') {
            buf[used] = '\0';
            if (strncmp(buf, "ok", 2) == 0 && (buf[2] == '\0' || buf[2] == ' ' || buf[2] == '\r')) {
                return 0;
            }
            if (strncmp(buf, "err", 3) == 0) {
                return 1;
            }
            return -1;
        }
        used++;
    }
    /* Drain remainder of overlong reply line before checking prefix. */
    char ch = 0;
    while (recv(fd, &ch, 1, 0) == 1 && ch != '\n') {
    }
    buf[sizeof(buf) - 1] = '\0';
    return strncmp(buf, "ok", 2) == 0 ? 0 : 1;
}

/*
 * Returns:
 *   0 on ok
 *   1 on semantic `err` reply from supervisor (do NOT retry or fall back to raw channel!)
 *  -1 on transport failure / timeout (caller may fall back to `/dev/savescum`)
 */
static int emit_via_unix_sock_locked(const uint8_t *data, size_t len) {
    uint64_t backoff_until = atomic_load_explicit(&g_sock_backoff_until_ns, memory_order_acquire);
    if (backoff_until != 0 && monotonic_now_ns() < backoff_until) {
        return -1;
    }
    for (int attempt = 0; attempt < 2; attempt++) {
        int fresh = 0;
        if (g_sock_fd < 0) {
            errno = 0;
            g_sock_fd = connect_unix_sock(g_sock_path);
            if (g_sock_fd < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK || errno == ETIMEDOUT) {
                    atomic_store_explicit(
                        &g_sock_backoff_until_ns,
                        monotonic_now_ns() + SAVESCUM_SOCK_BACKOFF_NS,
                        memory_order_release
                    );
                }
                return -1;
            }
            fresh = 1;
        }
        errno = 0;
        if (send_all_sock(g_sock_fd, data, len) == 0) {
            errno = 0;
            int rep = read_reply_line(g_sock_fd);
            if (rep == 0) {
                atomic_store_explicit(&g_sock_backoff_until_ns, 0, memory_order_release);
                return 0;
            }
            if (rep == 1) {
                return 1;
            }
            int timed_out = (errno == EAGAIN || errno == EWOULDBLOCK);
            close(g_sock_fd);
            g_sock_fd = -1;
            if (timed_out || fresh) {
                /* Do not resend on a reply timeout (prevents duplicate sends & multi-thread stalls, M4). */
                if (timed_out) {
                    atomic_store_explicit(
                        &g_sock_backoff_until_ns,
                        monotonic_now_ns() + SAVESCUM_SOCK_BACKOFF_NS,
                        memory_order_release
                    );
                }
                return -1;
            }
            continue;
        }
        int send_timed_out = (errno == EAGAIN || errno == EWOULDBLOCK);
        close(g_sock_fd);
        g_sock_fd = -1;
        if (send_timed_out) {
            atomic_store_explicit(
                &g_sock_backoff_until_ns,
                monotonic_now_ns() + SAVESCUM_SOCK_BACKOFF_NS,
                memory_order_release
            );
            return -1;
        }
        if (fresh) {
            return -1;
        }
    }
    return -1;
}

static int emit_via_channel_locked(const uint8_t *data, size_t len, int is_define) {
    if (g_chan_fd < 0) {
        g_chan_fd = open(g_chan_path, O_WRONLY | O_CLOEXEC);
        if (g_chan_fd < 0) {
            return -1;
        }
    }
    /* DMA-framed single write(2) with `sdk define ` or `sdk assert ` prefix when payload is JSON. */
    uint8_t frame[SAVESCUM_MAX_RECORD_BYTES];
    size_t total = 0;
    if (len > 0 && data[0] == '{') {
        const char *prefix = is_define ? "sdk define " : "sdk assert ";
        size_t plen = strlen(prefix);
        if (plen + len > sizeof(frame)) {
            return -1;
        }
        memcpy(frame, prefix, plen);
        memcpy(frame + plen, data, len);
        total = plen + len;
    } else {
        if (len > sizeof(frame)) {
            return -1;
        }
        memcpy(frame, data, len);
        total = len;
    }
    ssize_t n = write(g_chan_fd, frame, total);
    if (n == (ssize_t)total) {
        return 0;
    }
    close(g_chan_fd);
    g_chan_fd = -1;
    return -1;
}

/*
 * Emits one newline-terminated UTF-8 wire line.
 * Returns:
 *   1 (`SAVESCUM_EMIT_OK`) on success,
 *   0 (`SAVESCUM_EMIT_DROPPED`) when inactive or transport unavailable,
 *  -1 (`SAVESCUM_EMIT_TOO_LARGE`) when payload exceeds `SAVESCUM_MAX_RECORD_BYTES`,
 *  -2 (`SAVESCUM_EMIT_REJECTED`) when supervisor replied `err` (caller may retry without details).
 */
int32_t savescum_wire_emit_line(const uint8_t *line, size_t len, int32_t is_define) {
    if (!ensure_initialized() || !line || len == 0) {
        return SAVESCUM_EMIT_DROPPED;
    }
    if (len > SAVESCUM_MAX_RECORD_BYTES) {
        return SAVESCUM_EMIT_TOO_LARGE;
    }
    uint8_t buf[SAVESCUM_MAX_RECORD_BYTES];
    size_t out_len = len;
    if (line[len - 1] != '\n') {
        if (len + 1 > sizeof(buf)) {
            return SAVESCUM_EMIT_TOO_LARGE;
        }
        memcpy(buf, line, len);
        buf[len] = '\n';
        out_len = len + 1;
        line = buf;
    }

    pthread_mutex_lock(&g_sock_mu);
    int rc = emit_via_unix_sock_locked(line, out_len);
    if (rc == 1) {
        pthread_mutex_unlock(&g_sock_mu);
        return SAVESCUM_EMIT_REJECTED;
    }
    if (rc != 0) {
        rc = emit_via_channel_locked(line, out_len, is_define != 0);
    }
    pthread_mutex_unlock(&g_sock_mu);
    return rc == 0 ? SAVESCUM_EMIT_OK : SAVESCUM_EMIT_DROPPED;
}

/*
 * Pass deduplication for boolean passes and distinct bitmask vectors:
 *   returns 1 if this key has NOT been seen yet (and records it), 0 if already seen.
 */
int32_t savescum_wire_dedup_mark(const uint8_t *key, size_t key_len) {
    if (!key || key_len == 0) {
        return 1;
    }
    uint64_t h1 = fnv1a64(key, key_len);
    uint64_t h2 = fnv1a64_alt(key, key_len);

    pthread_mutex_lock(&g_dedup_mu);
    size_t mask = SAVESCUM_MAX_DEDUP_ENTRIES - 1;
    size_t slot = (size_t)(h1 & mask);
    for (size_t probe = 0; probe < SAVESCUM_MAX_DEDUP_ENTRIES; probe++) {
        dedup_entry_t *e = &g_dedup[(slot + probe) & mask];
        if (!e->used) {
            if (g_dedup_count < (SAVESCUM_MAX_DEDUP_ENTRIES * 3) / 4) {
                e->used = 1;
                e->has_margin = 0;
                e->hash1 = h1;
                e->hash2 = h2;
                e->key_len = key_len;
                g_dedup_count++;
            }
            pthread_mutex_unlock(&g_dedup_mu);
            return 1;
        }
        if (!e->has_margin && e->hash1 == h1 && e->hash2 == h2 && e->key_len == key_len) {
            pthread_mutex_unlock(&g_dedup_mu);
            return 0;
        }
    }
    pthread_mutex_unlock(&g_dedup_mu);
    return 1;
}

/*
 * Margin-tracking pass deduplication for `bound_lte` (maximize `left - right` <= 0)
 * and `bound_gte` (minimize `left - right` >= 0):
 *   `maximize != 0` => emit only when `margin > best_margin` (LTE closer to threshold)
 *   `maximize == 0` => emit only when `margin < best_margin` (GTE closer to threshold)
 *   returns 1 if this is a new or strictly closer passing margin, 0 otherwise.
 */
int32_t savescum_wire_dedup_margin(const uint8_t *key, size_t key_len, int64_t margin, int32_t maximize) {
    if (!key || key_len == 0) {
        return 1;
    }
    uint64_t h1 = fnv1a64(key, key_len);
    uint64_t h2 = fnv1a64_alt(key, key_len);

    pthread_mutex_lock(&g_dedup_mu);
    size_t mask = SAVESCUM_MAX_DEDUP_ENTRIES - 1;
    size_t slot = (size_t)(h1 & mask);
    for (size_t probe = 0; probe < SAVESCUM_MAX_DEDUP_ENTRIES; probe++) {
        dedup_entry_t *e = &g_dedup[(slot + probe) & mask];
        if (!e->used) {
            if (g_dedup_count < (SAVESCUM_MAX_DEDUP_ENTRIES * 3) / 4) {
                e->used = 1;
                e->has_margin = 1;
                e->best_margin = margin;
                e->hash1 = h1;
                e->hash2 = h2;
                e->key_len = key_len;
                g_dedup_count++;
            }
            pthread_mutex_unlock(&g_dedup_mu);
            return 1;
        }
        if (e->has_margin && e->hash1 == h1 && e->hash2 == h2 && e->key_len == key_len) {
            int better = maximize ? (margin > e->best_margin) : (margin < e->best_margin);
            if (better) {
                e->best_margin = margin;
                pthread_mutex_unlock(&g_dedup_mu);
                return 1;
            }
            pthread_mutex_unlock(&g_dedup_mu);
            return 0;
        }
    }
    pthread_mutex_unlock(&g_dedup_mu);
    return 1;
}

static int csv_contains_token(const char *csv, const char *token, size_t token_len) {
    if (!csv || !*csv || !token || token_len == 0) {
        return 0;
    }
    const char *p = csv;
    while (*p) {
        while (*p == ' ' || *p == '\t' || *p == ',' || *p == '\r' || *p == '\n') {
            p++;
        }
        if (!*p) {
            break;
        }
        const char *start = p;
        while (*p && *p != ',' && *p != '\n' && *p != '\r') {
            p++;
        }
        const char *end = p;
        while (end > start && (end[-1] == ' ' || end[-1] == '\t')) {
            end--;
        }
        size_t item_len = (size_t)(end - start);
        if ((item_len == 1 && start[0] == '*') ||
            (item_len == token_len && memcmp(start, token, token_len) == 0)) {
            return 1;
        }
        if (*p == ',' || *p == '\n' || *p == '\r') {
            p++;
        }
    }
    return 0;
}

static int str_ieq_exact(const char *start, size_t len, const char *lit) {
    size_t llen = strlen(lit);
    if (len != llen) {
        return 0;
    }
    for (size_t i = 0; i < len; i++) {
        if (tolower((unsigned char)start[i]) != (unsigned char)lit[i]) {
            return 0;
        }
    }
    return 1;
}

static int is_truthy_value(const char *val) {
    if (!val) {
        return 0;
    }
    while (*val == ' ' || *val == '\t') {
        val++;
    }
    size_t len = strlen(val);
    while (len > 0 && (val[len - 1] == ' ' || val[len - 1] == '\t' || val[len - 1] == '\r' ||
                       val[len - 1] == '\n')) {
        len--;
    }
    return str_ieq_exact(val, len, "true") || str_ieq_exact(val, len, "1") ||
           str_ieq_exact(val, len, "yes") || str_ieq_exact(val, len, "on");
}

static int find_config_value(const char *cfg, const char *key, char *out, size_t out_len) {
    size_t klen = strlen(key);
    const char *p = cfg;
    while (*p) {
        const char *line_end = strchr(p, '\n');
        size_t line_len = line_end ? (size_t)(line_end - p) : strlen(p);
        if (line_len > klen && memcmp(p, key, klen) == 0 && p[klen] == '=') {
            const char *v = p + klen + 1;
            size_t vlen = line_len - klen - 1;
            while (vlen > 0 && (v[vlen - 1] == '\r' || v[vlen - 1] == ' ' || v[vlen - 1] == '\t')) {
                vlen--;
            }
            if (vlen >= out_len) {
                vlen = out_len - 1;
            }
            memcpy(out, v, vlen);
            out[vlen] = '\0';
            return 1;
        }
        if (!line_end) {
            break;
        }
        p = line_end + 1;
    }
    return 0;
}

static size_t read_host_config(char *buf, size_t cap) {
    buf[0] = '\0';
    int fd = open(g_config_path, O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        return 0;
    }
    size_t total = 0;
    /* Loop until EOF or cap: non-DMA guest char device returns <=256 bytes per read(2). */
    while (total + 1 < cap) {
        ssize_t n = read(fd, buf + total, cap - 1 - total);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            break;
        }
        if (n == 0) {
            break;
        }
        total += (size_t)n;
    }
    close(fd);
    buf[total] = '\0';
    return total;
}

static int check_buggify_override(const char *id, size_t id_len) {
    char *cfg = (char *)malloc(SAVESCUM_MAX_CONFIG_BYTES);
    if (!cfg) {
        return 0;
    }
    (void)read_host_config(cfg, SAVESCUM_MAX_CONFIG_BYTES);

    char val[2048];
    int result = 0;
    const char *enable_list = find_config_value(cfg, "buggify_enable", val, sizeof(val))
                                  ? val
                                  : getenv("SAVESCUM_BUGGIFY_ENABLE");
    if (csv_contains_token(enable_list, id, id_len)) {
        result = 1;
    } else {
        const char *disable_list = find_config_value(cfg, "buggify_disable", val, sizeof(val))
                                       ? val
                                       : getenv("SAVESCUM_BUGGIFY_DISABLE");
        if (csv_contains_token(disable_list, id, id_len)) {
            result = -1;
        } else if (find_config_value(cfg, "fault_suppress_all", val, sizeof(val)) &&
                   is_truthy_value(val)) {
            result = -1;
        }
    }
    free(cfg);
    return result;
}

static int read_fault_rng_u32_locked(uint32_t *out) {
    if (g_fault_rng_fd < 0) {
        g_fault_rng_fd = open(g_fault_rng_path, O_RDONLY | O_CLOEXEC);
    }
    if (g_fault_rng_fd < 0) {
        return 0;
    }
    uint8_t raw[4];
    size_t got = 0;
    while (got < sizeof(raw)) {
        ssize_t n = read(g_fault_rng_fd, raw + got, sizeof(raw) - got);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            close(g_fault_rng_fd);
            g_fault_rng_fd = -1;
            return 0;
        }
        if (n == 0) {
            /* File-backed test RNG reached EOF; reopen on next call. */
            close(g_fault_rng_fd);
            g_fault_rng_fd = -1;
            return 0;
        }
        got += (size_t)n;
    }
    *out = (uint32_t)raw[0] | ((uint32_t)raw[1] << 8) | ((uint32_t)raw[2] << 16) |
           ((uint32_t)raw[3] << 24);
    return 1;
}

/*
 * Deterministic `buggify` matching `sdk/ts/src/sdk.ts`:
 *   - Uses `g_rng_mu` (never contends with socket I/O).
 *   - First visit per site draws `swarmDraw` from `/dev/savescum-fault-rng` (50% gate) and
 *     sets bit 1 (`swarm_on`) or bit 2 (`swarm_off`) so Blood emits `swarm_buggify_on/off`.
 *   - Unconditionally draws `roll` from `/dev/savescum-fault-rng` BEFORE evaluating overrides
 *     and even when `probability_permille == 0`, keeping snapshot minimization in phase.
 *   - Honors `buggify_enable` (overrides swarm & suppressAll), `buggify_disable`, and `fault_suppress_all`.
 *   - Returns bitmask: bit 0 = fired, bit 1 = first_swarm_on, bit 2 = first_swarm_off.
 */
int32_t savescum_wire_buggify(const uint8_t *id, size_t id_len, uint32_t probability_permille) {
    if (!ensure_initialized() || !id || id_len == 0) {
        return 0;
    }
    char site[128];
    size_t slen = id_len >= sizeof(site) ? sizeof(site) - 1 : id_len;
    memcpy(site, id, slen);
    site[slen] = '\0';

    int32_t flags = 0;
    int enabled_by_swarm = 0;
    uint32_t roll = 0;
    int roll_ok = 0;

    pthread_mutex_lock(&g_rng_mu);
    int found = 0;
    for (size_t i = 0; i < g_swarm_site_count; i++) {
        if (g_swarm_sites[i].used && strcmp(g_swarm_sites[i].site, site) == 0) {
            found = 1;
            enabled_by_swarm = g_swarm_sites[i].enabled;
            break;
        }
    }
    if (!found) {
        uint32_t swarm_draw = 0;
        if (read_fault_rng_u32_locked(&swarm_draw)) {
            enabled_by_swarm = (swarm_draw % 100u) < 50u ? 1 : 0;
        } else {
            enabled_by_swarm = 0;
        }
        if (g_swarm_site_count < SAVESCUM_MAX_SWARM_SITES) {
            swarm_site_t *slot = &g_swarm_sites[g_swarm_site_count++];
            slot->used = 1;
            slot->enabled = (uint8_t)enabled_by_swarm;
            memcpy(slot->site, site, slen + 1);
        }
        flags |= enabled_by_swarm ? 2 : 4;
    }
    /* Always draw roll before override checks to stay in phase during minimization. */
    roll_ok = read_fault_rng_u32_locked(&roll);
    pthread_mutex_unlock(&g_rng_mu);

    int override_mode = check_buggify_override(site, slen);
    int site_on = 0;
    if (override_mode > 0) {
        site_on = 1;
    } else if (override_mode < 0) {
        site_on = 0;
    } else {
        site_on = enabled_by_swarm;
    }

    if (!site_on || probability_permille == 0) {
        return flags;
    }
    uint32_t threshold = probability_permille > 1000u ? 1000u : probability_permille;
    int fired = 0;
    if (threshold >= 1000u) {
        fired = 1;
    } else if (roll_ok) {
        /* Exact integer equivalent of `(roll / 2^32) < (threshold / 1000)`. */
        fired = ((uint64_t)roll * 1000ULL) < ((uint64_t)threshold * 4294967296ULL) ? 1 : 0;
    }
    if (fired) {
        flags |= 1;
    }
    return flags;
}

/* ---------------------------------------------------------------------------
 * Native stack capture, lazy debug-image mmap, and PC->SourceLoc cache
 * --------------------------------------------------------------------------- */

#define SAVESCUM_MAX_CODE_RANGES 8u
#define SAVESCUM_MAX_DEBUG_IMAGE_BYTES (256ULL * 1024ULL * 1024ULL)
#define SAVESCUM_PC_CACHE_CAP 1024u
#define SAVESCUM_PC_CACHE_MAX_LOAD 768u
#define SAVESCUM_PC_FILE_CAP 256u
#define SAVESCUM_PC_FN_CAP 160u

typedef struct {
    uint64_t rt_lo;
    uint64_t rt_hi;
} code_range_t;

typedef struct {
    uint64_t pc;
    uint32_t line;
    uint32_t col;
    uint16_t file_len;
    uint16_t fn_len;
    uint8_t used;
    int8_t resolved;
    char file[SAVESCUM_PC_FILE_CAP];
    char fn[SAVESCUM_PC_FN_CAP];
} pc_cache_entry_t;

static pthread_mutex_t g_dbg_mu = PTHREAD_MUTEX_INITIALIZER;
static int g_code_ranges_init = 0;
static code_range_t g_code_ranges[SAVESCUM_MAX_CODE_RANGES];
static size_t g_code_range_count = 0;
static int64_t g_image_slide = 0;

static int g_dbg_init = 0;
static const uint8_t *g_dbg_base = NULL;
static size_t g_dbg_len = 0;

static pthread_mutex_t g_pc_cache_mu = PTHREAD_MUTEX_INITIALIZER;
static pc_cache_entry_t g_pc_cache[SAVESCUM_PC_CACHE_CAP];
static size_t g_pc_cache_count = 0;

#if defined(__linux__)
static int linux_main_image_cb(struct dl_phdr_info *info, size_t size, void *data) {
    (void)size;
    (void)data;
    if (info->dlpi_name != NULL && info->dlpi_name[0] != '\0') {
        return 0;
    }
    g_image_slide = (int64_t)info->dlpi_addr;
    for (ElfW(Half) i = 0; i < info->dlpi_phnum; i++) {
        const ElfW(Phdr) *ph = &info->dlpi_phdr[i];
        if (ph->p_type == PT_LOAD && (ph->p_flags & PF_X) != 0 &&
            g_code_range_count < SAVESCUM_MAX_CODE_RANGES) {
            uint64_t lo = (uint64_t)info->dlpi_addr + (uint64_t)ph->p_vaddr;
            uint64_t hi = lo + (uint64_t)ph->p_memsz;
            if (hi > lo) {
                g_code_ranges[g_code_range_count].rt_lo = lo;
                g_code_ranges[g_code_range_count].rt_hi = hi;
                g_code_range_count++;
            }
        }
    }
    return 1;
}
#endif

static void ensure_code_ranges_locked(void) {
    if (g_code_ranges_init) {
        return;
    }
    g_code_ranges_init = 1;
    g_code_range_count = 0;
    g_image_slide = 0;

#if defined(__linux__)
    (void)dl_iterate_phdr(linux_main_image_cb, NULL);
#elif defined(__APPLE__)
    const struct mach_header_64 *mh = (const struct mach_header_64 *)_dyld_get_image_header(0);
    if (mh != NULL && mh->magic == MH_MAGIC_64) {
        g_image_slide = (int64_t)_dyld_get_image_vmaddr_slide(0);
        const uint8_t *cmd_ptr = (const uint8_t *)(mh + 1);
        for (uint32_t i = 0; i < mh->ncmds; i++) {
            const struct load_command *lc = (const struct load_command *)cmd_ptr;
            if (lc->cmdsize < sizeof(struct load_command)) {
                break;
            }
            if (lc->cmd == LC_SEGMENT_64 && lc->cmdsize >= sizeof(struct segment_command_64)) {
                const struct segment_command_64 *seg = (const struct segment_command_64 *)cmd_ptr;
                if (strncmp(seg->segname, "__TEXT", 16) == 0 &&
                    g_code_range_count < SAVESCUM_MAX_CODE_RANGES) {
                    uint64_t lo = (uint64_t)((int64_t)seg->vmaddr + g_image_slide);
                    uint64_t hi = lo + (uint64_t)seg->vmsize;
                    if (hi > lo) {
                        g_code_ranges[g_code_range_count].rt_lo = lo;
                        g_code_ranges[g_code_range_count].rt_hi = hi;
                        g_code_range_count++;
                    }
                }
            }
            cmd_ptr += lc->cmdsize;
        }
    }
#endif
}

static int open_debug_image_fd(void) {
#if defined(__linux__)
    return open("/proc/self/exe", O_RDONLY | O_CLOEXEC);
#elif defined(__APPLE__)
    char raw_exe[PATH_MAX];
    uint32_t sz = (uint32_t)sizeof(raw_exe);
    if (_NSGetExecutablePath(raw_exe, &sz) != 0) {
        return -1;
    }
    char real_exe[PATH_MAX];
    const char *exe = realpath(raw_exe, real_exe) != NULL ? real_exe : raw_exe;
    const char *slash = strrchr(exe, '/');
    const char *base = slash != NULL ? slash + 1 : exe;

    char dsym_path[PATH_MAX * 2];
    int n = snprintf(dsym_path, sizeof(dsym_path), "%s.dSYM/Contents/Resources/DWARF/%s", exe, base);
    if (n > 0 && (size_t)n < sizeof(dsym_path)) {
        int fd = open(dsym_path, O_RDONLY | O_CLOEXEC);
        if (fd >= 0) {
            return fd;
        }
    }
    if (exe != raw_exe) {
        const char *rslash = strrchr(raw_exe, '/');
        const char *rbase = rslash != NULL ? rslash + 1 : raw_exe;
        n = snprintf(dsym_path, sizeof(dsym_path), "%s.dSYM/Contents/Resources/DWARF/%s", raw_exe, rbase);
        if (n > 0 && (size_t)n < sizeof(dsym_path)) {
            int fd = open(dsym_path, O_RDONLY | O_CLOEXEC);
            if (fd >= 0) {
                return fd;
            }
        }
    }
    return open(exe, O_RDONLY | O_CLOEXEC);
#else
    return -1;
#endif
}

static void ensure_debug_image_locked(void) {
    if (g_dbg_init != 0) {
        return;
    }
    int fd = open_debug_image_fd();
    if (fd < 0) {
        g_dbg_init = -1;
        return;
    }
    struct stat st;
    if (fstat(fd, &st) != 0 || st.st_size <= 0 ||
        (uint64_t)st.st_size > SAVESCUM_MAX_DEBUG_IMAGE_BYTES) {
        close(fd);
        g_dbg_init = -1;
        return;
    }
    size_t map_len = (size_t)st.st_size;
    void *mapped = mmap(NULL, map_len, PROT_READ, MAP_PRIVATE, fd, 0);
    close(fd);
    if (mapped == MAP_FAILED) {
        g_dbg_init = -1;
        return;
    }
    g_dbg_base = (const uint8_t *)mapped;
    g_dbg_len = map_len;
    g_dbg_init = 1;
}

__attribute__((noinline))
int32_t savescum_wire_capture_stack(uint64_t *out_pcs, size_t max_pcs) {
    if (!out_pcs || max_pcs == 0) {
        return 0;
    }
#if defined(__linux__) || defined(__APPLE__)
    pthread_mutex_lock(&g_dbg_mu);
    ensure_code_ranges_locked();
    code_range_t ranges[SAVESCUM_MAX_CODE_RANGES];
    size_t range_count = g_code_range_count;
    int64_t slide = g_image_slide;
    if (range_count > 0) {
        memcpy(ranges, g_code_ranges, range_count * sizeof(code_range_t));
    }
    pthread_mutex_unlock(&g_dbg_mu);

    if (range_count == 0) {
        return 0;
    }

    void *raw[48];
    int n = backtrace(raw, 48);
    if (n <= 1) {
        return 0;
    }
    size_t out_n = 0;
    for (int i = 1; i < n && out_n < max_pcs; i++) {
        uint64_t ip = (uint64_t)(uintptr_t)raw[i];
        int in_main = 0;
        for (size_t r = 0; r < range_count; r++) {
            if (ip > ranges[r].rt_lo && ip < ranges[r].rt_hi) {
                in_main = 1;
                break;
            }
        }
        if (!in_main) {
            continue;
        }
        int64_t adjusted = (int64_t)(ip - 1ULL) - slide;
        if (adjusted < 0) {
            continue;
        }
        out_pcs[out_n++] = (uint64_t)adjusted;
    }
    return (int32_t)out_n;
#else
    return 0;
#endif
}

int64_t savescum_wire_debug_image_size(void) {
    pthread_mutex_lock(&g_dbg_mu);
    ensure_debug_image_locked();
    int64_t sz = (g_dbg_init == 1) ? (int64_t)g_dbg_len : 0;
    pthread_mutex_unlock(&g_dbg_mu);
    return sz;
}

int64_t savescum_wire_debug_image_read(uint64_t offset, uint8_t *out, size_t len) {
    if (!out || len == 0) {
        return 0;
    }
    pthread_mutex_lock(&g_dbg_mu);
    ensure_debug_image_locked();
    if (g_dbg_init != 1 || offset >= (uint64_t)g_dbg_len) {
        pthread_mutex_unlock(&g_dbg_mu);
        return 0;
    }
    size_t avail = g_dbg_len - (size_t)offset;
    size_t take = len < avail ? len : avail;
    memcpy(out, g_dbg_base + offset, take);
    pthread_mutex_unlock(&g_dbg_mu);
    return (int64_t)take;
}

static size_t pc_cache_slot(uint64_t pc) {
    uint64_t h = pc ^ (pc >> 17) ^ (pc >> 33);
    h *= 0xbf58476d1ce4e5b9ULL;
    h ^= h >> 31;
    return (size_t)(h & (SAVESCUM_PC_CACHE_CAP - 1u));
}

int32_t savescum_wire_pc_cache_get(
    uint64_t pc,
    uint8_t *out_file,
    size_t file_cap,
    uint32_t *out_file_len,
    uint8_t *out_fn,
    size_t fn_cap,
    uint32_t *out_fn_len,
    uint32_t *out_line,
    uint32_t *out_col
) {
    if (!out_file_len || !out_fn_len || !out_line || !out_col) {
        return 0;
    }
    *out_file_len = 0;
    *out_fn_len = 0;
    *out_line = 0;
    *out_col = 0;

    pthread_mutex_lock(&g_pc_cache_mu);
    size_t idx = pc_cache_slot(pc);
    for (size_t step = 0; step < SAVESCUM_PC_CACHE_CAP; step++) {
        pc_cache_entry_t *e = &g_pc_cache[(idx + step) & (SAVESCUM_PC_CACHE_CAP - 1u)];
        if (!e->used) {
            pthread_mutex_unlock(&g_pc_cache_mu);
            return 0;
        }
        if (e->pc == pc) {
            int32_t res = (int32_t)e->resolved;
            if (res > 0) {
                size_t flen = (size_t)e->file_len;
                if (out_file && file_cap > 0 && flen > 0) {
                    size_t n = flen < file_cap ? flen : file_cap;
                    memcpy(out_file, e->file, n);
                    *out_file_len = (uint32_t)n;
                }
                size_t nlen = (size_t)e->fn_len;
                if (out_fn && fn_cap > 0 && nlen > 0) {
                    size_t n = nlen < fn_cap ? nlen : fn_cap;
                    memcpy(out_fn, e->fn, n);
                    *out_fn_len = (uint32_t)n;
                }
                *out_line = e->line;
                *out_col = e->col;
            }
            pthread_mutex_unlock(&g_pc_cache_mu);
            return res;
        }
    }
    pthread_mutex_unlock(&g_pc_cache_mu);
    return 0;
}

void savescum_wire_pc_cache_put(
    uint64_t pc,
    const uint8_t *file,
    size_t file_len,
    uint32_t line,
    uint32_t col,
    const uint8_t *fn,
    size_t fn_len,
    int32_t resolved
) {
    pthread_mutex_lock(&g_pc_cache_mu);
    if (g_pc_cache_count >= SAVESCUM_PC_CACHE_MAX_LOAD) {
        memset(g_pc_cache, 0, sizeof(g_pc_cache));
        g_pc_cache_count = 0;
    }
    size_t idx = pc_cache_slot(pc);
    for (size_t step = 0; step < SAVESCUM_PC_CACHE_CAP; step++) {
        pc_cache_entry_t *e = &g_pc_cache[(idx + step) & (SAVESCUM_PC_CACHE_CAP - 1u)];
        if (!e->used || e->pc == pc) {
            if (!e->used) {
                e->used = 1;
                e->pc = pc;
                g_pc_cache_count++;
            }
            e->resolved = resolved > 0 ? 1 : -1;
            e->line = line;
            e->col = col;
            size_t fl = file ? (file_len < SAVESCUM_PC_FILE_CAP ? file_len : SAVESCUM_PC_FILE_CAP) : 0;
            size_t nl = fn ? (fn_len < SAVESCUM_PC_FN_CAP ? fn_len : SAVESCUM_PC_FN_CAP) : 0;
            e->file_len = (uint16_t)fl;
            e->fn_len = (uint16_t)nl;
            if (fl > 0) {
                memcpy(e->file, file, fl);
            }
            if (nl > 0) {
                memcpy(e->fn, fn, nl);
            }
            break;
        }
    }
    pthread_mutex_unlock(&g_pc_cache_mu);
}

/* Resets cached FDs, dedup table, PC cache, and swarm site cache (intended for unit tests only). */
void savescum_wire_reset_for_test(void) {
    pthread_mutex_lock(&g_sock_mu);
    if (g_sock_fd >= 0) {
        close(g_sock_fd);
        g_sock_fd = -1;
    }
    if (g_chan_fd >= 0) {
        close(g_chan_fd);
        g_chan_fd = -1;
    }
    atomic_store_explicit(&g_state, 0, memory_order_release);
    atomic_store_explicit(&g_sock_backoff_until_ns, 0, memory_order_release);
    pthread_mutex_unlock(&g_sock_mu);

    pthread_mutex_lock(&g_rng_mu);
    if (g_fault_rng_fd >= 0) {
        close(g_fault_rng_fd);
        g_fault_rng_fd = -1;
    }
    memset(g_swarm_sites, 0, sizeof(g_swarm_sites));
    g_swarm_site_count = 0;
    pthread_mutex_unlock(&g_rng_mu);

    pthread_mutex_lock(&g_dedup_mu);
    memset(g_dedup, 0, sizeof(g_dedup));
    g_dedup_count = 0;
    pthread_mutex_unlock(&g_dedup_mu);

    pthread_mutex_lock(&g_pc_cache_mu);
    memset(g_pc_cache, 0, sizeof(g_pc_cache));
    g_pc_cache_count = 0;
    pthread_mutex_unlock(&g_pc_cache_mu);
}
