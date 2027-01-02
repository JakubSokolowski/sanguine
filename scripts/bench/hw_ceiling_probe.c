#if defined(__APPLE__)
#define _DARWIN_C_SOURCE
#include <CommonCrypto/CommonDigest.h>
#include <CommonCrypto/CommonHMAC.h>
#else
#define _GNU_SOURCE
#include <openssl/evp.h>
#include <openssl/hmac.h>
#endif

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#if defined(__aarch64__) && defined(__ARM_FEATURE_CRC32)
#include <arm_acle.h>
#endif
#if defined(__aarch64__)
#include <arm_neon.h>
#endif

static atomic_int g_failed = 0;

static void fail_msg(const char *op, int err) {
    fprintf(stderr, "hw_ceiling_probe: %s failed: %s (errno=%d)\n", op, strerror(err), err);
    atomic_store(&g_failed, 1);
}

static void die(const char *op, int err) {
    fail_msg(op, err);
    exit(1);
}

static inline uint64_t now_ns(void) {
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0) die("clock_gettime", errno);
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

static void fill_pattern(uint8_t *buf, size_t n) {
    uint64_t x = 0x9e3779b97f4a7c15ULL;
    size_t i = 0;
    for (; i + 8 <= n; i += 8) {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        memcpy(buf + i, &x, 8);
    }
    for (; i < n; i++) buf[i] = (uint8_t)(x >> ((i & 7) * 8));
}

static int write_exact(int fd, const uint8_t *buf, size_t n) {
    size_t off = 0;
    while (off < n) {
        ssize_t w = write(fd, buf + off, n - off);
        if (w < 0) {
            if (errno == EINTR) continue;
            fail_msg("write", errno);
            return -1;
        }
        if (w == 0) {
            fail_msg("write(eof)", EIO);
            return -1;
        }
        off += (size_t)w;
    }
    return 0;
}

static int pread_exact(int fd, uint8_t *buf, size_t n, off_t pos) {
    size_t off = 0;
    while (off < n) {
        ssize_t r = pread(fd, buf + off, n - off, pos + (off_t)off);
        if (r < 0) {
            if (errno == EINTR) continue;
            fail_msg("pread", errno);
            return -1;
        }
        if (r == 0) {
            fail_msg("pread(eof)", EIO);
            return -1;
        }
        off += (size_t)r;
    }
    return 0;
}

typedef enum {
    SYNC_BARRIER_FSYNC = 0,
    SYNC_BARRIER_ORDERED = 1,
    SYNC_BARRIER_STABLE = 2,
} sync_barrier_mode_t;

static int do_sync(int fd, sync_barrier_mode_t mode) {
    int rc;
#if defined(__APPLE__)
    if (mode == SYNC_BARRIER_STABLE) rc = fcntl(fd, F_FULLFSYNC);
    else if (mode == SYNC_BARRIER_ORDERED) rc = fcntl(fd, F_BARRIERFSYNC);
    else rc = fsync(fd);
#else
    if (mode == SYNC_BARRIER_ORDERED) rc = fdatasync(fd);
    else rc = fsync(fd);
#endif
    if (rc != 0) {
        fail_msg(mode == SYNC_BARRIER_STABLE ? "sync(stable)" : (mode == SYNC_BARRIER_ORDERED ? "sync(ordered)" : "fsync"), errno);
        return -1;
    }
    return 0;
}

static int cmp_u64(const void *a, const void *b) {
    uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
    return (x > y) - (x < y);
}

static const uint8_t GF256_PRIMITIVE_POLY_LOW_BYTE = 0x1du;

static uint8_t gf256_mul_scalar(uint8_t a, uint8_t b) {
    uint8_t p = 0;
    for (int i = 0; i < 8; i++) {
        if (b & 1u) p ^= a;
        uint8_t hi = a & 0x80u;
        a <<= 1;
        if (hi) a ^= GF256_PRIMITIVE_POLY_LOW_BYTE;
        b >>= 1;
    }
    return p;
}

static void build_gf_nibble_tables(uint8_t coeff, uint8_t lo[16], uint8_t hi[16]) {
    for (uint8_t v = 0; v < 16; v++) {
        lo[v] = gf256_mul_scalar(coeff, v);
        hi[v] = gf256_mul_scalar(coeff, (uint8_t)(v << 4));
    }
}

typedef struct { uint8_t *src; uint8_t *dst; size_t len; int iters; } memcpy_arg_t;
static void *memcpy_worker(void *p) {
    memcpy_arg_t *a = (memcpy_arg_t *)p;
    for (int i = 0; i < a->iters; i++) memcpy(a->dst, a->src, a->len);
    return NULL;
}
static void bench_memcpy(int threads) {
    size_t per_t = 32 * 1024 * 1024;
    int iters = 30;
    pthread_t th[16];
    memcpy_arg_t args[16];
    for (int i = 0; i < threads; i++) {
        args[i].src = malloc(per_t);
        args[i].dst = malloc(per_t);
        if (!args[i].src || !args[i].dst) die("malloc", ENOMEM);
        fill_pattern(args[i].src, per_t);
        memset(args[i].dst, 0, per_t);
        args[i].len = per_t;
        args[i].iters = iters;
    }
    uint64_t t0 = now_ns();
    for (int i = 0; i < threads; i++) {
        int rc = pthread_create(&th[i], NULL, memcpy_worker, &args[i]);
        if (rc != 0) die("pthread_create", rc);
    }
    for (int i = 0; i < threads; i++) {
        int rc = pthread_join(th[i], NULL);
        if (rc != 0) die("pthread_join", rc);
    }
    double secs = (double)(now_ns() - t0) / 1e9;
    double gib = (double)threads * (double)per_t * (double)iters / (1024.0 * 1024.0 * 1024.0);
    printf("MEMCPY threads=%d: %.2f GiB/s (R+W %.2f GiB/s)\n", threads, gib / secs, 2.0 * gib / secs);
    for (int i = 0; i < threads; i++) { free(args[i].src); free(args[i].dst); }
}

typedef enum {
    CRYPTO_BENCH_SHA256 = 0,
    CRYPTO_BENCH_MD5 = 1,
    CRYPTO_BENCH_CRC32C = 2,
    CRYPTO_BENCH_NEON_GF256 = 3,
} crypto_bench_mode_t;

typedef struct {
    const uint8_t *buf;
    uint8_t *dst;
    size_t len;
    int iters;
    crypto_bench_mode_t mode;
    uint8_t gf_lo[16];
    uint8_t gf_hi[16];
    uint64_t sink;
} crypto_arg_t;

static void *crypto_worker(void *p) {
    crypto_arg_t *a = (crypto_arg_t *)p;
    uint8_t digest[32];
    uint64_t sink = 0;
    for (int it = 0; it < a->iters; it++) {
        if (a->mode == CRYPTO_BENCH_SHA256) {
#if defined(__APPLE__)
            CC_SHA256(a->buf, (CC_LONG)a->len, digest);
#else
            unsigned int dlen = 32;
            if (EVP_Digest(a->buf, a->len, digest, &dlen, EVP_sha256(), NULL) != 1) {
                fail_msg("EVP_Digest(sha256)", EIO);
                return NULL;
            }
#endif
            sink ^= digest[0];
        } else if (a->mode == CRYPTO_BENCH_MD5) {
#if defined(__APPLE__)
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdeprecated-declarations"
            CC_MD5(a->buf, (CC_LONG)a->len, digest);
#pragma clang diagnostic pop
#else
            unsigned int dlen = 16;
            if (EVP_Digest(a->buf, a->len, digest, &dlen, EVP_md5(), NULL) != 1) {
                fail_msg("EVP_Digest(md5)", EIO);
                return NULL;
            }
#endif
            sink ^= digest[0];
        } else if (a->mode == CRYPTO_BENCH_CRC32C) {
#if defined(__aarch64__) && defined(__ARM_FEATURE_CRC32)
            uint32_t crc = 0xFFFFFFFFu;
            const uint8_t *q = a->buf;
            size_t n = a->len;
            while (n >= 8) { uint64_t v; memcpy(&v, q, 8); crc = __crc32cd(crc, v); q += 8; n -= 8; }
            while (n--) crc = __crc32cb(crc, *q++);
            sink ^= ~crc;
#endif
        } else if (a->mode == CRYPTO_BENCH_NEON_GF256) {
#if defined(__aarch64__)
            uint8x16_t lo_tbl = vld1q_u8(a->gf_lo);
            uint8x16_t hi_tbl = vld1q_u8(a->gf_hi);
            uint8x16_t m0f = vdupq_n_u8(0x0F);
            const uint8_t *src = a->buf;
            uint8_t *dst = a->dst;
            for (size_t i = 0; i + 16 <= a->len; i += 16) {
                uint8x16_t v = vld1q_u8(src + i);
                uint8x16_t d = vld1q_u8(dst + i);
                uint8x16_t lo = vqtbl1q_u8(lo_tbl, vandq_u8(v, m0f));
                uint8x16_t hi = vqtbl1q_u8(hi_tbl, vshrq_n_u8(v, 4));
                vst1q_u8(dst + i, veorq_u8(d, veorq_u8(lo, hi)));
            }
            sink ^= dst[0];
#endif
        }
    }
    a->sink = sink;
    return NULL;
}

static void verify_neon_gf256(void) {
#if defined(__aarch64__)
    uint8_t coeff = 0x8eu;
    uint8_t lo[16], hi[16];
    build_gf_nibble_tables(coeff, lo, hi);
    uint8_t src[256], dst[256], expect[256];
    for (int i = 0; i < 256; i++) {
        src[i] = (uint8_t)i;
        dst[i] = (uint8_t)(i ^ 0x5au);
        expect[i] = dst[i] ^ gf256_mul_scalar(coeff, src[i]);
    }
    uint8x16_t lo_tbl = vld1q_u8(lo), hi_tbl = vld1q_u8(hi), m0f = vdupq_n_u8(0x0F);
    for (int i = 0; i < 256; i += 16) {
        uint8x16_t v = vld1q_u8(src + i);
        uint8x16_t d = vld1q_u8(dst + i);
        uint8x16_t r = veorq_u8(d, veorq_u8(vqtbl1q_u8(lo_tbl, vandq_u8(v, m0f)), vqtbl1q_u8(hi_tbl, vshrq_n_u8(v, 4))));
        vst1q_u8(dst + i, r);
    }
    if (memcmp(dst, expect, 256) != 0) die("verify_neon_gf256", EIO);
#endif
}

static void bench_crypto(const char *name, crypto_bench_mode_t mode, int threads, size_t len, int iters) {
    uint8_t *buf = malloc(len);
    if (!buf) die("malloc", ENOMEM);
    fill_pattern(buf, len);
    uint8_t lo[16], hi[16];
    build_gf_nibble_tables(0x8eu, lo, hi);
    pthread_t th[16];
    crypto_arg_t args[16];
    for (int i = 0; i < threads; i++) {
        args[i] = (crypto_arg_t){ buf, (mode == CRYPTO_BENCH_NEON_GF256) ? calloc(1, len) : NULL, len, iters, mode, {0}, {0}, 0 };
        if (mode == CRYPTO_BENCH_NEON_GF256 && !args[i].dst) die("calloc", ENOMEM);
        memcpy(args[i].gf_lo, lo, 16);
        memcpy(args[i].gf_hi, hi, 16);
    }
    uint64_t t0 = now_ns();
    for (int i = 0; i < threads; i++) {
        int rc = pthread_create(&th[i], NULL, crypto_worker, &args[i]);
        if (rc != 0) die("pthread_create", rc);
    }
    for (int i = 0; i < threads; i++) {
        int rc = pthread_join(th[i], NULL);
        if (rc != 0) die("pthread_join", rc);
    }
    if (atomic_load(&g_failed)) exit(1);
    double secs = (double)(now_ns() - t0) / 1e9;
    double mib = (double)threads * (double)len * (double)iters / (1024.0 * 1024.0);
    printf("CPU %-18s threads=%d: %8.1f MiB/s (%.2f GiB/s)\n", name, threads, mib / secs, (mib / 1024.0) / secs);
    for (int i = 0; i < threads; i++) free(args[i].dst);
    free(buf);
}

typedef struct { int iters; uint64_t sink; } sigv4_arg_t;
static void *sigv4_worker(void *p) {
    sigv4_arg_t *a = (sigv4_arg_t *)p;
    const char *canon = "GET\n/warp-benchmark-bucket/obj-000123.bin\n\nhost:127.0.0.1:9000\nx-amz-content-sha256:UNSIGNED-PAYLOAD\nx-amz-date:20261225T205354Z\n\nhost;x-amz-content-sha256;x-amz-date\nUNSIGNED-PAYLOAD";
    size_t clen = strlen(canon);
    uint8_t key[32] = {1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16}, h[32], mac[32];
    char sts[160];
    static const char hex[] = "0123456789abcdef";
    uint64_t sink = 0;
    for (int i = 0; i < a->iters; i++) {
#if defined(__APPLE__)
        CC_SHA256(canon, (CC_LONG)clen, h);
#else
        unsigned int dl = 32;
        if (EVP_Digest(canon, clen, h, &dl, EVP_sha256(), NULL) != 1) { fail_msg("EVP_Digest", EIO); return NULL; }
#endif
        memcpy(sts, "AWS4-HMAC-SHA256\n20261225T205354Z\n20261225/us-east-1/s3/aws4_request\n", 69);
        for (int j = 0; j < 32; j++) { sts[69 + 2*j] = hex[h[j] >> 4]; sts[69 + 2*j + 1] = hex[h[j] & 15]; }
#if defined(__APPLE__)
        CCHmac(kCCHmacAlgSHA256, key, 32, sts, 133, mac);
#else
        unsigned int ml = 32;
        if (!HMAC(EVP_sha256(), key, 32, (const unsigned char *)sts, 133, mac, &ml)) { fail_msg("HMAC", EIO); return NULL; }
#endif
        sink ^= mac[0];
    }
    a->sink = sink;
    return NULL;
}
static void bench_sigv4(int threads) {
    pthread_t th[16]; sigv4_arg_t args[16]; int iters = 300000;
    uint64_t t0 = now_ns();
    for (int i = 0; i < threads; i++) {
        args[i] = (sigv4_arg_t){ iters, 0 };
        int rc = pthread_create(&th[i], NULL, sigv4_worker, &args[i]);
        if (rc != 0) die("pthread_create", rc);
    }
    for (int i = 0; i < threads; i++) {
        int rc = pthread_join(th[i], NULL);
        if (rc != 0) die("pthread_join", rc);
    }
    if (atomic_load(&g_failed)) exit(1);
    double s = (double)(now_ns() - t0) / 1e9;
    printf("SIGV4_CRYPTO threads=%d: %10.1f ops/s (%.2f us/core)\n", threads, (double)(threads * iters) / s, (s * 1e6) / iters);
}

typedef struct { int fd; size_t fsz; size_t iosz; int ops; uint64_t seed; } nvme_arg_t;
static void *nvme_rand_worker(void *p) {
    nvme_arg_t *a = (nvme_arg_t *)p;
    uint8_t *buf = NULL;
    int rc = posix_memalign((void **)&buf, 4096, a->iosz);
    if (rc != 0 || !buf) { fail_msg("posix_memalign", rc ? rc : ENOMEM); return NULL; }
    uint64_t rng = a->seed;
    size_t nblk = a->fsz / a->iosz;
    for (int i = 0; i < a->ops; i++) {
        rng ^= rng << 13; rng ^= rng >> 7; rng ^= rng << 17;
        if (pread_exact(a->fd, buf, a->iosz, (off_t)((rng % nblk) * a->iosz)) != 0) {
            free(buf);
            return NULL;
        }
    }
    free(buf);
    return NULL;
}

static int open_direct_file(const char *path, int flags) {
#if defined(__linux__)
    int fd = open(path, flags | O_DIRECT, 0644);
    if (fd < 0) die("open(O_DIRECT) -- pass a real NVMe filesystem dir", errno);
    return fd;
#elif defined(__APPLE__)
    int fd = open(path, flags, 0644);
    if (fd < 0) die("open", errno);
    if (fcntl(fd, F_NOCACHE, 1) != 0) die("fcntl(F_NOCACHE)", errno);
    return fd;
#else
    (void)path; (void)flags;
    die("cold NVMe direct I/O unsupported on this OS", ENOTSUP);
    return -1;
#endif
}

static void bench_nvme(const char *dir) {
    char path[640];
    int pn = snprintf(path, sizeof(path), "%s/nvme.bin", dir);
    if (pn < 0 || (size_t)pn >= sizeof(path)) die("snprintf", ENAMETOOLONG);
    size_t total = 1024ULL * 1024ULL * 1024ULL;
    size_t chunk = 4 * 1024 * 1024;
    uint8_t *buf = NULL;
    int rc = posix_memalign((void **)&buf, 4096, chunk);
    if (rc != 0 || !buf) die("posix_memalign", rc ? rc : ENOMEM);
    fill_pattern(buf, chunk);

    int fd = open_direct_file(path, O_CREAT | O_RDWR | O_EXCL);
    uint64_t t0 = now_ns();
    for (size_t off = 0; off < total; off += chunk) {
        if (write_exact(fd, buf, chunk) != 0) { close(fd); unlink(path); exit(1); }
    }
    if (do_sync(fd, SYNC_BARRIER_STABLE) != 0) { close(fd); unlink(path); exit(1); }
    double sw = (double)(now_ns() - t0) / 1e9;
    printf("NVME seq write 1GiB + stable sync: %8.1f MiB/s (%.2f GiB/s)\n", 1024.0 / sw, 1.0 / sw);
    if (close(fd) != 0) die("close", errno);

    fd = open_direct_file(path, O_RDONLY);
    t0 = now_ns();
    for (size_t off = 0; off < total; off += chunk) {
        if (pread_exact(fd, buf, chunk, (off_t)off) != 0) { close(fd); unlink(path); exit(1); }
    }
    double sr = (double)(now_ns() - t0) / 1e9;
    printf("NVME seq read  1GiB (1T)         : %8.1f MiB/s (%.2f GiB/s)\n", 1024.0 / sr, 1.0 / sr);

    int nts[] = {1, 4, 8, 16};
    for (int ti = 0; ti < 4; ti++) {
        int nt = nts[ti], ops = 2000;
        pthread_t th[16]; nvme_arg_t args[16];
        t0 = now_ns();
        for (int i = 0; i < nt; i++) {
            args[i] = (nvme_arg_t){ fd, total, 4096, ops, 0x10001ULL + (uint64_t)i * 997ULL };
            rc = pthread_create(&th[i], NULL, nvme_rand_worker, &args[i]);
            if (rc != 0) die("pthread_create", rc);
        }
        for (int i = 0; i < nt; i++) { rc = pthread_join(th[i], NULL); if (rc != 0) die("pthread_join", rc); }
        if (atomic_load(&g_failed)) { close(fd); unlink(path); exit(1); }
        double s = (double)(now_ns() - t0) / 1e9;
        printf("NVME rand 4K  read threads=%2d    : %9.1f IOPS | %7.1f MiB/s\n", nt, (nt * ops) / s, (nt * ops * 4.0 / 1024.0) / s);
    }
    for (int ti = 0; ti < 4; ti++) {
        int nt = nts[ti], ops = 400;
        pthread_t th[16]; nvme_arg_t args[16];
        t0 = now_ns();
        for (int i = 0; i < nt; i++) {
            args[i] = (nvme_arg_t){ fd, total, 262144, ops, 0x20002ULL + (uint64_t)i * 997ULL };
            rc = pthread_create(&th[i], NULL, nvme_rand_worker, &args[i]);
            if (rc != 0) die("pthread_create", rc);
        }
        for (int i = 0; i < nt; i++) { rc = pthread_join(th[i], NULL); if (rc != 0) die("pthread_join", rc); }
        if (atomic_load(&g_failed)) { close(fd); unlink(path); exit(1); }
        double s = (double)(now_ns() - t0) / 1e9;
        printf("NVME rand 256K read threads=%2d   : %8.1f IOPS | %7.1f MiB/s\n", nt, (nt * ops) / s, (nt * ops * 0.25) / s);
    }
    if (close(fd) != 0) die("close", errno);

    fd = open(path, O_RDONLY);
    if (fd < 0) die("open(cached)", errno);
    size_t hot = 128 * 1024 * 1024;
    for (size_t off = 0; off < hot; off += chunk) {
        if (pread_exact(fd, buf, chunk, (off_t)off) != 0) { close(fd); unlink(path); exit(1); }
    }
    t0 = now_ns();
    for (int it = 0; it < 16; it++) {
        for (size_t off = 0; off < hot; off += chunk) {
            if (pread_exact(fd, buf, chunk, (off_t)off) != 0) { close(fd); unlink(path); exit(1); }
        }
    }
    double shot = (double)(now_ns() - t0) / 1e9;
    printf("PAGECACHE pread 4MiB (1T)        : %8.1f MiB/s (%.2f GiB/s)\n", (16.0 * 128.0) / shot, (16.0 * 128.0 / 1024.0) / shot);
    int p4k = 200000;
    t0 = now_ns();
    for (int i = 0; i < p4k; i++) {
        if (pread_exact(fd, buf, 4096, (off_t)(((size_t)i * 4096) % hot)) != 0) { close(fd); unlink(path); exit(1); }
    }
    double sp4k = (double)(now_ns() - t0) / 1e9;
    printf("PAGECACHE pread 4KiB (1T)        : %9.1f ops/s (%.2f us/op)\n", p4k / sp4k, (sp4k * 1e6) / p4k);
    if (close(fd) != 0) die("close", errno);
    if (unlink(path) != 0) die("unlink", errno);
    free(buf);
}

typedef struct {
    pthread_mutex_t mu;
    pthread_cond_t cv;
    int arrived;
    int target;
    int go;
} sync_start_gate_t;

static void sync_gate_init(sync_start_gate_t *g, int target) {
    if (pthread_mutex_init(&g->mu, NULL) != 0) die("pthread_mutex_init", errno);
    if (pthread_cond_init(&g->cv, NULL) != 0) die("pthread_cond_init", errno);
    g->arrived = 0;
    g->target = target;
    g->go = 0;
}

static void sync_gate_destroy(sync_start_gate_t *g) {
    (void)pthread_cond_destroy(&g->cv);
    (void)pthread_mutex_destroy(&g->mu);
}

static void sync_gate_wait_worker(sync_start_gate_t *g) {
    if (pthread_mutex_lock(&g->mu) != 0) die("pthread_mutex_lock", errno);
    g->arrived++;
    if (g->arrived == g->target) {
        if (pthread_cond_broadcast(&g->cv) != 0) die("pthread_cond_broadcast", errno);
    }
    while (!g->go) {
        if (pthread_cond_wait(&g->cv, &g->mu) != 0) die("pthread_cond_wait", errno);
    }
    if (pthread_mutex_unlock(&g->mu) != 0) die("pthread_mutex_unlock", errno);
}

static uint64_t sync_gate_release_all(sync_start_gate_t *g) {
    if (pthread_mutex_lock(&g->mu) != 0) die("pthread_mutex_lock", errno);
    while (g->arrived < g->target) {
        if (pthread_cond_wait(&g->cv, &g->mu) != 0) die("pthread_cond_wait", errno);
    }
    uint64_t t0 = now_ns();
    g->go = 1;
    if (pthread_cond_broadcast(&g->cv) != 0) die("pthread_cond_broadcast", errno);
    if (pthread_mutex_unlock(&g->mu) != 0) die("pthread_mutex_unlock", errno);
    return t0;
}

typedef struct { char path[640]; size_t sz; int ops; sync_barrier_mode_t mode; sync_start_gate_t *gate; } conc_sync_t;
static void *conc_sync_w(void *p) {
    conc_sync_t *a = (conc_sync_t *)p;
    int fd = open(a->path, O_CREAT | O_RDWR | O_EXCL, 0644);
    if (fd < 0) { fail_msg("open(conc)", errno); sync_gate_wait_worker(a->gate); return NULL; }
    uint8_t *buf = malloc(a->sz);
    if (!buf) { fail_msg("malloc", ENOMEM); close(fd); unlink(a->path); sync_gate_wait_worker(a->gate); return NULL; }
    fill_pattern(buf, a->sz);
    int warm_ok = (write_exact(fd, buf, a->sz) == 0 && do_sync(fd, a->mode) == 0);
    sync_gate_wait_worker(a->gate);
    if (warm_ok) {
        for (int i = 0; i < a->ops; i++) {
            if (write_exact(fd, buf, a->sz) != 0 || do_sync(fd, a->mode) != 0) break;
        }
    }
    if (close(fd) != 0) fail_msg("close(conc)", errno);
    if (unlink(a->path) != 0) fail_msg("unlink(conc)", errno);
    free(buf);
    return NULL;
}

static void bench_conc_sync(const char *dir, int nf, size_t sz, int ops, const char *label) {
    if (nf < 1 || nf > 16) die("bench_conc_sync", EINVAL);
    pthread_t th[16]; conc_sync_t args[16];
    sync_start_gate_t gate;
    sync_gate_init(&gate, nf);
    for (int i = 0; i < nf; i++) {
        int pn = snprintf(args[i].path, sizeof(args[i].path), "%s/cs_%s_%d.bin", dir, label, i);
        if (pn < 0 || (size_t)pn >= sizeof(args[i].path)) die("snprintf", ENAMETOOLONG);
        args[i].sz = sz; args[i].ops = ops; args[i].mode = SYNC_BARRIER_STABLE; args[i].gate = &gate;
    }
    for (int i = 0; i < nf; i++) {
        int rc = pthread_create(&th[i], NULL, conc_sync_w, &args[i]);
        if (rc != 0) die("pthread_create", rc);
    }
    uint64_t t0 = sync_gate_release_all(&gate);
    for (int i = 0; i < nf; i++) {
        int rc = pthread_join(th[i], NULL);
        if (rc != 0) die("pthread_join", rc);
    }
    double s = (double)(now_ns() - t0) / 1e9;
    sync_gate_destroy(&gate);
    if (atomic_load(&g_failed)) exit(1);
    double tot = (double)(nf * ops);
    printf("SYNC_CONC %-18s files=%d sz=%7zuB: %6.1f agg/s (%5.1f/file) | %7.1f MiB/s\n",
           label, nf, sz, tot / s, (tot / nf) / s, (tot * (double)sz / (1024.0 * 1024.0)) / s);
}

static void bench_sync_conc_sweep(const char *dir) {
    bench_conc_sync(dir, 1, 65536, 60, "1f_64K");
    bench_conc_sync(dir, 2, 65536, 60, "2f_64K");
    bench_conc_sync(dir, 3, 65536, 60, "3f_64K");
    bench_conc_sync(dir, 4, 65536, 60, "4f_64K");
    bench_conc_sync(dir, 9, 65536, 60, "9f_64K");
    bench_conc_sync(dir, 4, 1048576, 40, "4f_1M");
}

static void bench_sync_curve(const char *dir) {
    size_t sizes[] = { 4096, 65536, 262144, 1048576, 4194304, 8388608, 16777216, 33554432 };
    int counts[]   = {   60,    60,     50,      40,      30,      20,       15,       10 };
    for (int si = 0; si < 8; si++) {
        char path[640];
        int pn = snprintf(path, sizeof(path), "%s/sync_%zu.bin", dir, sizes[si]);
        if (pn < 0 || (size_t)pn >= sizeof(path)) die("snprintf", ENAMETOOLONG);
        int fd = open(path, O_CREAT | O_RDWR | O_EXCL, 0644);
        if (fd < 0) die("open(sync)", errno);
        uint8_t *buf = malloc(sizes[si]);
        if (!buf) die("malloc", ENOMEM);
        fill_pattern(buf, sizes[si]);
        if (write_exact(fd, buf, sizes[si]) != 0 || do_sync(fd, SYNC_BARRIER_STABLE) != 0) { close(fd); unlink(path); exit(1); }
        uint64_t lats[64];
        uint64_t t0 = now_ns();
        for (int i = 0; i < counts[si]; i++) {
            uint64_t s0 = now_ns();
            if (write_exact(fd, buf, sizes[si]) != 0 || do_sync(fd, SYNC_BARRIER_STABLE) != 0) { close(fd); unlink(path); exit(1); }
            lats[i] = now_ns() - s0;
        }
        double s = (double)(now_ns() - t0) / 1e9;
        qsort(lats, (size_t)counts[si], sizeof(uint64_t), cmp_u64);
        printf("SYNC_STABLE sz=%8zuB: %6.1f sync/s | %8.1f MiB/s | mean=%5.2f ms p50=%5.2f ms\n",
               sizes[si], counts[si] / s, (counts[si] * (double)sizes[si] / (1024.0 * 1024.0)) / s,
               (s * 1e3) / counts[si], (double)lats[counts[si] / 2] / 1e6);
        if (close(fd) != 0) die("close(sync)", errno);
        if (unlink(path) != 0) die("unlink(sync)", errno);
        free(buf);
    }
    size_t osz[] = { 4096, 1048576 };
    for (int oi = 0; oi < 2; oi++) {
        char path[640];
        int pn = snprintf(path, sizeof(path), "%s/ord_%zu.bin", dir, osz[oi]);
        if (pn < 0 || (size_t)pn >= sizeof(path)) die("snprintf", ENAMETOOLONG);
        int fd = open(path, O_CREAT | O_RDWR | O_EXCL, 0644);
        if (fd < 0) die("open(ord)", errno);
        uint8_t *buf = malloc(osz[oi]); if (!buf) die("malloc", ENOMEM);
        fill_pattern(buf, osz[oi]);
        uint64_t lats[60];
        uint64_t t0 = now_ns();
        for (int i = 0; i < 60; i++) {
            uint64_t s0 = now_ns();
            if (write_exact(fd, buf, osz[oi]) != 0 || do_sync(fd, SYNC_BARRIER_ORDERED) != 0) { close(fd); unlink(path); exit(1); }
            lats[i] = now_ns() - s0;
        }
        double s = (double)(now_ns() - t0) / 1e9;
        qsort(lats, 60, sizeof(uint64_t), cmp_u64);
        printf("SYNC_ORDERED sz=%7zuB: %6.1f sync/s | %8.1f MiB/s | mean=%5.3f ms p50=%5.3f ms\n",
               osz[oi], 60.0 / s, (60.0 * (double)osz[oi] / (1024.0 * 1024.0)) / s,
               (s * 1e3) / 60.0, (double)lats[30] / 1e6);
        if (close(fd) != 0) die("close(ord)", errno);
        if (unlink(path) != 0) die("unlink(ord)", errno);
        free(buf);
    }
    {
        char path[640];
        int pn = snprintf(path, sizeof(path), "%s/sust.bin", dir);
        if (pn < 0 || (size_t)pn >= sizeof(path)) die("snprintf", ENAMETOOLONG);
        int fd = open(path, O_CREAT | O_RDWR | O_EXCL, 0644);
        if (fd < 0) die("open(sust)", errno);
        size_t bsz = 32 * 1024 * 1024;
        uint8_t *buf = malloc(bsz); if (!buf) die("malloc", ENOMEM);
        fill_pattern(buf, bsz);
        uint64_t t0 = now_ns();
        for (int i = 0; i < 48; i++) {
            if (write_exact(fd, buf, bsz) != 0 || do_sync(fd, SYNC_BARRIER_STABLE) != 0) { close(fd); unlink(path); exit(1); }
        }
        double s = (double)(now_ns() - t0) / 1e9;
        printf("SYNC_SUST 1.5GiB (48x32M): %8.1f MiB/s (mean %5.2f ms/32M)\n", (48.0 * 32.0) / s, (s * 1e3) / 48.0);
        if (close(fd) != 0) die("close(sust)", errno);
        if (unlink(path) != 0) die("unlink(sust)", errno);
        free(buf);
    }
    bench_sync_conc_sweep(dir);
}

static int rfull(int fd, uint8_t *b, size_t n) {
    size_t g = 0;
    while (g < n) {
        ssize_t r = recv(fd, b + g, n - g, 0);
        if (r < 0) { if (errno == EINTR) continue; fail_msg("recv", errno); return -1; }
        if (r == 0) { fail_msg("recv(eof)", ECONNRESET); return -1; }
        g += (size_t)r;
    }
    return 0;
}
static int wfull(int fd, const uint8_t *b, size_t n) {
    size_t s = 0;
    while (s < n) {
        ssize_t w = send(fd, b + s, n - s, 0);
        if (w < 0) { if (errno == EINTR) continue; fail_msg("send", errno); return -1; }
        if (w == 0) { fail_msg("send(eof)", EPIPE); return -1; }
        s += (size_t)w;
    }
    return 0;
}

typedef struct { int fd; size_t req_sz; size_t resp_sz; int iters; int is_srv; int bulk; } rr_t;
static void *rr_worker(void *p) {
    rr_t *a = (rr_t *)p;
    int one = 1;
    if (setsockopt(a->fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one)) != 0) fail_msg("TCP_NODELAY", errno);
    if (a->bulk) {
        size_t chunk = 4 * 1024 * 1024;
        uint8_t *buf = malloc(chunk);
        if (!buf) { fail_msg("malloc", ENOMEM); close(a->fd); return NULL; }
        if (a->is_srv) fill_pattern(buf, chunk);
        size_t rem = a->resp_sz * (size_t)a->iters;
        while (rem > 0) {
            size_t take = rem < chunk ? rem : chunk;
            int rc = a->is_srv ? wfull(a->fd, buf, take) : rfull(a->fd, buf, take);
            if (rc != 0) break;
            rem -= take;
        }
        free(buf);
        if (close(a->fd) != 0) fail_msg("close(bulk)", errno);
        return NULL;
    }
    uint8_t *req = malloc(a->req_sz), *resp = malloc(a->resp_sz);
    if (!req || !resp) { fail_msg("malloc", ENOMEM); free(req); free(resp); close(a->fd); return NULL; }
    memset(req, 'A', a->req_sz); memset(resp, 'B', a->resp_sz);
    for (int i = 0; i < a->iters; i++) {
        if (a->is_srv) { if (rfull(a->fd, req, a->req_sz) != 0 || wfull(a->fd, resp, a->resp_sz) != 0) break; }
        else           { if (wfull(a->fd, req, a->req_sz) != 0 || rfull(a->fd, resp, a->resp_sz) != 0) break; }
    }
    free(req); free(resp);
    if (close(a->fd) != 0) fail_msg("close(rr)", errno);
    return NULL;
}

static void bench_rr_2proc(int conns, size_t req_sz, size_t resp_sz, int iters, int bulk, const char *label) {
    int lfd = socket(AF_INET, SOCK_STREAM, 0);
    if (lfd < 0) die("socket", errno);
    int one = 1;
    if (setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one)) != 0) die("SO_REUSEADDR", errno);
    struct sockaddr_in sa = {0};
    sa.sin_family = AF_INET; sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    if (bind(lfd, (struct sockaddr *)&sa, sizeof(sa)) != 0) die("bind", errno);
    socklen_t sl = sizeof(sa);
    if (getsockname(lfd, (struct sockaddr *)&sa, &sl) != 0) die("getsockname", errno);
    int port = ntohs(sa.sin_port);
    if (listen(lfd, 128) != 0) die("listen", errno);

    pid_t pid = fork();
    if (pid < 0) die("fork", errno);
    if (pid == 0) {
        pthread_t th[64]; rr_t args[64];
        for (int i = 0; i < conns; i++) {
            int cfd = accept(lfd, NULL, NULL);
            if (cfd < 0) _exit(2);
            args[i] = (rr_t){ cfd, req_sz, resp_sz, iters, 1, bulk };
            if (pthread_create(&th[i], NULL, rr_worker, &args[i]) != 0) _exit(3);
        }
        for (int i = 0; i < conns; i++) {
            if (pthread_join(th[i], NULL) != 0) _exit(5);
        }
        if (close(lfd) != 0) _exit(6);
        _exit(atomic_load(&g_failed) ? 4 : 0);
    }
    if (close(lfd) != 0) die("close(parent_lfd)", errno);

    pthread_t th[64]; rr_t args[64];
    uint64_t t0 = now_ns();
    for (int i = 0; i < conns; i++) {
        int fd = socket(AF_INET, SOCK_STREAM, 0);
        if (fd < 0) die("socket(cli)", errno);
        struct sockaddr_in dst = {0}; dst.sin_family = AF_INET; dst.sin_port = htons((uint16_t)port);
        if (inet_pton(AF_INET, "127.0.0.1", &dst.sin_addr) != 1) die("inet_pton", EINVAL);
        if (connect(fd, (struct sockaddr *)&dst, sizeof(dst)) != 0) die("connect", errno);
        args[i] = (rr_t){ fd, req_sz, resp_sz, iters, 0, bulk };
        int rc = pthread_create(&th[i], NULL, rr_worker, &args[i]);
        if (rc != 0) die("pthread_create", rc);
    }
    for (int i = 0; i < conns; i++) {
        int rc = pthread_join(th[i], NULL);
        if (rc != 0) die("pthread_join", rc);
    }
    double secs = (double)(now_ns() - t0) / 1e9;
    int st = 0;
    if (waitpid(pid, &st, 0) < 0) die("waitpid", errno);
    if (!WIFEXITED(st) || WEXITSTATUS(st) != 0 || atomic_load(&g_failed)) {
        fprintf(stderr, "hw_ceiling_probe: loopback worker failed (child status=%d)\n", st);
        exit(1);
    }
    double total_ops = (double)conns * iters;
    double mib = total_ops * (double)(resp_sz > req_sz ? resp_sz : req_sz) / (1024.0 * 1024.0);
    if (bulk) {
        printf("LO0_2P %-22s c=%2d: %8.1f MiB/s (%.2f GiB/s)\n", label, conns, mib / secs, (mib / 1024.0) / secs);
    } else {
        printf("LO0_2P %-22s c=%2d: %9.1f req/s | %8.1f MiB/s (mean %6.1f us)\n",
               label, conns, total_ops / secs, mib / secs, (secs * 1e6 * conns) / total_ops);
    }
}

int main(int argc, char **argv) {
    const char *base_dir = "/tmp";
    int sync_conc_only = 0;
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--sync-conc-only") == 0) {
            sync_conc_only = 1;
        } else {
            base_dir = argv[i];
        }
    }
    char work_dir[512];
    int n = snprintf(work_dir, sizeof(work_dir), "%s/sanguine_hw_probe.XXXXXX", base_dir);
    if (n < 0 || (size_t)n >= sizeof(work_dir)) die("snprintf", ENAMETOOLONG);
    if (!mkdtemp(work_dir)) die("mkdtemp", errno);

    if (sync_conc_only) {
        printf("=== SYNC_CONC SWEEP ===\n");
        bench_sync_conc_sweep(work_dir);
        if (rmdir(work_dir) != 0) die("rmdir", errno);
        return atomic_load(&g_failed) ? 1 : 0;
    }

    verify_neon_gf256();
    printf("=== 1. MEMORY BANDWIDTH ===\n");
    bench_memcpy(1); bench_memcpy(4); bench_memcpy(8);
    printf("\n=== 2. CPU HARDWARE CRYPTO & VERIFIED ERASURE ===\n");
    bench_crypto("HW SHA-256", CRYPTO_BENCH_SHA256, 1, 1024 * 1024, 500);
    bench_crypto("HW SHA-256", CRYPTO_BENCH_SHA256, 8, 1024 * 1024, 500);
    bench_crypto("MD5", CRYPTO_BENCH_MD5, 1, 1024 * 1024, 300);
    bench_crypto("MD5", CRYPTO_BENCH_MD5, 8, 1024 * 1024, 300);
#if defined(__aarch64__) && defined(__ARM_FEATURE_CRC32)
    bench_crypto("ARMv8 HW CRC32C", CRYPTO_BENCH_CRC32C, 1, 1024 * 1024, 1000);
    bench_crypto("ARMv8 HW CRC32C", CRYPTO_BENCH_CRC32C, 8, 1024 * 1024, 1000);
#endif
#if defined(__aarch64__)
    bench_crypto("NEON GF256 mul-xor", CRYPTO_BENCH_NEON_GF256, 1, 1024 * 1024, 1000);
    bench_crypto("NEON GF256 mul-xor", CRYPTO_BENCH_NEON_GF256, 8, 1024 * 1024, 1000);
#endif
    bench_sigv4(1); bench_sigv4(8);
    printf("\n=== 3. COLD NVME & PAGE CACHE ===\n");
    bench_nvme(work_dir);
    printf("\n=== 4. STABLE/ORDERED SYNC CURVE ===\n");
    bench_sync_curve(work_dir);
    printf("\n=== 5. 2-PROCESS LOOPBACK ===\n");
    bench_rr_2proc(1, 0, 4 * 1024 * 1024, 128, 1, "BULK_1c_512M");
    bench_rr_2proc(16, 220, 220, 20000, 0, "HEAD_4K_c16");
    bench_rr_2proc(16, 220, 4096 + 220, 20000, 0, "GET_4K_c16");
    bench_rr_2proc(16, 220, 65536 + 220, 4000, 0, "GET_64K_c16");
    bench_rr_2proc(8, 220, 25000 + 220, 5000, 0, "LIST_100k_25KB_c8");
    bench_rr_2proc(8, 220, 262144 + 220, 2000, 0, "RANGE_256K_c8");
    bench_rr_2proc(16, 220, 1048576 + 220, 400, 0, "GET_1M_c16");
    bench_rr_2proc(8, 220, 16777216 + 220, 40, 0, "GET_16M_c8");
    bench_rr_2proc(4, 220, 67108864 + 220, 20, 0, "GET_64M_c4");
    bench_rr_2proc(16, 1048576 + 220, 220, 400, 0, "PUT_1M_wire_c16");
    bench_rr_2proc(4, 67108864 + 220, 220, 20, 0, "PUT_64M_wire_c4");

    if (rmdir(work_dir) != 0) die("rmdir", errno);
    return atomic_load(&g_failed) ? 1 : 0;
}
