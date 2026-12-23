/**
 * @file    test_sbpipe.c
 * @brief   Functional, boundary, signal, poll, -EFAULT, and concurrency tests (TC-02..TC-14).
 * @author  Vu Van Tien (23020873)
 * @version 1.0
 * @date    2026-12-17
 */

#include "sbpipe_test_common.h"

#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <unistd.h>

#define TEST_WAIT_MS             (200U)
#define TEST_MIN_BLOCK_MS        (150U)
#define TEST_ATOMIC_WRITERS      (6U)
#define TEST_ATOMIC_FRAMES_EACH  (2000U)
#define TEST_FRAME_SYNC          (UINT8_C(0xA5))
#define TEST_SEED_LEN            (16U)

#define TEST_CHECK(cond, label, tag)                                \
    do                                                              \
    {                                                               \
        if (!(cond))                                                \
        {                                                           \
            fprintf(stderr, "  FAIL [%s] line %d\n", (tag), __LINE__); \
            goto label;                                             \
        }                                                           \
    } while (0)

typedef bool (*test_fn_t)(void);

typedef struct test_entry
{
    const char *p_id;
    const char *p_name;
    test_fn_t p_fn;
} test_entry_t;

typedef struct blocking_io_ctx
{
    int fd;
    bool is_write;
    uint8_t buf[128];
    size_t req_len;
    ssize_t ret;
    int err_no;
    uint64_t elapsed_ms;
    volatile sig_atomic_t finished;
} blocking_io_ctx_t;

typedef struct atomic_writer_ctx
{
    uint32_t writer_id;
    size_t frame_len;
    uint32_t count;
    atomic_bool *p_stop;
    atomic_uint *p_active;
    bool failed;
} atomic_writer_ctx_t;

typedef struct poll_ctx
{
    int fd;
    short events;
    int timeout_ms;
    int ret;
    short revents;
    uint64_t elapsed_ms;
} poll_ctx_t;

static volatile sig_atomic_t s_sig1_hits = 0;
static volatile sig_atomic_t s_sig2_hits = 0;

/** @brief Signal handlers for TC-12 (non-restarting and SA_RESTART). */
static void test_sig1_handler(int sig_num)
{
    (void)sig_num;
    s_sig1_hits += 1;
}

static void test_sig2_handler(int sig_num)
{
    (void)sig_num;
    s_sig2_hits += 1;
}

/** @brief Close FD if valid and reset to -1. */
static void test_close_fd(int *p_fd)
{
    if (*p_fd >= 0)
    {
        (void)close(*p_fd);
        *p_fd = -1;
    }
}

/** @brief Drain any leftover bytes from @p p_path using O_NONBLOCK. */
static bool test_drain(const char *p_path)
{
    uint8_t sink[512];
    int fd = open(p_path, O_RDONLY | O_NONBLOCK);

    if (fd < 0)
    {
        return false;
    }
    while (read(fd, sink, sizeof(sink)) > 0)
    {
    }
    (void)close(fd);
    return true;
}

/** @brief Write or read exactly @p len bytes, retrying on EINTR. */
static bool test_io_exact(int fd, uint8_t *p_buf, size_t len, bool is_write)
{
    size_t off = 0U;

    while (off < len)
    {
        ssize_t n = is_write ? write(fd, p_buf + off, len - off) : read(fd, p_buf + off, len - off);
        if ((n < 0) && (errno == EINTR))
        {
            continue;
        }
        if (n <= 0)
        {
            return false;
        }
        off += (size_t)n;
    }
    return true;
}

/** @brief Worker executing one blocking read() or write() and recording latency. */
static void *test_blocking_io_worker(void *p_arg)
{
    blocking_io_ctx_t *p_ctx = (blocking_io_ctx_t *)p_arg;
    uint64_t t0 = sbpipe_now_ms();

    errno = 0;
    p_ctx->ret = p_ctx->is_write ? write(p_ctx->fd, p_ctx->buf, p_ctx->req_len)
                                 : read(p_ctx->fd, p_ctx->buf, p_ctx->req_len);
    p_ctx->err_no = errno;
    p_ctx->elapsed_ms = sbpipe_now_ms() - t0;
    p_ctx->finished = 1;
    return NULL;
}

/** @brief Worker executing one blocking poll() call. */
static void *test_poll_worker(void *p_arg)
{
    poll_ctx_t *p_ctx = (poll_ctx_t *)p_arg;
    struct pollfd pfd = { p_ctx->fd, p_ctx->events, 0 };
    uint64_t t0 = sbpipe_now_ms();

    p_ctx->ret = poll(&pfd, 1U, p_ctx->timeout_ms);
    p_ctx->revents = pfd.revents;
    p_ctx->elapsed_ms = sbpipe_now_ms() - t0;
    return NULL;
}

/** @brief Run non-blocking poll(timeout=0) and return poll() result + revents. */
static int test_poll_now(int fd, short events, short *p_revents)
{
    struct pollfd pfd = { fd, events, 0 };
    int ret = poll(&pfd, 1U, 0);

    *p_revents = pfd.revents;
    return ret;
}

/** @brief Writer thread emitting self-framed <= 64B atomic messages for TC-10(B). */
static void *test_atomic_writer(void *p_arg)
{
    atomic_writer_ctx_t *p_ctx = (atomic_writer_ctx_t *)p_arg;
    uint8_t frame[SBPIPE_ATOMIC_MAX_BYTES];
    uint8_t xor_sum = 0U;
    size_t idx;
    uint32_t seq;
    int fd;

    frame[0] = TEST_FRAME_SYNC;
    frame[1] = (uint8_t)p_ctx->frame_len;
    for (idx = 2U; idx < (p_ctx->frame_len - 1U); idx++)
    {
        frame[idx] = (uint8_t)('A' + p_ctx->writer_id);
    }
    for (idx = 0U; idx < (p_ctx->frame_len - 1U); idx++)
    {
        xor_sum ^= frame[idx];
    }
    frame[p_ctx->frame_len - 1U] = xor_sum;

    fd = open(SBPIPE_DEV0_PATH, O_WRONLY);
    if (fd < 0)
    {
        p_ctx->failed = true;
        atomic_fetch_sub(p_ctx->p_active, 1U);
        return NULL;
    }

    for (seq = 0U; (seq < p_ctx->count) && !atomic_load(p_ctx->p_stop); seq++)
    {
        ssize_t n;
        do
        {
            n = write(fd, frame, p_ctx->frame_len);
        } while ((n < 0) && (errno == EINTR));

        if (n != (ssize_t)p_ctx->frame_len)
        {
            p_ctx->failed = true;
            break;
        }
    }
    (void)close(fd);
    atomic_fetch_sub(p_ctx->p_active, 1U);
    return NULL;
}

/** @brief Helper for TC-02: verify /dev/sbpipe0 accepts exactly @p cap bytes before -EAGAIN. */
static bool test_check_capacity(size_t cap)
{
    uint8_t *p_buf = (uint8_t *)malloc(cap);
    uint8_t extra = UINT8_C(0x7F);
    int fd_w = -1;
    bool ok = false;

    if ((p_buf == NULL) || !test_drain(SBPIPE_DEV0_PATH))
    {
        free(p_buf);
        return false;
    }
    memset(p_buf, 0x42, cap);

    fd_w = open(SBPIPE_DEV0_PATH, O_WRONLY | O_NONBLOCK);
    TEST_CHECK(fd_w >= 0, cleanup, "TC-02 open");
    TEST_CHECK(write(fd_w, p_buf, cap) == (ssize_t)cap, cleanup, "TC-02 fill");

    errno = 0;
    TEST_CHECK((write(fd_w, &extra, 1U) == -1) && (errno == EAGAIN), cleanup, "TC-02 full");
    ok = true;

cleanup:
    test_close_fd(&fd_w);
    free(p_buf);
    (void)test_drain(SBPIPE_DEV0_PATH);
    return ok;
}

/** @brief TC-03: Device isolation between /dev/sbpipe0 and /dev/sbpipe1. */
static bool test_tc03_isolation(void)
{
    uint8_t m0[] = "DEV0_ALPHA";
    uint8_t m1[] = "DEV1_OMEGA_2";
    uint8_t full[SBPIPE_DEFAULT_CAP_BYTES];
    uint8_t rx[32];
    int w0 = -1, r0 = -1, w1 = -1, r1 = -1;
    bool ok = false;

    TEST_CHECK(test_drain(SBPIPE_DEV0_PATH) && test_drain(SBPIPE_DEV1_PATH), cleanup, "TC-03 drain");
    w0 = open(SBPIPE_DEV0_PATH, O_WRONLY | O_NONBLOCK);
    r0 = open(SBPIPE_DEV0_PATH, O_RDONLY | O_NONBLOCK);
    w1 = open(SBPIPE_DEV1_PATH, O_WRONLY | O_NONBLOCK);
    r1 = open(SBPIPE_DEV1_PATH, O_RDONLY | O_NONBLOCK);
    TEST_CHECK((w0 >= 0) && (r0 >= 0) && (w1 >= 0) && (r1 >= 0), cleanup, "TC-03 open");

    TEST_CHECK(test_io_exact(w0, m0, sizeof(m0) - 1U, true), cleanup, "TC-03 w0");
    TEST_CHECK(test_io_exact(w1, m1, sizeof(m1) - 1U, true), cleanup, "TC-03 w1");
    TEST_CHECK((read(r1, rx, sizeof(rx)) == (ssize_t)(sizeof(m1) - 1U)) &&
               (memcmp(rx, m1, sizeof(m1) - 1U) == 0), cleanup, "TC-03 r1");
    TEST_CHECK((read(r0, rx, sizeof(rx)) == (ssize_t)(sizeof(m0) - 1U)) &&
               (memcmp(rx, m0, sizeof(m0) - 1U) == 0), cleanup, "TC-03 r0");

    /* Filling sbpipe0 must not block sbpipe1; closing w1 must not EOF sbpipe0 */
    memset(full, 0xCC, sizeof(full));
    TEST_CHECK(write(w0, full, sizeof(full)) == (ssize_t)sizeof(full), cleanup, "TC-03 fill0");
    TEST_CHECK(write(w1, m1, sizeof(m1) - 1U) == (ssize_t)(sizeof(m1) - 1U), cleanup, "TC-03 w1 full0");

    test_close_fd(&w1);
    TEST_CHECK(test_drain(SBPIPE_DEV1_PATH), cleanup, "TC-03 drain1");
    TEST_CHECK(read(r1, rx, sizeof(rx)) == 0, cleanup, "TC-03 eof1");
    TEST_CHECK(read(r0, rx, 16U) == 16, cleanup, "TC-03 still0");
    ok = true;

cleanup:
    test_close_fd(&w0);
    test_close_fd(&r0);
    test_close_fd(&w1);
    test_close_fd(&r1);
    (void)test_drain(SBPIPE_DEV0_PATH);
    (void)test_drain(SBPIPE_DEV1_PATH);
    return ok;
}

/** @brief TC-04: Stream semantics (lseek, pread, pwrite all return -ESPIPE). */
static bool test_tc04_stream_espipe(void)
{
    uint8_t byte_v = UINT8_C(0x55);
    int fd = open(SBPIPE_DEV0_PATH, O_RDWR);
    bool ok = false;

    TEST_CHECK(fd >= 0, cleanup, "TC-04 open");
    errno = 0;
    TEST_CHECK((lseek(fd, 0, SEEK_SET) == (off_t)-1) && (errno == ESPIPE), cleanup, "SEEK_SET");
    errno = 0;
    TEST_CHECK((lseek(fd, 0, SEEK_CUR) == (off_t)-1) && (errno == ESPIPE), cleanup, "SEEK_CUR");
    errno = 0;
    TEST_CHECK((lseek(fd, 0, SEEK_END) == (off_t)-1) && (errno == ESPIPE), cleanup, "SEEK_END");
    errno = 0;
    TEST_CHECK((pread(fd, &byte_v, 1U, 0) == -1) && (errno == ESPIPE), cleanup, "pread");
    errno = 0;
    TEST_CHECK((pwrite(fd, &byte_v, 1U, 0) == -1) && (errno == ESPIPE), cleanup, "pwrite");
    ok = true;

cleanup:
    test_close_fd(&fd);
    return ok;
}

/** @brief TC-05: FIFO ordering, removal on read, zero-length I/O, and wrap-around. */
static bool test_tc05_fifo_wraparound(void)
{
    uint8_t pat_a[3000];
    uint8_t pat_b[3000];
    uint8_t rx[3000];
    size_t idx;
    int fd_w = -1, fd_r = -1;
    bool ok = false;

    for (idx = 0U; idx < sizeof(pat_a); idx++)
    {
        pat_a[idx] = (uint8_t)((idx * 7U + 3U) & 0xFFU);
        pat_b[idx] = (uint8_t)((idx * 11U + 19U) & 0xFFU);
    }

    TEST_CHECK(test_drain(SBPIPE_DEV0_PATH), cleanup, "TC-05 drain");
    fd_w = open(SBPIPE_DEV0_PATH, O_WRONLY | O_NONBLOCK);
    fd_r = open(SBPIPE_DEV0_PATH, O_RDONLY | O_NONBLOCK);
    TEST_CHECK((fd_w >= 0) && (fd_r >= 0), cleanup, "TC-05 open");

    TEST_CHECK((write(fd_w, pat_a, 0U) == 0) && (read(fd_r, rx, 0U) == 0), cleanup, "TC-05 zero");
    TEST_CHECK(test_io_exact(fd_w, pat_a, sizeof(pat_a), true), cleanup, "TC-05 write A");
    TEST_CHECK(test_io_exact(fd_r, rx, 2000U, false) && (memcmp(rx, pat_a, 2000U) == 0),
               cleanup, "TC-05 read A1");
    TEST_CHECK(test_io_exact(fd_w, pat_b, sizeof(pat_b), true), cleanup, "TC-05 write B wrap");
    TEST_CHECK(test_io_exact(fd_r, rx, 1000U, false) && (memcmp(rx, pat_a + 2000U, 1000U) == 0),
               cleanup, "TC-05 read A2");
    TEST_CHECK(test_io_exact(fd_r, rx, 3000U, false) && (memcmp(rx, pat_b, 3000U) == 0),
               cleanup, "TC-05 read B wrap");

    errno = 0;
    TEST_CHECK((read(fd_r, rx, 16U) == -1) && (errno == EAGAIN), cleanup, "TC-05 empty");
    ok = true;

cleanup:
    test_close_fd(&fd_w);
    test_close_fd(&fd_r);
    (void)test_drain(SBPIPE_DEV0_PATH);
    return ok;
}

/** @brief TC-06: Blocking read() sleeps while empty with open writer and wakes on write. */
static bool test_tc06_blocking_read(void)
{
    uint8_t msg[] = "WAKEUP_DATA";
    blocking_io_ctx_t ctx;
    pthread_t tid;
    int fd_r = -1, fd_w = -1;
    bool ok = false;

    TEST_CHECK(test_drain(SBPIPE_DEV0_PATH), cleanup, "TC-06 drain");
    fd_r = open(SBPIPE_DEV0_PATH, O_RDONLY);
    fd_w = open(SBPIPE_DEV0_PATH, O_WRONLY);
    TEST_CHECK((fd_r >= 0) && (fd_w >= 0), cleanup, "TC-06 open");

    memset(&ctx, 0, sizeof(ctx));
    ctx.fd = fd_r;
    ctx.is_write = false;
    ctx.req_len = sizeof(ctx.buf);
    TEST_CHECK(pthread_create(&tid, NULL, test_blocking_io_worker, &ctx) == 0, cleanup, "TC-06 th");

    sbpipe_sleep_ms(TEST_WAIT_MS);
    TEST_CHECK(ctx.finished == 0, join_err, "TC-06 early wake");
    TEST_CHECK(test_io_exact(fd_w, msg, sizeof(msg) - 1U, true), join_err, "TC-06 write");
    (void)pthread_join(tid, NULL);

    TEST_CHECK((ctx.ret == (ssize_t)(sizeof(msg) - 1U)) &&
               (memcmp(ctx.buf, msg, sizeof(msg) - 1U) == 0) &&
               (ctx.elapsed_ms >= TEST_MIN_BLOCK_MS), cleanup, "TC-06 verify");
    ok = true;
    goto cleanup;

join_err:
    test_close_fd(&fd_w);
    (void)pthread_join(tid, NULL);
cleanup:
    test_close_fd(&fd_w);
    test_close_fd(&fd_r);
    return ok;
}

/** @brief TC-07: EOF semantics (immediate, multi-writer close, drain-before-EOF). */
static bool test_tc07_eof(void)
{
    uint8_t msg[] = "END";
    uint8_t rx[16];
    blocking_io_ctx_t ctx;
    pthread_t tid;
    int fd_r = -1, w1 = -1, w2 = -1;
    bool ok = false;

    TEST_CHECK(test_drain(SBPIPE_DEV0_PATH), cleanup, "TC-07 drain");
    fd_r = open(SBPIPE_DEV0_PATH, O_RDONLY);
    TEST_CHECK(fd_r >= 0, cleanup, "TC-07 open r");
    TEST_CHECK(read(fd_r, rx, sizeof(rx)) == 0, cleanup, "TC-07A immediate EOF");

    w1 = open(SBPIPE_DEV0_PATH, O_WRONLY);
    w2 = open(SBPIPE_DEV0_PATH, O_WRONLY);
    TEST_CHECK((w1 >= 0) && (w2 >= 0), cleanup, "TC-07 open w1/w2");

    memset(&ctx, 0, sizeof(ctx));
    ctx.fd = fd_r;
    ctx.req_len = sizeof(ctx.buf);
    TEST_CHECK(pthread_create(&tid, NULL, test_blocking_io_worker, &ctx) == 0, cleanup, "TC-07 th");

    sbpipe_sleep_ms(100U);
    test_close_fd(&w1);
    sbpipe_sleep_ms(120U);
    TEST_CHECK(ctx.finished == 0, join_err, "TC-07B woke with w2 open");

    test_close_fd(&w2);
    (void)pthread_join(tid, NULL);
    TEST_CHECK(ctx.ret == 0, cleanup, "TC-07B EOF after w2 close");

    /* Case C: data written before close is read first, then EOF */
    w1 = open(SBPIPE_DEV0_PATH, O_WRONLY);
    TEST_CHECK((w1 >= 0) && test_io_exact(w1, msg, sizeof(msg) - 1U, true), cleanup, "TC-07C w");
    test_close_fd(&w1);
    TEST_CHECK((read(fd_r, rx, sizeof(rx)) == (ssize_t)(sizeof(msg) - 1U)) &&
               (memcmp(rx, msg, sizeof(msg) - 1U) == 0), cleanup, "TC-07C data");
    TEST_CHECK(read(fd_r, rx, sizeof(rx)) == 0, cleanup, "TC-07C EOF");
    ok = true;
    goto cleanup;

join_err:
    test_close_fd(&w2);
    (void)pthread_join(tid, NULL);
cleanup:
    test_close_fd(&w1);
    test_close_fd(&w2);
    test_close_fd(&fd_r);
    return ok;
}

/** @brief TC-08: Partial write when len > 64 and exceeds free space (and len > capacity). */
static bool test_tc08_partial_write(void)
{
    uint8_t fill[4000];
    uint8_t extra[200];
    uint8_t huge[SBPIPE_DEFAULT_CAP_BYTES * 2U];
    uint8_t rx[SBPIPE_DEFAULT_CAP_BYTES];
    size_t idx;
    int fd_w = -1, fd_r = -1;
    bool ok = false;

    memset(fill, 0x11, sizeof(fill));
    memset(huge, 0x22, sizeof(huge));
    for (idx = 0U; idx < sizeof(extra); idx++)
    {
        extra[idx] = (uint8_t)(idx & 0xFFU);
    }

    TEST_CHECK(test_drain(SBPIPE_DEV0_PATH), cleanup, "TC-08 drain");
    fd_w = open(SBPIPE_DEV0_PATH, O_WRONLY);
    fd_r = open(SBPIPE_DEV0_PATH, O_RDONLY);
    TEST_CHECK((fd_w >= 0) && (fd_r >= 0), cleanup, "TC-08 open");

    TEST_CHECK(write(fd_w, fill, sizeof(fill)) == (ssize_t)sizeof(fill), cleanup, "TC-08 fill");
    TEST_CHECK(write(fd_w, extra, sizeof(extra)) == 96, cleanup, "TC-08 partial 96");
    TEST_CHECK(test_io_exact(fd_r, rx, sizeof(rx), false) &&
               (memcmp(rx, fill, sizeof(fill)) == 0) &&
               (memcmp(rx + sizeof(fill), extra, 96U) == 0), cleanup, "TC-08 verify");
    TEST_CHECK(write(fd_w, huge, sizeof(huge)) == (ssize_t)SBPIPE_DEFAULT_CAP_BYTES,
               cleanup, "TC-08 huge");
    ok = true;

cleanup:
    test_close_fd(&fd_w);
    test_close_fd(&fd_r);
    (void)test_drain(SBPIPE_DEV0_PATH);
    return ok;
}

/** @brief TC-09: Blocking write() sleeps when full and wakes when reader frees space. */
static bool test_tc09_blocking_write(void)
{
    uint8_t full[SBPIPE_DEFAULT_CAP_BYTES];
    uint8_t drain_buf[64];
    blocking_io_ctx_t ctx;
    pthread_t tid;
    int fd_w = -1, fd_r = -1;
    bool ok = false;

    memset(full, 0x33, sizeof(full));
    TEST_CHECK(test_drain(SBPIPE_DEV0_PATH), cleanup, "TC-09 drain");
    fd_w = open(SBPIPE_DEV0_PATH, O_WRONLY);
    fd_r = open(SBPIPE_DEV0_PATH, O_RDONLY);
    TEST_CHECK((fd_w >= 0) && (fd_r >= 0), cleanup, "TC-09 open");
    TEST_CHECK(test_io_exact(fd_w, full, sizeof(full), true), cleanup, "TC-09 fill");

    memset(&ctx, 0, sizeof(ctx));
    ctx.fd = fd_w;
    ctx.is_write = true;
    memset(ctx.buf, 0x77, sizeof(ctx.buf));
    ctx.req_len = 100U;
    TEST_CHECK(pthread_create(&tid, NULL, test_blocking_io_worker, &ctx) == 0, cleanup, "TC-09 th");

    sbpipe_sleep_ms(TEST_WAIT_MS);
    TEST_CHECK(ctx.finished == 0, join_err, "TC-09 early wake");
    TEST_CHECK(test_io_exact(fd_r, drain_buf, 50U, false), join_err, "TC-09 free 50");
    (void)pthread_join(tid, NULL);

    TEST_CHECK((ctx.ret == 50) && (ctx.elapsed_ms >= TEST_MIN_BLOCK_MS), cleanup, "TC-09 verify");
    ok = true;
    goto cleanup;

join_err:
    (void)test_drain(SBPIPE_DEV0_PATH);
    (void)pthread_join(tid, NULL);
cleanup:
    test_close_fd(&fd_w);
    test_close_fd(&fd_r);
    (void)test_drain(SBPIPE_DEV0_PATH);
    return ok;
}

/** @brief TC-10: Atomic <= 64B write (threshold non-split + 6-writer non-interleaving). */
static bool test_tc10_atomic_64b(void)
{
    uint8_t fill[SBPIPE_DEFAULT_CAP_BYTES - 30U];
    uint8_t drain_buf[64];
    uint8_t msg[SBPIPE_ATOMIC_MAX_BYTES];
    blocking_io_ctx_t w_ctx;
    pthread_t w_tid;
    const size_t lens[TEST_ATOMIC_WRITERS] = { 17U, 29U, 43U, 55U, 61U, 64U };
    atomic_writer_ctx_t w_ctxs[TEST_ATOMIC_WRITERS];
    pthread_t tids[TEST_ATOMIC_WRITERS];
    atomic_bool stop_writers = false;
    atomic_uint active_writers = TEST_ATOMIC_WRITERS;
    uint32_t expected = TEST_ATOMIC_WRITERS * TEST_ATOMIC_FRAMES_EACH;
    uint32_t got = 0U;
    uint32_t idx;
    int fd_nb = -1, fd_w = -1, fd_r = -1;
    bool ok = false;

    memset(fill, 0x20, sizeof(fill));
    memset(msg, 0x5A, sizeof(msg));
    TEST_CHECK(test_drain(SBPIPE_DEV0_PATH), cleanup, "TC-10 drain");

    /* Part A: 30B free -> EAGAIN; blocking sleeps at 30B & 50B, wakes at 70B */
    fd_nb = open(SBPIPE_DEV0_PATH, O_WRONLY | O_NONBLOCK);
    fd_w = open(SBPIPE_DEV0_PATH, O_WRONLY);
    fd_r = open(SBPIPE_DEV0_PATH, O_RDONLY);
    TEST_CHECK((fd_nb >= 0) && (fd_w >= 0) && (fd_r >= 0), cleanup, "TC-10A open");
    TEST_CHECK(test_io_exact(fd_w, fill, sizeof(fill), true), cleanup, "TC-10A fill");

    errno = 0;
    TEST_CHECK((write(fd_nb, msg, sizeof(msg)) == -1) && (errno == EAGAIN), cleanup, "TC-10A nb");

    memset(&w_ctx, 0, sizeof(w_ctx));
    w_ctx.fd = fd_w;
    w_ctx.is_write = true;
    memcpy(w_ctx.buf, msg, sizeof(msg));
    w_ctx.req_len = sizeof(msg);
    TEST_CHECK(pthread_create(&w_tid, NULL, test_blocking_io_worker, &w_ctx) == 0, cleanup, "10A th");

    sbpipe_sleep_ms(100U);
    TEST_CHECK(test_io_exact(fd_r, drain_buf, 20U, false), cleanup_a, "TC-10A free 20");
    sbpipe_sleep_ms(120U);
    TEST_CHECK(w_ctx.finished == 0, cleanup_a, "TC-10A woke at 50B");
    TEST_CHECK(test_io_exact(fd_r, drain_buf, 20U, false), cleanup_a, "TC-10A free 40");
    (void)pthread_join(w_tid, NULL);
    TEST_CHECK(w_ctx.ret == (ssize_t)SBPIPE_ATOMIC_MAX_BYTES, cleanup, "TC-10A ret 64");

    test_close_fd(&fd_nb);
    test_close_fd(&fd_w);
    test_close_fd(&fd_r);
    TEST_CHECK(test_drain(SBPIPE_DEV0_PATH), cleanup, "TC-10B drain");

    /* Part B: 6 concurrent writers emitting framed messages <= 64B */
    fd_r = open(SBPIPE_DEV0_PATH, O_RDONLY);
    TEST_CHECK(fd_r >= 0, cleanup, "TC-10B open r");

    for (idx = 0U; idx < TEST_ATOMIC_WRITERS; idx++)
    {
        w_ctxs[idx].writer_id = idx;
        w_ctxs[idx].frame_len = lens[idx];
        w_ctxs[idx].count = TEST_ATOMIC_FRAMES_EACH;
        w_ctxs[idx].p_stop = &stop_writers;
        w_ctxs[idx].p_active = &active_writers;
        w_ctxs[idx].failed = false;
        TEST_CHECK(pthread_create(&tids[idx], NULL, test_atomic_writer, &w_ctxs[idx]) == 0,
                   cleanup, "TC-10B spawn");
    }

    while (got < expected)
    {
        uint8_t hdr[2];
        uint8_t body[SBPIPE_ATOMIC_MAX_BYTES];
        size_t flen, blen, pos;
        uint8_t xsum;

        if (!test_io_exact(fd_r, hdr, 2U, false))
        {
            break;
        }
        flen = (size_t)hdr[1];
        if ((hdr[0] != TEST_FRAME_SYNC) || (flen < 4U) || (flen > SBPIPE_ATOMIC_MAX_BYTES))
        {
            fprintf(stderr, "  TC-10(B): interleaving at frame %u\n", got);
            break;
        }
        blen = flen - 2U;
        if (!test_io_exact(fd_r, body, blen, false))
        {
            break;
        }
        xsum = (uint8_t)(hdr[0] ^ hdr[1]);
        for (pos = 0U; pos < (blen - 1U); pos++)
        {
            if (body[pos] != body[0])
            {
                fprintf(stderr, "  TC-10(B): mixed bytes inside frame %u\n", got);
                goto join_b;
            }
            xsum ^= body[pos];
        }
        if (xsum != body[blen - 1U])
        {
            fprintf(stderr, "  TC-10(B): bad checksum at frame %u\n", got);
            break;
        }
        got += 1U;
    }

join_b:
    if (got != expected)
    {
        atomic_store(&stop_writers, true);
        while (atomic_load(&active_writers) > 0U)
        {
            (void)test_drain(SBPIPE_DEV0_PATH);
            sbpipe_sleep_ms(10U);
        }
    }
    for (idx = 0U; idx < TEST_ATOMIC_WRITERS; idx++)
    {
        (void)pthread_join(tids[idx], NULL);
    }
    ok = (got == expected);
    for (idx = 0U; idx < TEST_ATOMIC_WRITERS; idx++)
    {
        if (w_ctxs[idx].failed)
        {
            ok = false;
        }
    }
    goto cleanup;

cleanup_a:
    (void)test_drain(SBPIPE_DEV0_PATH);
    (void)pthread_join(w_tid, NULL);
cleanup:
    test_close_fd(&fd_nb);
    test_close_fd(&fd_w);
    test_close_fd(&fd_r);
    (void)test_drain(SBPIPE_DEV0_PATH);
    return ok;
}

/** @brief TC-11: O_NONBLOCK returns -EAGAIN whenever read/write would sleep. */
static bool test_tc11_nonblock(void)
{
    uint8_t buf[SBPIPE_DEFAULT_CAP_BYTES];
    int fd_r = -1, fd_w = -1;
    bool ok = false;

    memset(buf, 0x66, sizeof(buf));
    TEST_CHECK(test_drain(SBPIPE_DEV0_PATH), cleanup, "TC-11 drain");
    fd_r = open(SBPIPE_DEV0_PATH, O_RDONLY | O_NONBLOCK);
    fd_w = open(SBPIPE_DEV0_PATH, O_WRONLY | O_NONBLOCK);
    TEST_CHECK((fd_r >= 0) && (fd_w >= 0), cleanup, "TC-11 open");

    errno = 0;
    TEST_CHECK((read(fd_r, buf, 16U) == -1) && (errno == EAGAIN), cleanup, "TC-11 empty read");
    TEST_CHECK(write(fd_w, buf, sizeof(buf)) == (ssize_t)sizeof(buf), cleanup, "TC-11 fill");
    errno = 0;
    TEST_CHECK((write(fd_w, buf, 100U) == -1) && (errno == EAGAIN), cleanup, "TC-11 full write");
    TEST_CHECK(read(fd_r, buf, 30U) == 30, cleanup, "TC-11 free 30");
    errno = 0;
    TEST_CHECK((write(fd_w, buf, 64U) == -1) && (errno == EAGAIN), cleanup, "TC-11 atomic 64");
    ok = true;

cleanup:
    test_close_fd(&fd_w);
    test_close_fd(&fd_r);
    (void)test_drain(SBPIPE_DEV0_PATH);
    return ok;
}

/** @brief TC-12: Signal interruption returns -ERESTARTSYS (EINTR and SA_RESTART). */
static bool test_tc12_signal(void)
{
    struct sigaction sa1, sa2, old1, old2;
    blocking_io_ctx_t ctx;
    uint8_t full[SBPIPE_DEFAULT_CAP_BYTES];
    uint8_t msg[] = "RESTARTED!";
    pthread_t tid;
    int fd_r = -1, fd_w = -1;
    bool ok = false;

    TEST_CHECK(test_drain(SBPIPE_DEV0_PATH), cleanup, "TC-12 drain");
    memset(&sa1, 0, sizeof(sa1));
    sa1.sa_handler = test_sig1_handler;
    memset(&sa2, 0, sizeof(sa2));
    sa2.sa_handler = test_sig2_handler;
    sa2.sa_flags = SA_RESTART;

    if ((sigaction(SIGUSR1, &sa1, &old1) != 0) || (sigaction(SIGUSR2, &sa2, &old2) != 0))
    {
        return false;
    }

    fd_r = open(SBPIPE_DEV0_PATH, O_RDONLY);
    fd_w = open(SBPIPE_DEV0_PATH, O_WRONLY);
    TEST_CHECK((fd_r >= 0) && (fd_w >= 0), restore, "TC-12 open");

    /* A1: Sleeping read interrupted by non-restarting SIGUSR1 -> EINTR */
    s_sig1_hits = 0;
    memset(&ctx, 0, sizeof(ctx));
    ctx.fd = fd_r;
    ctx.req_len = 16U;
    TEST_CHECK(pthread_create(&tid, NULL, test_blocking_io_worker, &ctx) == 0, restore, "12A1 th");
    sbpipe_sleep_ms(120U);
    (void)pthread_kill(tid, SIGUSR1);
    (void)pthread_join(tid, NULL);
    TEST_CHECK((ctx.ret == -1) && (ctx.err_no == EINTR) && (s_sig1_hits > 0), restore, "12A1");

    /* A2: Sleeping write interrupted by non-restarting SIGUSR1 -> EINTR */
    memset(full, 0x44, sizeof(full));
    TEST_CHECK(test_io_exact(fd_w, full, sizeof(full), true), restore, "12A2 fill");
    s_sig1_hits = 0;
    memset(&ctx, 0, sizeof(ctx));
    ctx.fd = fd_w;
    ctx.is_write = true;
    ctx.req_len = 64U;
    TEST_CHECK(pthread_create(&tid, NULL, test_blocking_io_worker, &ctx) == 0, restore, "12A2 th");
    sbpipe_sleep_ms(120U);
    (void)pthread_kill(tid, SIGUSR1);
    (void)pthread_join(tid, NULL);
    TEST_CHECK((ctx.ret == -1) && (ctx.err_no == EINTR) && (s_sig1_hits > 0), restore, "12A2");

    /* B: SA_RESTART proves driver returned -ERESTARTSYS (kernel restarts read) */
    TEST_CHECK(test_drain(SBPIPE_DEV0_PATH), restore, "12B drain");
    s_sig2_hits = 0;
    memset(&ctx, 0, sizeof(ctx));
    ctx.fd = fd_r;
    ctx.req_len = sizeof(ctx.buf);
    TEST_CHECK(pthread_create(&tid, NULL, test_blocking_io_worker, &ctx) == 0, restore, "12B th");
    sbpipe_sleep_ms(120U);
    (void)pthread_kill(tid, SIGUSR2);
    sbpipe_sleep_ms(100U);
    TEST_CHECK(test_io_exact(fd_w, msg, sizeof(msg) - 1U, true), restore, "12B write");
    (void)pthread_join(tid, NULL);
    TEST_CHECK((s_sig2_hits > 0) && (ctx.ret == (ssize_t)(sizeof(msg) - 1U)) &&
               (memcmp(ctx.buf, msg, sizeof(msg) - 1U) == 0), restore, "12B restart");
    ok = true;

restore:
    (void)sigaction(SIGUSR1, &old1, NULL);
    (void)sigaction(SIGUSR2, &old2, NULL);
cleanup:
    test_close_fd(&fd_w);
    test_close_fd(&fd_r);
    (void)test_drain(SBPIPE_DEV0_PATH);
    return ok;
}

/** @brief TC-13: Invalid user pointers return -EFAULT with zero buffer mutation. */
static bool test_tc13_efault(void)
{
    uint8_t seed[TEST_SEED_LEN + 1U] = "SBPIPE_INVARIANT";
    void *volatile p_null = NULL;
    uint8_t adv[SBPIPE_DEFAULT_CAP_BYTES - 24U];
    uint8_t rx[32];
    size_t pg = (size_t)sysconf(_SC_PAGESIZE);
    void *p_map = MAP_FAILED;
    uint8_t *p_bad;
    uint8_t *p_cross;
    int fd_w = -1, fd_r = -1;
    bool ok = false;

    TEST_CHECK(test_drain(SBPIPE_DEV0_PATH), cleanup, "TC-13 drain");
    p_map = mmap(NULL, pg * 2U, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    TEST_CHECK(p_map != MAP_FAILED, cleanup, "TC-13 mmap");
    p_bad = (uint8_t *)p_map + pg;
    TEST_CHECK(mprotect(p_bad, pg, PROT_NONE) == 0, cleanup, "TC-13 mprotect");
    p_cross = p_bad - 8U;
    memset(p_cross, 0xEE, 8U);

    fd_w = open(SBPIPE_DEV0_PATH, O_WRONLY | O_NONBLOCK);
    fd_r = open(SBPIPE_DEV0_PATH, O_RDONLY | O_NONBLOCK);
    TEST_CHECK((fd_w >= 0) && (fd_r >= 0), cleanup, "TC-13 open");

    /* Position head/tail near wrap boundary, then seed 16-byte payload */
    memset(adv, 0x99, sizeof(adv));
    TEST_CHECK(test_io_exact(fd_w, adv, sizeof(adv), true) &&
               test_io_exact(fd_r, adv, sizeof(adv), false) &&
               test_io_exact(fd_w, seed, TEST_SEED_LEN, true), cleanup, "TC-13 seed");

    errno = 0;
    TEST_CHECK((read(fd_r, p_null, TEST_SEED_LEN) == -1) && (errno == EFAULT), cleanup, "r NULL");
    errno = 0;
    TEST_CHECK((read(fd_r, p_bad, TEST_SEED_LEN) == -1) && (errno == EFAULT), cleanup, "r PROT_NONE");
    errno = 0;
    TEST_CHECK((read(fd_r, p_cross, TEST_SEED_LEN) == -1) && (errno == EFAULT), cleanup, "r cross");

    errno = 0;
    TEST_CHECK((write(fd_w, p_null, TEST_SEED_LEN) == -1) && (errno == EFAULT), cleanup, "w NULL");
    errno = 0;
    TEST_CHECK((write(fd_w, p_bad, TEST_SEED_LEN) == -1) && (errno == EFAULT), cleanup, "w PROT_NONE");
    errno = 0;
    TEST_CHECK((write(fd_w, p_cross, TEST_SEED_LEN) == -1) && (errno == EFAULT), cleanup, "w cross");

    TEST_CHECK((read(fd_r, rx, sizeof(rx)) == (ssize_t)TEST_SEED_LEN) &&
               (memcmp(rx, seed, TEST_SEED_LEN) == 0), cleanup, "TC-13 intact");
    errno = 0;
    TEST_CHECK((read(fd_r, rx, sizeof(rx)) == -1) && (errno == EAGAIN), cleanup, "TC-13 no extra");
    ok = true;

cleanup:
    test_close_fd(&fd_w);
    test_close_fd(&fd_r);
    if (p_map != MAP_FAILED)
    {
        (void)munmap(p_map, pg * 2U);
    }
    (void)test_drain(SBPIPE_DEV0_PATH);
    return ok;
}

/** @brief TC-14: poll() readiness (empty, partial, full, blocking wakeups, POLLHUP). */
static bool test_tc14_poll(void)
{
    uint8_t full[SBPIPE_DEFAULT_CAP_BYTES];
    uint8_t sample[64];
    short rev = 0;
    poll_ctx_t p_ctx;
    pthread_t tid;
    int fd_r = -1, fd_w = -1;
    bool ok = false;

    memset(full, 0x55, sizeof(full));
    memset(sample, 0xAA, sizeof(sample));
    TEST_CHECK(test_drain(SBPIPE_DEV0_PATH), cleanup, "TC-14 drain");
    fd_r = open(SBPIPE_DEV0_PATH, O_RDONLY | O_NONBLOCK);
    fd_w = open(SBPIPE_DEV0_PATH, O_WRONLY | O_NONBLOCK);
    TEST_CHECK((fd_r >= 0) && (fd_w >= 0), cleanup, "TC-14 open");

    /* 1. Empty: not readable, writable */
    TEST_CHECK((test_poll_now(fd_r, POLLIN, &rev) == 0) && ((rev & POLLIN) == 0), cleanup, "14.1a");
    TEST_CHECK((test_poll_now(fd_w, POLLOUT, &rev) == 1) && ((rev & POLLOUT) != 0), cleanup, "14.1b");

    /* 2. Partial: readable & writable */
    TEST_CHECK(test_io_exact(fd_w, sample, sizeof(sample), true), cleanup, "14.2 w");
    TEST_CHECK((test_poll_now(fd_r, POLLIN | POLLOUT, &rev) == 1) &&
               ((rev & POLLIN) != 0) && ((rev & POLLOUT) != 0), cleanup, "14.2 poll");

    /* 3. Full: not writable; 4. Blocking poll(POLLOUT) wakes on read */
    TEST_CHECK(test_io_exact(fd_w, full, SBPIPE_DEFAULT_CAP_BYTES - sizeof(sample), true),
               cleanup, "14.3 fill");
    TEST_CHECK((test_poll_now(fd_w, POLLOUT, &rev) == 0) && ((rev & POLLOUT) == 0), cleanup, "14.3");

    p_ctx = (poll_ctx_t){ fd_w, POLLOUT, 2000, 0, 0, 0U };
    TEST_CHECK(pthread_create(&tid, NULL, test_poll_worker, &p_ctx) == 0, cleanup, "14.4 th");
    sbpipe_sleep_ms(TEST_WAIT_MS);
    TEST_CHECK(test_io_exact(fd_r, sample, sizeof(sample), false), cleanup, "14.4 r");
    (void)pthread_join(tid, NULL);
    TEST_CHECK((p_ctx.ret == 1) && ((p_ctx.revents & POLLOUT) != 0) &&
               (p_ctx.elapsed_ms >= TEST_MIN_BLOCK_MS), cleanup, "14.4 wake");

    /* 5. Blocking poll(POLLIN) wakes on write */
    TEST_CHECK(test_drain(SBPIPE_DEV0_PATH), cleanup, "14.5 drain");
    p_ctx = (poll_ctx_t){ fd_r, POLLIN, 2000, 0, 0, 0U };
    TEST_CHECK(pthread_create(&tid, NULL, test_poll_worker, &p_ctx) == 0, cleanup, "14.5 th");
    sbpipe_sleep_ms(TEST_WAIT_MS);
    TEST_CHECK(test_io_exact(fd_w, sample, 16U, true), cleanup, "14.5 w");
    (void)pthread_join(tid, NULL);
    TEST_CHECK((p_ctx.ret == 1) && ((p_ctx.revents & POLLIN) != 0) &&
               (p_ctx.elapsed_ms >= TEST_MIN_BLOCK_MS), cleanup, "14.5 wake");

    /* 6. Last writer close wakes poll(POLLIN) with POLLHUP */
    TEST_CHECK(test_drain(SBPIPE_DEV0_PATH), cleanup, "14.6 drain");
    p_ctx = (poll_ctx_t){ fd_r, POLLIN, 2000, 0, 0, 0U };
    TEST_CHECK(pthread_create(&tid, NULL, test_poll_worker, &p_ctx) == 0, cleanup, "14.6 th");
    sbpipe_sleep_ms(TEST_WAIT_MS);
    test_close_fd(&fd_w);
    (void)pthread_join(tid, NULL);
    TEST_CHECK((p_ctx.ret == 1) && ((p_ctx.revents & POLLHUP) != 0), cleanup, "14.6 HUP");
    ok = true;

cleanup:
    test_close_fd(&fd_w);
    test_close_fd(&fd_r);
    (void)test_drain(SBPIPE_DEV0_PATH);
    return ok;
}

int main(int argc, char *argv[])
{
    const test_entry_t tests[] =
    {
        { "TC-03", "Device isolation (/dev/sbpipe0 vs /dev/sbpipe1)",       test_tc03_isolation },
        { "TC-04", "Stream semantics: lseek/pread/pwrite -> -ESPIPE",       test_tc04_stream_espipe },
        { "TC-05", "FIFO read order, removal, and ring wrap-around",        test_tc05_fifo_wraparound },
        { "TC-06", "Blocking read sleeps when empty and wakes on write",    test_tc06_blocking_read },
        { "TC-07", "EOF semantics (immediate, multi-writer, drain+EOF)",    test_tc07_eof },
        { "TC-08", "Partial write when free < len (>64B and >capacity)",    test_tc08_partial_write },
        { "TC-09", "Blocking write sleeps when full and wakes on read",     test_tc09_blocking_write },
        { "TC-10", "Atomic <= 64B write (no split & 6-writer no interleave)", test_tc10_atomic_64b },
        { "TC-11", "O_NONBLOCK returns -EAGAIN instead of sleeping",        test_tc11_nonblock },
        { "TC-12", "Signal interruption returns -ERESTARTSYS",              test_tc12_signal },
        { "TC-13", "Invalid user pointer returns -EFAULT, buffer unchanged", test_tc13_efault },
        { "TC-14", "poll() readiness (POLLIN, POLLOUT, blocking, POLLHUP)", test_tc14_poll }
    };
    size_t count = sizeof(tests) / sizeof(tests[0]);
    size_t idx, passed = 0U, failed = 0U;

    if ((argc == 3) && (strcmp(argv[1], "--check-capacity") == 0))
    {
        unsigned long cap = strtoul(argv[2], NULL, 10);
        return ((cap > 0UL) && test_check_capacity((size_t)cap)) ? EXIT_SUCCESS : EXIT_FAILURE;
    }

    for (idx = 0U; idx < count; idx++)
    {
        uint64_t t0 = sbpipe_now_ms();
        bool res = tests[idx].p_fn();
        uint64_t dt = sbpipe_now_ms() - t0;

        printf("[%s] %s - %s (%" PRIu64 " ms)\n",
               res ? "PASS" : "FAIL", tests[idx].p_id, tests[idx].p_name, dt);
        fflush(stdout);
        passed += res ? 1U : 0U;
        failed += res ? 0U : 1U;
    }

    printf("Summary: %zu passed, %zu failed (total %zu)\n", passed, failed, count);
    return (failed == 0U) ? EXIT_SUCCESS : EXIT_FAILURE;
}
