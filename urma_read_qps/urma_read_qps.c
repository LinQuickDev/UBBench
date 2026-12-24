// SPDX-License-Identifier: MIT
/*
 * urma_read_qps: URMA / RDMA READ 极限 QPS 压测工具（独立于 umdk 源码树编译）
 *
 * 同一份源码编两个程序，压测框架、随机算法、统计口径完全一致，结果可直接对比：
 *   make        -> urma_read_qps  (依赖 liburma)
 *   make rdma   -> rdma_read_qps  (-DUSE_RDMA，依赖 libibverbs，RC QP，支持 RoCE 和 IB)
 * 下文的 jetty 在 RDMA 下对应 QP，jfc 对应 CQ。
 *
 * server: 注册 N 段连续内存，每段按固定 item_len 切成若干 item，等待 client 读
 * client: J 个 jetty，每个 jetty 一个发送线程 + 一个 poll 线程（或 -T single 合一），
 *         每批随机挑 B 个 item（默认 32），组成 B 个 READ WR 的链表一次 post，
 *         只在最后一个 WR 上产生 CQE（每批一个 CQE）。
 *
 * --op write 改测单边随机 WRITE：选址方式和 READ 相同，把本端固定缓冲写到 server 的随机 item。
 * --op send 改测双边 SEND/RECV：client 每批 post B 个 SEND WR（同样每批一个 CQE），
 *         server 每个 jetty 一个接收线程，poll + 批量补 RQE，并用单边 WRITE 回写信用做流控。
 *
 * 性能相关设计：
 *   - WR 链表/SGE 预先构建，热路径只改 32 个远端地址和 tseg 指针
 *   - 随机数用 xorshift64*，下标用 mul-shift 映射，无除法
 *   - jetty / jfc 均 lock_free（一个 jetty 只有一个发送线程，一个 jfc 只有一个 poll 线程）
 *   - 每个 jetty 独立 jfc，posted/completed 计数分属不同 cache line
 *   - 每批只一个 CQE，在途批数 = jfs_depth / batch，发送端无锁背压
 *   - 线程可绑核（-C），poll 忙轮询
 *
 * 只用裸 UDMA 设备（如 udmac0d1e4），不走 bonding：设备名决定芯片/UE，
 * eid_index 决定 EID（port EID 走对应物理端口，primary EID 可走本 IODie 所有端口）。
 * 默认 RM + CTP（primary/port EID 都支持）；--rtp 可切 RTP（仅 port EID，且两端须直连）。
 */
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <errno.h>
#include <getopt.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#ifdef USE_RDMA
#include <infiniband/verbs.h>
#else
#include "urma_api.h"
#include "urma_types.h"
#include "urma_opcode.h"
#endif

#ifdef USE_RDMA
#define RQ_MAGIC        0x52515244u /* "RQRD" */
#define QNAME           "QP"
#define DEV_NAME_LEN    64
#define DEF_ERR_TIMEOUT 14          /* 4.096us * 2^14 ≈ 67ms */
#ifndef SYSFS_IB
#define SYSFS_IB        "/sys/class/infiniband"
#endif
#else
#define RQ_MAGIC        0x52515053u /* "RQPS" */
#define QNAME           "jetty"
#define DEV_NAME_LEN    URMA_MAX_NAME
#define DEF_ERR_TIMEOUT URMA_TYPICAL_ERR_TIMEOUT
#endif
#define RQ_VERSION      3
#define OP_READ         0
#define OP_SEND         1
#define OP_WRITE        2
#define OP_MAX          OP_WRITE
#define RX_POST_BATCH   32      /* server 每攒够多少个 RQE 补一次 */
#define RX_CREDIT_INFLIGHT 16   /* 每个 jetty/QP 在途的信用 WRITE 上限 */
#define OPNAME(op)      ((op) == OP_SEND ? "SEND" : (op) == OP_WRITE ? "WRITE" : "READ")
#define MAX_JETTY       256
#define MAX_SEGS        4096
#define MAX_BATCH       256
#define POLL_BATCH      64
#define CACHELINE       64
#define DEFAULT_PORT    18555
#define VERIFY_WAIT_S   15      /* 要长于硬件重传总时间，才能拿到真正的错误码 */
#define MAX_ERR_LOG     3       /* 每个 jetty/QP 最多打印几条错误 CQE */
/* 时延直方图：对数-线性分桶 (ns)，每个 2 倍区间再均分 64 份，误差 <= 1.6%，上限约 68s */
#define LAT_SUB_BITS    6
#define LAT_SUB         (1u << LAT_SUB_BITS)
#define LAT_BUCKETS     2048
#define TICK_MS         100     /* 峰值统计窗口，改动时同步 TICK_STR */
#define TICK_STR        "100"

#define LOG(fmt, ...)  fprintf(stderr, "[rqps] " fmt "\n", ##__VA_ARGS__)
#define DIE(fmt, ...)  do { LOG("FATAL: " fmt, ##__VA_ARGS__); exit(1); } while (0)

#if defined(__aarch64__)
#define cpu_relax() __asm__ __volatile__("yield" ::: "memory")
#elif defined(__x86_64__)
#define cpu_relax() __asm__ __volatile__("pause" ::: "memory")
#else
#define cpu_relax() __asm__ __volatile__("" ::: "memory")
#endif
#define likely(x)   __builtin_expect(!!(x), 1)
#define unlikely(x) __builtin_expect(!!(x), 0)

/* ------------------------------------------------------------------ */
/* 配置                                                                */
/* ------------------------------------------------------------------ */
typedef struct {
    bool is_server;
    char server_ip[128];
    uint16_t port;
    char dev_name[DEV_NAME_LEN];
    uint32_t eid_idx;       /* 仅 URMA */
    /* server */
    uint32_t n_segs;
    uint64_t seg_size;
    uint32_t item_len;
    bool hugepage;
    bool no_fill;
    /* client */
    uint32_t jettys;
    uint32_t batch;
    uint32_t outstanding;   /* 每个 jetty 在途批数 */
    uint32_t duration;
    uint32_t warmup;
    uint32_t interval;
    bool single_thread;
    int cpus[MAX_JETTY * 2];
    int n_cpus;
    bool per_jetty;
    uint32_t verify_cnt;
    uint32_t op;            /* OP_READ / OP_SEND / OP_WRITE */
    uint32_t rx_depth;      /* SEND: 每个 jetty/QP 的 RQ 深度，0 = 自动 */
    uint32_t inline_sz;     /* SEND/WRITE: 消息长度 <= 该值时用 inline */
    double rate_mops;       /* -R 总速率上限 (M ops/s)，0 = 不限 */
    uint32_t lat_sample;    /* 每 N 批采样一次时延，2 的幂 */
    int err_timeout;        /* jfs err_timeout / QP timeout，-1 用默认 */
    /* 传输 */
#ifdef USE_RDMA
    int priority;           /* SL，-1 跟随默认 0 */
    uint32_t ib_port;
    int gid_idx;            /* -1 自动 */
    uint32_t mtu;           /* enum ibv_mtu，0 = 用端口 active_mtu */
    uint32_t tclass;
    uint32_t rd_atomic;     /* 每 QP 在途 READ 上限，0 = 用两端设备上限 */
    bool no_td;
#else
    urma_transport_mode_t trans_mode;
    bool use_ctp;
    int priority;           /* -1 自动 */
    bool token_plain;
    uint32_t token;
#endif
} cfg_t;

static cfg_t g_cfg = {
    .port = DEFAULT_PORT,
    .dev_name = "",
    .eid_idx = 0,
    .n_segs = 4,
    .seg_size = 64ULL << 20,
    .item_len = 64,
    .jettys = 4,
    .batch = 32,
    .outstanding = 32,
    .duration = 20,
    .warmup = 3,
    .interval = 1,
    .verify_cnt = 64,
    .lat_sample = 64,
    .err_timeout = -1,
#ifdef USE_RDMA
    .priority = -1,
    .ib_port = 1,
    .gid_idx = -1,
#else
    .trans_mode = URMA_TM_RM,
    .use_ctp = true,
    .priority = -1,
    .token = 0xACE1u,
#endif
};

static atomic_int g_stop;

static inline uint64_t now_ns(void)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (uint64_t)t.tv_sec * 1000000000ULL + (uint64_t)t.tv_nsec;
}

/* ------------------------------------------------------------------ */
/* 带外 TCP                                                            */
/* ------------------------------------------------------------------ */
static int send_all(int fd, const void *buf, size_t len)
{
    const char *p = buf;
    while (len > 0) {
        ssize_t n = send(fd, p, len, MSG_NOSIGNAL);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return -1;
        p += n; len -= (size_t)n;
    }
    return 0;
}

static int recv_all(int fd, void *buf, size_t len)
{
    char *p = buf;
    while (len > 0) {
        ssize_t n = recv(fd, p, len, 0);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return -1;
        p += n; len -= (size_t)n;
    }
    return 0;
}

typedef struct {
    uint32_t magic;
    uint32_t version;
    uint32_t jettys;
    uint32_t op;
    uint32_t batch;
    uint32_t rx_depth;
    uint32_t verify_cnt;
#ifdef USE_RDMA
    uint32_t rd_init;       /* client 能发起的每 QP 在途 READ 上限 */
    uint32_t sl;            /* server 跟随 */
#else
    uint32_t trans_mode;
    uint32_t use_ctp;
    uint32_t priority;      /* client 实际使用的 priority，server 跟随 */
#endif
} hello_t;

typedef struct {
    uint32_t magic;
    int32_t status;
    uint32_t n_segs;
    uint32_t item_len;
    uint64_t seg_size;
    uint32_t jettys;
    uint32_t rd_atomic;     /* 仅 RDMA：协商后的每 QP 在途 READ 数 */
    uint32_t rx_depth;      /* 仅 SEND：server 实际的 RQ 深度，也是初始信用 */
    uint32_t dirty;         /* server 内存里没有有效 tag（--no-fill 或跑过 WRITE），client 不核对内容 */
} hello_ack_t;

typedef struct {
    uint64_t msgs;
    uint64_t bad;
} rx_result_t;

static void *cl_alloc(size_t len)
{
    void *p = NULL;
    if (posix_memalign(&p, CACHELINE, (len + CACHELINE - 1) & ~(size_t)(CACHELINE - 1)) != 0) DIE("oom");
    memset(p, 0, len);
    return p;
}

static void bind_cpu(int cpu)
{
    if (cpu < 0) return;
    cpu_set_t set;
    CPU_ZERO(&set);
    CPU_SET(cpu, &set);
    if (pthread_setaffinity_np(pthread_self(), sizeof(set), &set) != 0) LOG("warn: bind cpu %d failed", cpu);
}

#ifdef USE_RDMA
typedef struct ibv_wc cqe_t;
static inline bool cqe_ok(const cqe_t *cr) { return cr->status == IBV_WC_SUCCESS; }
static void cqe_log(uint32_t idx, const cqe_t *cr)
{
    LOG("QP %u CQE error: %s (status=%d vendor_err=0x%x)", idx, ibv_wc_status_str(cr->status),
        (int)cr->status, cr->vendor_err);
}
#else
typedef urma_cr_t cqe_t;
static inline bool cqe_ok(const cqe_t *cr) { return cr->status == URMA_CR_SUCCESS; }
static const char *cr_str(urma_cr_status_t st)
{
    switch (st) {
        case URMA_CR_LOC_LEN_ERR: return "本地长度错误";
        case URMA_CR_LOC_OPERATION_ERR: return "本地操作错误";
        case URMA_CR_LOC_ACCESS_ERR: return "本地内存访问错误";
        case URMA_CR_REM_RESP_LEN_ERR: return "远端响应长度错误";
        case URMA_CR_REM_UNSUPPORTED_REQ_ERR: return "远端不支持该请求";
        case URMA_CR_REM_OPERATION_ERR: return "远端操作错误";
        case URMA_CR_REM_ACCESS_ABORT_ERR: return "远端内存访问错误: 查 token / 权限 / 地址";
        case URMA_CR_ACK_TIMEOUT_ERR: return "重传超时: 对端不可达或丢包";
        case URMA_CR_RNR_RETRY_CNT_EXC_ERR: return "RNR: 对端没有接收缓冲";
        case URMA_CR_WR_FLUSH_ERR: return "jetty 已出错, WR 被 flush";
        case URMA_CR_WR_FLUSH_ERR_DONE: return "flush 结束";
        default: return "见 urma_cr_status_t";
    }
}
static void cqe_log(uint32_t idx, const cqe_t *cr)
{
    LOG("jetty %u CQE error status=%d (%s) local_id=%u", idx, (int)cr->status, cr_str(cr->status), cr->local_id);
}

#endif

static void *alloc_mem(uint64_t len, bool huge)
{
    void *p = MAP_FAILED;
    if (huge) {
        p = mmap(NULL, len, PROT_READ | PROT_WRITE,
                 MAP_PRIVATE | MAP_ANONYMOUS | MAP_HUGETLB | MAP_POPULATE, -1, 0);
        if (p == MAP_FAILED) LOG("warn: MAP_HUGETLB %lu bytes failed (%s), fallback 4K pages",
                                 (unsigned long)len, strerror(errno));
    }
    if (p == MAP_FAILED) {
        p = mmap(NULL, len, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_POPULATE, -1, 0);
    }
    if (p == MAP_FAILED) DIE("mmap %lu bytes failed: %s", (unsigned long)len, strerror(errno));
    return p;
}

#ifdef USE_RDMA
/* ------------------------------------------------------------------ */
/* RDMA (ibverbs) 公共资源                                             */
/* ------------------------------------------------------------------ */
typedef struct {
    struct ibv_context *ctx;
    struct ibv_device_attr attr;
    struct ibv_port_attr port;
    struct ibv_pd *pd;
    union ibv_gid gid;
    int gid_idx;
    bool use_grh;
} dev_t_;

static dev_t_ g_dev;

/* 建链时每个 QP 交换的信息 */
typedef struct {
    uint32_t qpn;
    uint32_t psn;
    uint16_t lid;
    uint8_t mtu;
    uint8_t link_layer;
    uint8_t gid[16];
} ep_t;

typedef struct {
    uint64_t va;
    uint32_t rkey;
    uint32_t reserved;
} mr_info_t;

static int sysfs_read(char *buf, size_t len, const char *path)
{
    FILE *f = fopen(path, "r");
    if (f == NULL) return -1;
    char *r = fgets(buf, (int)len, f); /* gid 表项无效时 read 会返回 EINVAL */
    fclose(f);
    if (r == NULL) return -1;
    buf[strcspn(buf, "\n")] = '\0';
    return 0;
}

/* RoCE 自动选 GID：RoCEv2 的 IPv4 映射地址 > RoCEv2 全局 IPv6 > RoCEv2 link-local */
static int pick_roce_gid(const cfg_t *c)
{
    int best = -1, best_score = 0;
    for (int i = 0; i < g_dev.port.gid_tbl_len; i++) {
        char path[256], type[32];
        union ibv_gid g;
        static const uint8_t zero[16], v4pfx[12] = {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff};
        snprintf(path, sizeof(path), SYSFS_IB "/%s/ports/%u/gid_attrs/types/%d", c->dev_name, c->ib_port, i);
        if (sysfs_read(type, sizeof(type), path) != 0 || strcmp(type, "RoCE v2") != 0) continue;
        if (ibv_query_gid(g_dev.ctx, (uint8_t)c->ib_port, i, &g) != 0 || memcmp(g.raw, zero, 16) == 0) continue;
        int score = memcmp(g.raw, v4pfx, 12) == 0 ? 3 : (g.raw[0] == 0xfe && (g.raw[1] & 0xc0) == 0x80) ? 1 : 2;
        if (score > best_score) { best_score = score; best = i; }
    }
    return best;
}

static void dev_init(const cfg_t *c)
{
    int n = 0;
    struct ibv_device **dl = ibv_get_device_list(&n), *dev = NULL;
    if (dl == NULL) DIE("ibv_get_device_list failed: %s", strerror(errno));
    for (int i = 0; i < n; i++) {
        if (strcmp(ibv_get_device_name(dl[i]), c->dev_name) == 0) dev = dl[i];
    }
    if (dev == NULL) {
        for (int i = 0; i < n; i++) LOG("可用设备: %s", ibv_get_device_name(dl[i]));
        DIE("找不到 RDMA 设备 %s (共 %d 个，ibv_devinfo / rdma link 查看)", c->dev_name, n);
    }
    g_dev.ctx = ibv_open_device(dev);
    if (g_dev.ctx == NULL) DIE("ibv_open_device(%s) failed: %s", c->dev_name, strerror(errno));
    ibv_free_device_list(dl);
    if (ibv_query_device(g_dev.ctx, &g_dev.attr) != 0) DIE("ibv_query_device failed");
    if (ibv_query_port(g_dev.ctx, (uint8_t)c->ib_port, &g_dev.port) != 0)
        DIE("ibv_query_port(%u) failed (设备共 %u 个端口)", c->ib_port, g_dev.attr.phys_port_cnt);
    if (g_dev.port.state != IBV_PORT_ACTIVE) DIE("端口 %u 不是 ACTIVE (state=%d)", c->ib_port, (int)g_dev.port.state);

    bool roce = g_dev.port.link_layer == IBV_LINK_LAYER_ETHERNET;
    g_dev.use_grh = roce || c->gid_idx >= 0;
    g_dev.gid_idx = c->gid_idx >= 0 ? c->gid_idx : 0;
    if (roce && c->gid_idx < 0) {
        g_dev.gid_idx = pick_roce_gid(c);
        if (g_dev.gid_idx < 0) DIE("没找到可用的 RoCEv2 GID，请用 -e <gid_index> 指定 (show_gids 查看)");
    }
    if (ibv_query_gid(g_dev.ctx, (uint8_t)c->ib_port, g_dev.gid_idx, &g_dev.gid) != 0)
        DIE("ibv_query_gid(index %d) failed", g_dev.gid_idx);
    g_dev.pd = ibv_alloc_pd(g_dev.ctx);
    if (g_dev.pd == NULL) DIE("ibv_alloc_pd failed: %s", strerror(errno));

    char gs[INET6_ADDRSTRLEN] = "", path[256], numa[16] = "?";
    inet_ntop(AF_INET6, g_dev.gid.raw, gs, sizeof(gs));
    snprintf(path, sizeof(path), SYSFS_IB "/%s/device/numa_node", c->dev_name);
    (void)sysfs_read(numa, sizeof(numa), path);
    LOG("dev=%s port=%u %s gid_idx=%d gid=%s lid=%u mtu=%d numa=%s", c->dev_name, c->ib_port,
        roce ? "RoCE" : "IB", g_dev.gid_idx, gs, g_dev.port.lid, 128 << g_dev.port.active_mtu, numa);
    LOG("max_qp_wr=%d max_cqe=%d max_qp_init_rd_atom=%d max_qp_rd_atom=%d", g_dev.attr.max_qp_wr,
        g_dev.attr.max_cqe, g_dev.attr.max_qp_init_rd_atom, g_dev.attr.max_qp_rd_atom);
}

static void dev_uninit(void)
{
    if (g_dev.pd) (void)ibv_dealloc_pd(g_dev.pd);
    if (g_dev.ctx) (void)ibv_close_device(g_dev.ctx);
}

static struct ibv_mr *reg_seg(void *va, uint64_t len, int access)
{
    struct ibv_mr *mr = ibv_reg_mr(g_dev.pd, va, len, access);
    if (mr == NULL) DIE("ibv_reg_mr(len=%lu) failed: %s (检查 ulimit -l)", (unsigned long)len, strerror(errno));
    return mr;
}

/* 一组 RC QP，每个 QP 独立 CQ、独立 thread domain */
typedef struct {
    uint32_t n;
    struct ibv_td *td[MAX_JETTY];
    struct ibv_pd *ppd[MAX_JETTY];
    struct ibv_cq *cq[MAX_JETTY];
    struct ibv_cq *rcq[MAX_JETTY]; /* 仅 SEND 接收端：独立接收 CQ */
    struct ibv_qp *qp[MAX_JETTY];
    uint32_t psn[MAX_JETTY];
} qp_set_t;

static void qp_set_destroy(qp_set_t *s)
{
    for (uint32_t i = 0; i < s->n; i++) {
        if (s->qp[i]) (void)ibv_destroy_qp(s->qp[i]);
        if (s->cq[i]) (void)ibv_destroy_cq(s->cq[i]);
        if (s->rcq[i]) (void)ibv_destroy_cq(s->rcq[i]);
        if (s->ppd[i]) (void)ibv_dealloc_pd(s->ppd[i]);
        if (s->td[i]) (void)ibv_dealloc_td(s->td[i]);
    }
}

static int qp_set_create(qp_set_t *s, uint32_t n, uint32_t sq_depth, uint32_t cq_depth, uint32_t rq_depth,
                         uint32_t inline_sz, bool use_td)
{
    memset(s, 0, sizeof(*s));
    s->n = n;
    uint32_t n_td = 0;
    for (uint32_t i = 0; i < n; i++) {
        /* TD 告诉驱动该 QP 只有一个线程 post：去掉 QP 锁，mlx5 上还会独占门铃页。
         * CQ 不放进 TD。不支持时退回普通 PD，功能不受影响。 */
        struct ibv_pd *pd = g_dev.pd;
        if (use_td) {
            struct ibv_td_init_attr ta = {0};
            s->td[i] = ibv_alloc_td(g_dev.ctx, &ta);
            if (s->td[i] != NULL) {
                struct ibv_parent_domain_init_attr pa = { .pd = g_dev.pd, .td = s->td[i] };
                s->ppd[i] = ibv_alloc_parent_domain(g_dev.ctx, &pa);
                if (s->ppd[i] != NULL) { pd = s->ppd[i]; n_td++; }
            }
        }
        s->cq[i] = ibv_create_cq(g_dev.ctx, (int)cq_depth, NULL, NULL, 0);
        if (s->cq[i] == NULL) { LOG("ibv_create_cq %u (depth=%u) failed: %s", i, cq_depth, strerror(errno)); return -1; }
        if (rq_depth) {
            s->rcq[i] = ibv_create_cq(g_dev.ctx, (int)rq_depth, NULL, NULL, 0);
            if (s->rcq[i] == NULL) { LOG("ibv_create_cq rx %u (depth=%u) failed: %s", i, rq_depth, strerror(errno)); return -1; }
        }
        struct ibv_qp_init_attr qa = {0};
        qa.send_cq = s->cq[i];
        qa.recv_cq = rq_depth ? s->rcq[i] : s->cq[i];
        qa.qp_type = IBV_QPT_RC;
        qa.sq_sig_all = 0;
        qa.cap.max_send_wr = sq_depth;
        qa.cap.max_recv_wr = rq_depth ? rq_depth : 1;
        qa.cap.max_inline_data = inline_sz;
        qa.cap.max_send_sge = 1;
        qa.cap.max_recv_sge = 1;
        s->qp[i] = ibv_create_qp(pd, &qa);
        if (s->qp[i] == NULL) {
            LOG("ibv_create_qp %u (sq_depth=%u rq_depth=%u inline=%u) failed: %s (减小 -o / --rx-depth / --inline)",
                i, sq_depth, rq_depth, inline_sz, strerror(errno));
            return -1;
        }
        s->psn[i] = (uint32_t)(now_ns() ^ ((uint64_t)i * 0x9E3779B1u)) & 0xffffff;
    }
    if (use_td) LOG("thread domain: %u/%u QP%s", n_td, n, n_td < n ? " (其余用普通 PD，post 会带锁)" : "");
    return 0;
}

static void qp_fill_ep(const qp_set_t *s, uint32_t i, const cfg_t *c, ep_t *e)
{
    memset(e, 0, sizeof(*e));
    e->qpn = s->qp[i]->qp_num;
    e->psn = s->psn[i];
    e->lid = g_dev.port.lid;
    e->mtu = (uint8_t)g_dev.port.active_mtu;
    if (c->mtu && c->mtu < e->mtu) e->mtu = (uint8_t)c->mtu;
    e->link_layer = g_dev.port.link_layer;
    memcpy(e->gid, g_dev.gid.raw, sizeof(e->gid));
}

static int qp_connect(qp_set_t *s, uint32_t i, const ep_t *me, const ep_t *peer, const cfg_t *c,
                      uint32_t rd_atomic, uint32_t sl)
{
    struct ibv_qp *qp = s->qp[i];
    int r;
    if (me->link_layer != peer->link_layer) { LOG("两端链路类型不同 (IB / RoCE)，无法建链"); return -1; }

    struct ibv_qp_attr a = {0};
    a.qp_state = IBV_QPS_INIT;
    a.pkey_index = 0;
    a.port_num = (uint8_t)c->ib_port;
    a.qp_access_flags = IBV_ACCESS_REMOTE_READ | IBV_ACCESS_REMOTE_WRITE; /* WRITE 测试和 SEND 回写信用都要 */
    r = ibv_modify_qp(qp, &a, IBV_QP_STATE | IBV_QP_PKEY_INDEX | IBV_QP_PORT | IBV_QP_ACCESS_FLAGS);
    if (r) { LOG("QP %u -> INIT failed: %s", i, strerror(r)); return -1; }

    memset(&a, 0, sizeof(a));
    a.qp_state = IBV_QPS_RTR;
    a.path_mtu = (enum ibv_mtu)(me->mtu < peer->mtu ? me->mtu : peer->mtu);
    a.dest_qp_num = peer->qpn;
    a.rq_psn = peer->psn;
    a.max_dest_rd_atomic = (uint8_t)rd_atomic;
    a.min_rnr_timer = 12;
    a.ah_attr.port_num = (uint8_t)c->ib_port;
    a.ah_attr.dlid = peer->lid;
    a.ah_attr.sl = (uint8_t)sl;
    if (g_dev.use_grh) {
        a.ah_attr.is_global = 1;
        memcpy(a.ah_attr.grh.dgid.raw, peer->gid, sizeof(peer->gid));
        a.ah_attr.grh.sgid_index = (uint8_t)g_dev.gid_idx;
        a.ah_attr.grh.hop_limit = 64;
        a.ah_attr.grh.traffic_class = (uint8_t)c->tclass;
    }
    r = ibv_modify_qp(qp, &a, IBV_QP_STATE | IBV_QP_AV | IBV_QP_PATH_MTU | IBV_QP_DEST_QPN | IBV_QP_RQ_PSN |
                              IBV_QP_MAX_DEST_RD_ATOMIC | IBV_QP_MIN_RNR_TIMER);
    if (r) { LOG("QP %u -> RTR failed: %s (检查 GID / 路由 / MTU)", i, strerror(r)); return -1; }

    memset(&a, 0, sizeof(a));
    a.qp_state = IBV_QPS_RTS;
    a.sq_psn = me->psn;
    a.max_rd_atomic = (uint8_t)rd_atomic;
    a.timeout = (uint8_t)(c->err_timeout >= 0 ? c->err_timeout : DEF_ERR_TIMEOUT);
    a.retry_cnt = 7;
    a.rnr_retry = 7;
    r = ibv_modify_qp(qp, &a, IBV_QP_STATE | IBV_QP_SQ_PSN | IBV_QP_MAX_QP_RD_ATOMIC | IBV_QP_TIMEOUT |
                              IBV_QP_RETRY_CNT | IBV_QP_RNR_RETRY);
    if (r) { LOG("QP %u -> RTS failed: %s", i, strerror(r)); return -1; }
    return 0;
}
#else
/* ------------------------------------------------------------------ */
/* URMA 公共资源                                                       */
/* ------------------------------------------------------------------ */
typedef struct {
    urma_device_t *dev;
    urma_device_attr_t attr;
    urma_context_t *ctx;
    urma_eid_t eid;
    urma_token_t token;
} dev_t_;

static dev_t_ g_dev;

static uint8_t pick_priority(int user_pri, bool use_ctp)
{
    if (user_pri >= 0) return (uint8_t)user_pri;
    union urma_tp_type_en want = {0};
    if (use_ctp) want.bs.ctp = 1; else want.bs.rtp = 1;
    for (int i = 0; i <= URMA_MAX_PRIORITY; i++) {
        if (g_dev.attr.dev_cap.priority_info[i].tp_type.value == want.value) return (uint8_t)i;
    }
    LOG("warn: no priority matches %s in dev_cap, use 0 (import 失败时请用 -P 手动指定)", use_ctp ? "CTP" : "RTP");
    return 0;
}

static void dev_init(const cfg_t *c)
{
    urma_init_attr_t ia = {0};
    if (urma_init(&ia) != URMA_SUCCESS) DIE("urma_init failed");

    if (strncmp(c->dev_name, "bonding", 7) == 0)
        LOG("warn: %s 是 bonding 设备，本工具按裸端口方式使用（不设置 bonding 模式）", c->dev_name);
    g_dev.dev = urma_get_device_by_name((char *)c->dev_name);
    if (g_dev.dev == NULL) DIE("urma_get_device_by_name(%s) failed (urma_admin show -a 查看设备)", c->dev_name);
    if (urma_query_device(g_dev.dev, &g_dev.attr) != URMA_SUCCESS) DIE("urma_query_device failed");

    /* 校验 eid_index 存在，并打印对应 EID，便于和 urma_admin show topo 对照 */
    uint32_t cnt = 0;
    urma_eid_info_t *el = urma_get_eid_list(g_dev.dev, &cnt);
    bool found = false;
    for (uint32_t i = 0; el != NULL && i < cnt; i++) {
        if (el[i].eid_index == c->eid_idx) { g_dev.eid = el[i].eid; found = true; break; }
    }
    if (el) urma_free_eid_list(el);
    if (!found) DIE("eid_index %u 不在 %s 的 EID 列表中（共 %u 个，urma_admin show -a 查看）",
                    c->eid_idx, c->dev_name, cnt);

    g_dev.ctx = urma_create_context(g_dev.dev, c->eid_idx);
    if (g_dev.ctx == NULL) DIE("urma_create_context(%s, eid %u) failed", c->dev_name, c->eid_idx);
    g_dev.token.token = c->token;

    const urma_device_cap_t *cap = &g_dev.attr.dev_cap;
    LOG("dev=%s eid_idx=%u eid=" EID_FMT " max_jfs_depth=%u max_jfc_depth=%u max_jfs_sge=%u max_read_size=%u",
        c->dev_name, c->eid_idx, EID_ARGS(g_dev.eid),
        cap->max_jfs_depth, cap->max_jfc_depth, cap->max_jfs_sge, cap->max_read_size);
}

static void dev_uninit(void)
{
    if (g_dev.ctx) (void)urma_delete_context(g_dev.ctx);
    (void)urma_uninit();
}

static urma_target_seg_t *reg_seg(void *va, uint64_t len, const cfg_t *c)
{
    urma_reg_seg_flag_t flag = {0};
    flag.bs.token_policy = c->token_plain ? URMA_TOKEN_PLAIN_TEXT : URMA_TOKEN_NONE;
    flag.bs.cacheable = URMA_NON_CACHEABLE;
    flag.bs.access = URMA_ACCESS_READ | URMA_ACCESS_WRITE;
    flag.bs.token_id_valid = URMA_TOKEN_ID_INVALID;
    urma_seg_cfg_t sc = {0};
    sc.va = (uint64_t)(uintptr_t)va;
    sc.len = len;
    sc.token_value = g_dev.token;
    sc.flag = flag;
    urma_target_seg_t *t = urma_register_seg(g_dev.ctx, &sc);
    if (t == NULL) DIE("urma_register_seg(len=%lu) failed", (unsigned long)len);
    return t;
}

static urma_target_seg_t *import_seg(urma_seg_t *seg)
{
    urma_import_seg_flag_t f = {0};
    f.bs.cacheable = URMA_NON_CACHEABLE;
    f.bs.access = URMA_ACCESS_READ | URMA_ACCESS_WRITE;
    f.bs.mapping = URMA_SEG_NOMAP;
    return urma_import_seg(g_dev.ctx, seg, &g_dev.token, 0, f);
}

/* 一组 jetty（一个共享 JFR + 每 jetty 独立发送 JFC） */
typedef struct {
    uint32_t n;
    urma_jfc_t *jfc_r;
    urma_jfr_t *jfr;
    urma_jfc_t *jfc_s[MAX_JETTY];
    urma_jfc_t *rx_jfc[MAX_JETTY];  /* 仅 SEND 接收端：每 jetty 独立 JFR/接收 JFC */
    urma_jfr_t *rx_jfr[MAX_JETTY];
    urma_jetty_t *jetty[MAX_JETTY];
    urma_target_jetty_t *tjetty[MAX_JETTY];
    bool bound[MAX_JETTY];
} jetty_set_t;

static urma_jfc_t *mk_jfc(uint32_t depth)
{
    urma_jfc_cfg_t jc = {0};
    jc.depth = depth;
    jc.flag.bs.lock_free = 1;
    urma_jfc_t *jfc = urma_create_jfc(g_dev.ctx, &jc);
    if (jfc == NULL) DIE("urma_create_jfc(depth=%u) failed", depth);
    return jfc;
}

static urma_jfr_t *mk_jfr(uint32_t depth, urma_jfc_t *jfc, const cfg_t *c, urma_transport_mode_t tm)
{
    urma_jfr_cfg_t rc = {0};
    rc.depth = depth;
    rc.flag.bs.tag_matching = URMA_NO_TAG_MATCHING;
    rc.flag.bs.token_policy = c->token_plain ? URMA_TOKEN_PLAIN_TEXT : URMA_TOKEN_NONE;
    rc.flag.bs.lock_free = 1; /* 投递 RQE 和 poll 都在同一个线程 */
    rc.trans_mode = tm;
    rc.max_sge = 1;
    rc.min_rnr_timer = URMA_TYPICAL_MIN_RNR_TIMER;
    rc.jfc = jfc;
    rc.token_value = g_dev.token;
    urma_jfr_t *jfr = urma_create_jfr(g_dev.ctx, &rc);
    if (jfr == NULL) DIE("urma_create_jfr(depth=%u) failed", depth);
    return jfr;
}

/* rx_depth = 0: 所有 jetty 共享一个不收消息的小 JFR；否则每 jetty 独立 JFR */
static void jetty_set_create(jetty_set_t *s, uint32_t n, uint32_t jfs_depth, uint32_t jfc_depth, const cfg_t *c,
                             urma_transport_mode_t tm, uint8_t priority, uint32_t rx_depth, uint32_t inline_sz)
{
    memset(s, 0, sizeof(*s));
    s->n = n;
    if (rx_depth == 0) {
        s->jfc_r = mk_jfc(64);
        s->jfr = mk_jfr(64, s->jfc_r, c, tm);
    }

    for (uint32_t i = 0; i < n; i++) {
        s->jfc_s[i] = mk_jfc(jfc_depth);
        if (rx_depth) {
            s->rx_jfc[i] = mk_jfc(rx_depth);
            s->rx_jfr[i] = mk_jfr(rx_depth, s->rx_jfc[i], c, tm);
        }
        urma_jetty_cfg_t jc = {0};
        jc.flag.bs.share_jfr = 1;
        jc.jfs_cfg.depth = jfs_depth;
        jc.jfs_cfg.flag.bs.lock_free = 1;
        jc.jfs_cfg.trans_mode = tm;
        jc.jfs_cfg.priority = priority;
        jc.jfs_cfg.max_sge = 1;
        jc.jfs_cfg.max_rsge = 1;
        jc.jfs_cfg.max_inline_data = inline_sz;
        jc.jfs_cfg.rnr_retry = URMA_TYPICAL_RNR_RETRY;
        jc.jfs_cfg.err_timeout = c->err_timeout >= 0 ? (uint8_t)c->err_timeout : URMA_TYPICAL_ERR_TIMEOUT;
        jc.jfs_cfg.jfc = s->jfc_s[i];
        jc.shared.jfr = rx_depth ? s->rx_jfr[i] : s->jfr;
        jc.shared.jfc = rx_depth ? s->rx_jfc[i] : s->jfc_r;
        s->jetty[i] = urma_create_jetty(g_dev.ctx, &jc);
        if (s->jetty[i] == NULL) DIE("urma_create_jetty %u (depth=%u) failed", i, jfs_depth);
    }
}

static int jetty_import(jetty_set_t *s, uint32_t i, const urma_jetty_id_t *rid, const cfg_t *c,
                        urma_transport_mode_t tm, bool use_ctp)
{
    urma_rjetty_t rj = {0};
    rj.jetty_id = *rid;
    rj.trans_mode = tm;
    rj.type = URMA_JETTY;
    rj.tp_type = use_ctp ? URMA_CTP : URMA_RTP;
    rj.flag.bs.token_policy = c->token_plain ? URMA_TOKEN_PLAIN_TEXT : URMA_TOKEN_NONE;
    s->tjetty[i] = urma_import_jetty(g_dev.ctx, &rj, &g_dev.token);
    if (s->tjetty[i] == NULL) {
        LOG("urma_import_jetty %u failed", i);
        return -1;
    }
    if (tm == URMA_TM_RC) {
        urma_status_t st = urma_bind_jetty(s->jetty[i], s->tjetty[i]);
        if (st != URMA_SUCCESS && st != URMA_EEXIST) {
            LOG("urma_bind_jetty %u failed: %d", i, (int)st);
            (void)urma_unimport_jetty(s->tjetty[i]);
            s->tjetty[i] = NULL;
            return -1;
        }
        s->bound[i] = true;
    }
    return 0;
}

static void jetty_set_destroy(jetty_set_t *s)
{
    for (uint32_t i = 0; i < s->n; i++) {
        if (s->bound[i]) (void)urma_unbind_jetty(s->jetty[i]);
        if (s->tjetty[i]) (void)urma_unimport_jetty(s->tjetty[i]);
    }
    for (uint32_t i = 0; i < s->n; i++) {
        if (s->jetty[i]) (void)urma_delete_jetty(s->jetty[i]);
    }
    if (s->jfr) (void)urma_delete_jfr(s->jfr);
    for (uint32_t i = 0; i < s->n; i++) {
        if (s->rx_jfr[i]) (void)urma_delete_jfr(s->rx_jfr[i]);
        if (s->rx_jfc[i]) (void)urma_delete_jfc(s->rx_jfc[i]);
        if (s->jfc_s[i]) (void)urma_delete_jfc(s->jfc_s[i]);
    }
    if (s->jfc_r) (void)urma_delete_jfc(s->jfc_r);
}
#endif

/* ------------------------------------------------------------------ */
/* Server                                                              */
/* ------------------------------------------------------------------ */
typedef struct {
    void *va[MAX_SEGS];
#ifdef USE_RDMA
    struct ibv_mr *mr[MAX_SEGS];
#else
    urma_target_seg_t *tseg[MAX_SEGS];
#endif
} server_mem_t;

static server_mem_t g_smem;
static atomic_int g_dirty;  /* 内容已不是初始 tag */

static void server_mem_init(const cfg_t *c)
{
    uint64_t items = c->seg_size / c->item_len;
    if (c->no_fill) atomic_store(&g_dirty, 1);
    LOG("server: %u segs x %lu bytes, item_len=%u, items/seg=%lu, total=%.2f GiB",
        c->n_segs, (unsigned long)c->seg_size, c->item_len, (unsigned long)items,
        (double)c->n_segs * (double)c->seg_size / (1024.0 * 1024 * 1024));
    for (uint32_t s = 0; s < c->n_segs; s++) {
        char *p = alloc_mem(c->seg_size, c->hugepage);
        if (!c->no_fill && c->item_len >= sizeof(uint64_t)) {
            for (uint64_t i = 0; i < items; i++) {
                uint64_t tag = ((uint64_t)s << 32) | (uint32_t)i;
                memcpy(p + i * c->item_len, &tag, sizeof(tag));
            }
        }
        g_smem.va[s] = p;
#ifdef USE_RDMA
        g_smem.mr[s] = reg_seg(p, c->seg_size, IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_READ | IBV_ACCESS_REMOTE_WRITE);
#else
        g_smem.tseg[s] = reg_seg(p, c->seg_size, c);
#endif
    }
    LOG("server: %u segments registered", c->n_segs);
}

/* ------------------------------------------------------------------ */
/* SEND/RECV 接收端 (server)                                           */
/*   每个 jetty/QP 一个接收线程：poll 接收 CQE -> 攒一批补 RQE -> 回写信用 */
/*   信用 = 累计投递过的 RQE 数，用 8 字节单边 WRITE 写到 client 内存，     */
/*   client 保证 累计发送 <= 信用，因此不会触发 RNR 重传。                  */
/* ------------------------------------------------------------------ */
typedef struct {
    uint32_t idx, depth, msg_len, batch, verify, thresh;
    int cpu;
    char *buf;
    uint64_t stride;
    uint64_t *credit_src;       /* 已注册的 8 字节，WRITE 的源 */
    _Atomic int *stop;
#ifdef USE_RDMA
    struct ibv_qp *qp;
    struct ibv_cq *rcq, *scq;
    struct ibv_recv_wr *rwr;
    struct ibv_sge *rsge;
    struct ibv_send_wr cwr;
    struct ibv_sge csge;
#else
    urma_jetty_t *jetty;
    urma_jfr_t *jfr;
    urma_jfc_t *rcq, *scq;
    urma_jfr_wr_t *rwr;
    urma_sge_t *rsge;
    urma_jfs_wr_t cwr;
    urma_sge_t csge, crsge;
#endif
    _Alignas(CACHELINE) _Atomic uint64_t msgs;
    _Atomic uint64_t bad;
} __attribute__((aligned(CACHELINE))) rx_t;

#ifdef USE_RDMA
typedef struct ibv_recv_wr rwr_t;
static inline int rx_post(rx_t *r, rwr_t *head)
{
    rwr_t *bad = NULL;
    return ibv_post_recv(r->qp, head, &bad);
}
static inline int rx_poll(rx_t *r, cqe_t *cr) { return ibv_poll_cq(r->rcq, POLL_BATCH, cr); }
static inline int rx_poll_credit(rx_t *r, cqe_t *cr) { return ibv_poll_cq(r->scq, POLL_BATCH, cr); }
static inline uint64_t rx_slot(const cqe_t *cr) { return cr->wr_id; }
static inline uint32_t rx_len(const cqe_t *cr) { return cr->byte_len; }
static inline int rx_post_credit(rx_t *r)
{
    struct ibv_send_wr *bad = NULL;
    return ibv_post_send(r->qp, &r->cwr, &bad);
}
#else
typedef urma_jfr_wr_t rwr_t;
static inline int rx_post(rx_t *r, rwr_t *head)
{
    rwr_t *bad = NULL;
    return (int)urma_post_jfr_wr(r->jfr, head, &bad);
}
static inline int rx_poll(rx_t *r, cqe_t *cr) { return urma_poll_jfc(r->rcq, POLL_BATCH, cr); }
static inline int rx_poll_credit(rx_t *r, cqe_t *cr) { return urma_poll_jfc(r->scq, POLL_BATCH, cr); }
static inline uint64_t rx_slot(const cqe_t *cr) { return cr->user_ctx; }
static inline uint32_t rx_len(const cqe_t *cr) { return cr->completion_len; }
static inline int rx_post_credit(rx_t *r)
{
    urma_jfs_wr_t *bad = NULL;
    return (int)urma_post_jetty_send_wr(r->jetty, &r->cwr, &bad);
}
#endif

/* 建好全部 RQE 并一次投满 */
static int rx_fill(rx_t *r)
{
    for (uint32_t k = 0; k < r->depth; k++) r->rwr[k].next = (k == r->depth - 1) ? NULL : &r->rwr[k + 1];
    int st = rx_post(r, r->rwr);
    if (st) LOG("rx " QNAME " %u: 投递 %u 个 RQE 失败: %d", r->idx, r->depth, st);
    return st ? -1 : 0;
}

static void rx_bad(rx_t *r)
{
    atomic_fetch_add_explicit(&r->bad, 1, memory_order_relaxed);
}

static void *rx_thread(void *arg)
{
    rx_t *r = arg;
    bind_cpu(r->cpu);
    cqe_t cr[POLL_BATCH];
    rwr_t *head = NULL, *tail = NULL;
    uint32_t pend = 0, inflight = 0;
    uint64_t msgs = 0, posted = r->depth, credited = r->depth;
    bool dead = false;

    while (likely(!atomic_load_explicit(r->stop, memory_order_relaxed))) {
        int n = dead ? 0 : rx_poll(r, cr);
        if (unlikely(n < 0)) { LOG("rx " QNAME " %u poll returned %d", r->idx, n); rx_bad(r); dead = true; n = 0; }
        for (int i = 0; i < n; i++) {
            if (unlikely(!cqe_ok(&cr[i]))) {
                if (atomic_load_explicit(&r->bad, memory_order_relaxed) < MAX_ERR_LOG) cqe_log(r->idx, &cr[i]);
                rx_bad(r);
                dead = true;
                continue;
            }
            uint64_t slot = rx_slot(&cr[i]);
            if (unlikely(rx_len(&cr[i]) != r->msg_len)) rx_bad(r);
            if (unlikely(msgs < r->verify)) { /* 只核对前几条：tag = jetty 号 << 32 | 批内序号 */
                uint64_t tag;
                memcpy(&tag, r->buf + slot * r->stride, sizeof(tag));
                if ((tag >> 32) != r->idx || (uint32_t)tag >= r->batch) {
                    LOG("rx " QNAME " %u: 第 %lu 条内容不对: 0x%lx", r->idx, (unsigned long)msgs, (unsigned long)tag);
                    rx_bad(r);
                }
            }
            msgs++;
            rwr_t *w = &r->rwr[slot]; /* 完成顺序不必等于投递顺序，按槽位重新串链 */
            w->next = NULL;
            if (tail) tail->next = w; else head = w;
            tail = w;
            if (++pend == RX_POST_BATCH) {
                if (unlikely(rx_post(r, head) != 0)) { LOG("rx " QNAME " %u: 补 RQE 失败", r->idx); rx_bad(r); dead = true; break; }
                posted += pend;
                pend = 0;
                head = tail = NULL;
            }
        }
        if (n > 0) atomic_store_explicit(&r->msgs, msgs, memory_order_release);
        else cpu_relax();

        if (posted - credited >= r->thresh && !dead) {
            if (inflight) {
                int m = rx_poll_credit(r, cr);
                for (int i = 0; i < m; i++) {
                    if (unlikely(!cqe_ok(&cr[i]))) { LOG("rx " QNAME " %u: 回写信用失败", r->idx); cqe_log(r->idx, &cr[i]); rx_bad(r); dead = true; }
                }
                if (m > 0) inflight -= (uint32_t)m;
            }
            if (inflight < RX_CREDIT_INFLIGHT && !dead) { /* 发不出去就下一轮带着更新的累计值再发 */
                atomic_store_explicit((_Atomic uint64_t *)r->credit_src, posted, memory_order_release);
                if (likely(rx_post_credit(r) == 0)) { inflight++; credited = posted; }
            }
        }
    }
    uint64_t t0 = now_ns();
    while (inflight && !dead && now_ns() - t0 < 1000000000ULL) {
        int m = rx_poll_credit(r, cr);
        if (m < 0) break;
        inflight -= (uint32_t)m;
    }
    return NULL;
}

/* 一个 session 的接收端 */
typedef struct {
    uint32_t n;                 /* 已启动的线程数 */
    _Atomic int stop;
    rx_t *rx;
    char *mem;
    uint64_t mem_len, per;
    pthread_t th[MAX_JETTY];
} rx_set_t;

static void rx_set_alloc(rx_set_t *s, uint32_t n, const hello_t *h, uint32_t depth, const cfg_t *c)
{
    memset(s, 0, sizeof(*s));
    uint64_t stride = ((uint64_t)c->item_len + CACHELINE - 1) & ~(uint64_t)(CACHELINE - 1);
    s->per = (stride * depth + CACHELINE + 4095) & ~4095ULL;
    s->mem_len = s->per * n;
    s->mem = alloc_mem(s->mem_len, c->hugepage);
    s->rx = cl_alloc(sizeof(rx_t) * n);
    for (uint32_t i = 0; i < n; i++) {
        rx_t *r = &s->rx[i];
        r->idx = i;
        r->depth = depth;
        r->msg_len = c->item_len;
        r->batch = h->batch;
        r->verify = c->item_len >= sizeof(uint64_t) ? h->verify_cnt : 0;
        r->thresh = depth / 4;
        r->cpu = c->n_cpus > 0 ? c->cpus[i % (uint32_t)c->n_cpus] : -1;
        r->buf = s->mem + s->per * i;
        r->stride = stride;
        r->credit_src = (uint64_t *)(r->buf + stride * depth);
        r->stop = &s->stop;
        r->rwr = cl_alloc(sizeof(*r->rwr) * depth);
        r->rsge = cl_alloc(sizeof(*r->rsge) * depth);
    }
}

static int rx_set_start(rx_set_t *s, uint32_t n)
{
    for (uint32_t i = 0; i < n; i++) if (rx_fill(&s->rx[i]) != 0) return -1;
    for (uint32_t i = 0; i < n; i++) {
        if (pthread_create(&s->th[i], NULL, rx_thread, &s->rx[i]) != 0) return -1;
        s->n = i + 1;
    }
    return 0;
}

static void rx_set_stop(rx_set_t *s)
{
    atomic_store(&s->stop, 1);
    for (uint32_t i = 0; i < s->n; i++) pthread_join(s->th[i], NULL);
    s->n = 0;
}

/* 在 jetty/QP 和内存注销之后调用 */
static void rx_set_free(rx_set_t *s, uint32_t n)
{
    if (s->rx) for (uint32_t i = 0; i < n; i++) { free(s->rx[i].rwr); free(s->rx[i].rsge); }
    free(s->rx);
    if (s->mem) munmap(s->mem, s->mem_len);
}

/* client 发完后核对：收到的条数必须等于发送的条数 */
static void rx_set_finish(rx_set_t *s, uint32_t n, int fd)
{
    rx_result_t res = {0};
    uint64_t total = 0, t0 = now_ns();
    bool ok = recv_all(fd, &total, sizeof(total)) == 0;
    while (ok) {
        res.msgs = 0;
        for (uint32_t i = 0; i < n; i++) res.msgs += atomic_load_explicit(&s->rx[i].msgs, memory_order_acquire);
        if (res.msgs >= total || now_ns() - t0 > 3000000000ULL) break;
        usleep(1000);
    }
    rx_set_stop(s);
    for (uint32_t i = 0; i < n; i++) res.bad += atomic_load(&s->rx[i].bad);
    LOG("session: SEND 收到 %lu 条 (client 发送 %lu 条)，异常 %lu", (unsigned long)res.msgs, (unsigned long)total,
        (unsigned long)res.bad);
    if (ok) (void)send_all(fd, &res, sizeof(res));
}

/* 确定 RQ 深度；0 = 设备能力不足。要求 >= 4*max(batch,32)，保证信用不会卡死 */
static uint32_t rx_pick_depth(const hello_t *h, uint32_t cap)
{
    uint32_t d = h->rx_depth;
    while (cap && d > cap) d >>= 1;
    uint32_t need = 4 * (h->batch > RX_POST_BATCH ? h->batch : RX_POST_BATCH);
    if (d < need) { LOG("session: rx_depth %u 太小 (设备上限 %u，至少需要 %u)", d, cap, need); return 0; }
    return d;
}

#ifdef USE_RDMA
static void *server_session(void *arg)
{
    int fd = (int)(intptr_t)arg;
    const cfg_t *c = &g_cfg;
    hello_t h;
    hello_ack_t ack = { .magic = RQ_MAGIC };
    qp_set_t qs = {0};
    mr_info_t *mi = NULL;
    ep_t me[MAX_JETTY], peer[MAX_JETTY];
    rx_set_t rs = {0};
    struct ibv_mr *rmr = NULL;

    if (recv_all(fd, &h, sizeof(h)) != 0 || h.magic != RQ_MAGIC || h.version != RQ_VERSION ||
        h.jettys == 0 || h.jettys > MAX_JETTY || h.rd_init == 0 || h.op > OP_MAX ||
        h.batch == 0 || h.batch > MAX_BATCH) {
        LOG("session: bad hello (client 必须也是 rdma_read_qps，且版本一致)");
        ack.status = -1;
        (void)send_all(fd, &ack, sizeof(ack));
        goto out;
    }
    /* 每 QP 在途 READ 数 = min(client 能发起的, server 能响应的)，两端必须用同一个值 */
    uint32_t rd = (uint32_t)g_dev.attr.max_qp_rd_atom;
    if (rd > 255) rd = 255;
    if (c->rd_atomic && c->rd_atomic < rd) rd = c->rd_atomic;
    if (h.rd_init < rd) rd = h.rd_init;
    uint32_t sl = c->priority >= 0 ? (uint32_t)c->priority : h.sl;

    /* READ: 服务端 QP 只响应，深度给小值即可；SEND: SQ 只发信用，RQ 按 rx_depth */
    bool send_op = h.op == OP_SEND;
    if (send_op) {
        uint32_t cap = (uint32_t)(g_dev.attr.max_qp_wr < g_dev.attr.max_cqe ? g_dev.attr.max_qp_wr : g_dev.attr.max_cqe);
        ack.rx_depth = rx_pick_depth(&h, cap);
    }
    if (rd == 0 || (send_op && ack.rx_depth == 0) ||
        qp_set_create(&qs, h.jettys, send_op ? 2 * RX_CREDIT_INFLIGHT : 1, 2 * RX_CREDIT_INFLIGHT, ack.rx_depth, 0,
                      send_op) != 0) {
        ack.status = -1;
        (void)send_all(fd, &ack, sizeof(ack));
        goto out;
    }
    if (h.op == OP_WRITE) atomic_store(&g_dirty, 1);
    ack.dirty = (uint32_t)atomic_load(&g_dirty);
    ack.n_segs = c->n_segs;
    ack.item_len = c->item_len;
    ack.seg_size = c->seg_size;
    ack.jettys = h.jettys;
    ack.rd_atomic = rd;
    mi = calloc(c->n_segs, sizeof(*mi));
    if (mi == NULL) goto out;
    for (uint32_t i = 0; i < c->n_segs; i++) {
        mi[i].va = (uint64_t)(uintptr_t)g_smem.va[i];
        mi[i].rkey = g_smem.mr[i]->rkey;
    }
    for (uint32_t i = 0; i < h.jettys; i++) qp_fill_ep(&qs, i, c, &me[i]);
    if (send_all(fd, &ack, sizeof(ack)) != 0 ||
        send_all(fd, mi, sizeof(*mi) * c->n_segs) != 0 ||
        send_all(fd, me, sizeof(ep_t) * h.jettys) != 0 ||
        recv_all(fd, peer, sizeof(ep_t) * h.jettys) != 0) {
        LOG("session: exchange failed");
        goto out;
    }
    int32_t st = 0;
    for (uint32_t i = 0; i < h.jettys && st == 0; i++) st = qp_connect(&qs, i, &me[i], &peer[i], c, rd, sl);
    if (send_op && st == 0) {
        mr_info_t cm; /* client 的信用内存，每个 QP 一个 cache line */
        if (recv_all(fd, &cm, sizeof(cm)) != 0) { LOG("session: exchange failed"); goto out; }
        rx_set_alloc(&rs, h.jettys, &h, ack.rx_depth, c);
        rmr = reg_seg(rs.mem, rs.mem_len, IBV_ACCESS_LOCAL_WRITE);
        for (uint32_t i = 0; i < h.jettys; i++) {
            rx_t *r = &rs.rx[i];
            r->qp = qs.qp[i];
            r->rcq = qs.rcq[i];
            r->scq = qs.cq[i];
            for (uint32_t k = 0; k < r->depth; k++) {
                r->rsge[k].addr = (uint64_t)(uintptr_t)(r->buf + r->stride * k);
                r->rsge[k].length = r->msg_len;
                r->rsge[k].lkey = rmr->lkey;
                r->rwr[k].wr_id = k;
                r->rwr[k].sg_list = &r->rsge[k];
                r->rwr[k].num_sge = 1;
            }
            r->csge.addr = (uint64_t)(uintptr_t)r->credit_src;
            r->csge.length = sizeof(uint64_t);
            r->csge.lkey = rmr->lkey;
            r->cwr.opcode = IBV_WR_RDMA_WRITE;
            r->cwr.send_flags = IBV_SEND_SIGNALED;
            r->cwr.sg_list = &r->csge;
            r->cwr.num_sge = 1;
            r->cwr.wr.rdma.remote_addr = cm.va + (uint64_t)i * CACHELINE;
            r->cwr.wr.rdma.rkey = cm.rkey;
        }
        st = rx_set_start(&rs, h.jettys);
    }
    if (send_all(fd, &st, sizeof(st)) != 0 || st != 0) goto out;
    LOG("session: client connected, %s, %u QPs, RC, rd_atomic=%u, sl=%u, rx_depth=%u", OPNAME(h.op), h.jettys, rd, sl,
        ack.rx_depth);

    uint32_t done;
    (void)recv_all(fd, &done, sizeof(done)); /* 阻塞直到 client 结束或断开 */
    if (send_op) rx_set_finish(&rs, h.jettys, fd);
    LOG("session: client finished");
out:
    rx_set_stop(&rs);
    qp_set_destroy(&qs);
    if (rmr) (void)ibv_dereg_mr(rmr);
    rx_set_free(&rs, h.jettys);
    free(mi);
    close(fd);
    return NULL;
}
#else
static void *server_session(void *arg)
{
    int fd = (int)(intptr_t)arg;
    const cfg_t *c = &g_cfg;
    hello_t h;
    hello_ack_t ack = { .magic = RQ_MAGIC };
    jetty_set_t js;
    bool created = false;
    rx_set_t rs = {0};
    urma_target_seg_t *rseg = NULL, *cseg = NULL;

    if (recv_all(fd, &h, sizeof(h)) != 0 || h.magic != RQ_MAGIC || h.version != RQ_VERSION ||
        h.jettys == 0 || h.jettys > MAX_JETTY || h.op > OP_MAX || h.batch == 0 || h.batch > MAX_BATCH) {
        LOG("session: bad hello");
        ack.status = -1;
        (void)send_all(fd, &ack, sizeof(ack));
        goto out;
    }
    urma_transport_mode_t tm = (urma_transport_mode_t)h.trans_mode;
    /* 传输层与 priority 跟随 client；server 端 -P 显式指定时以 server 为准 */
    uint8_t pri = c->priority >= 0 ? (uint8_t)c->priority : pick_priority(-1, h.use_ctp != 0);
    if (c->priority < 0 && pri != (uint8_t)h.priority)
        LOG("session: warn server priority %u != client priority %u", pri, h.priority);

    bool send_op = h.op == OP_SEND;
    if (send_op) {
        uint32_t cap = g_dev.attr.dev_cap.max_jfr_depth, ccap = g_dev.attr.dev_cap.max_jfc_depth;
        ack.rx_depth = rx_pick_depth(&h, (ccap && (cap == 0 || ccap < cap)) ? ccap : cap);
        if (ack.rx_depth == 0) {
            ack.status = -1;
            (void)send_all(fd, &ack, sizeof(ack));
            goto out;
        }
    }
    /* 服务端 jetty 的发送侧只用来响应 READ 或回写信用，深度给小值即可 */
    jetty_set_create(&js, h.jettys, 64, 128, c, tm, pri, ack.rx_depth, 0);
    created = true;

    if (h.op == OP_WRITE) atomic_store(&g_dirty, 1);
    ack.dirty = (uint32_t)atomic_load(&g_dirty);
    ack.n_segs = c->n_segs;
    ack.item_len = c->item_len;
    ack.seg_size = c->seg_size;
    ack.jettys = h.jettys;
    if (send_all(fd, &ack, sizeof(ack)) != 0) goto out;

    urma_seg_t segs[MAX_SEGS];
    for (uint32_t i = 0; i < c->n_segs; i++) segs[i] = g_smem.tseg[i]->seg;
    urma_jetty_id_t ids[MAX_JETTY], peer_ids[MAX_JETTY];
    for (uint32_t i = 0; i < h.jettys; i++) ids[i] = js.jetty[i]->jetty_id;

    if (send_all(fd, segs, sizeof(urma_seg_t) * c->n_segs) != 0 ||
        send_all(fd, ids, sizeof(urma_jetty_id_t) * h.jettys) != 0 ||
        recv_all(fd, peer_ids, sizeof(urma_jetty_id_t) * h.jettys) != 0) {
        LOG("session: exchange failed");
        goto out;
    }

    int32_t st = 0;
    if (tm == URMA_TM_RC || send_op) { /* RC 两端都要 bind；RM 下只有要回写信用时才需导入对端 */
        for (uint32_t i = 0; i < h.jettys && st == 0; i++) {
            if (jetty_import(&js, i, &peer_ids[i], c, tm, h.use_ctp != 0) != 0) st = -1;
        }
    }
    if (send_op && st == 0) {
        urma_seg_t cs; /* client 的信用内存，每个 jetty 一个 cache line */
        if (recv_all(fd, &cs, sizeof(cs)) != 0) { LOG("session: exchange failed"); goto out; }
        cseg = import_seg(&cs);
        if (cseg == NULL) { LOG("session: import credit seg failed"); st = -1; }
    }
    if (send_op && st == 0) {
        rx_set_alloc(&rs, h.jettys, &h, ack.rx_depth, c);
        rseg = reg_seg(rs.mem, rs.mem_len, c);
        for (uint32_t i = 0; i < h.jettys; i++) {
            rx_t *r = &rs.rx[i];
            r->jetty = js.jetty[i];
            r->jfr = js.rx_jfr[i];
            r->rcq = js.rx_jfc[i];
            r->scq = js.jfc_s[i];
            for (uint32_t k = 0; k < r->depth; k++) {
                r->rsge[k].addr = (uint64_t)(uintptr_t)(r->buf + r->stride * k);
                r->rsge[k].len = r->msg_len;
                r->rsge[k].tseg = rseg;
                r->rwr[k].src.sge = &r->rsge[k];
                r->rwr[k].src.num_sge = 1;
                r->rwr[k].user_ctx = k;
            }
            r->csge.addr = (uint64_t)(uintptr_t)r->credit_src;
            r->csge.len = sizeof(uint64_t);
            r->csge.tseg = rseg;
            r->crsge.addr = cseg->seg.ubva.va + (uint64_t)i * CACHELINE;
            r->crsge.len = sizeof(uint64_t);
            r->crsge.tseg = cseg;
            r->cwr.opcode = URMA_OPC_WRITE;
            r->cwr.flag.bs.complete_enable = 1;
            r->cwr.tjetty = js.tjetty[i];
            r->cwr.rw.src.sge = &r->csge; /* WRITE: src = 本端 */
            r->cwr.rw.src.num_sge = 1;
            r->cwr.rw.dst.sge = &r->crsge;
            r->cwr.rw.dst.num_sge = 1;
        }
        st = rx_set_start(&rs, h.jettys);
    }
    if (send_all(fd, &st, sizeof(st)) != 0 || st != 0) goto out;
    LOG("session: client connected, %s, %u jettys, %s+%s, priority=%u, rx_depth=%u", OPNAME(h.op), h.jettys,
        tm == URMA_TM_RC ? "RC" : "RM", h.use_ctp ? "CTP" : "RTP", pri, ack.rx_depth);

    uint32_t done;
    (void)recv_all(fd, &done, sizeof(done)); /* 阻塞直到 client 结束或断开 */
    if (send_op) rx_set_finish(&rs, h.jettys, fd);
    LOG("session: client finished");
out:
    rx_set_stop(&rs);
    if (created) jetty_set_destroy(&js);
    if (cseg) (void)urma_unimport_seg(cseg);
    if (rseg) (void)urma_unregister_seg(rseg);
    rx_set_free(&rs, h.jettys);
    close(fd);
    return NULL;
}
#endif
static int run_server(const cfg_t *c)
{
    dev_init(c);
    server_mem_init(c);

    int lfd = socket(AF_INET, SOCK_STREAM, 0);
    int one = 1;
    setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    struct sockaddr_in addr = { .sin_family = AF_INET, .sin_port = htons(c->port),
                                .sin_addr.s_addr = htonl(INADDR_ANY) };
    if (bind(lfd, (struct sockaddr *)&addr, sizeof(addr)) != 0 || listen(lfd, 64) != 0)
        DIE("listen on port %u failed: %s", c->port, strerror(errno));
    LOG("server: listening on tcp port %u (Ctrl-C to quit)", c->port);

    while (!atomic_load(&g_stop)) {
        int fd = accept(lfd, NULL, NULL);
        if (fd < 0) { if (errno == EINTR) continue; break; }
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
        pthread_t th;
        if (pthread_create(&th, NULL, server_session, (void *)(intptr_t)fd) != 0) { close(fd); continue; }
        pthread_detach(th);
    }
    close(lfd);
    for (uint32_t s = 0; s < c->n_segs; s++) {
#ifdef USE_RDMA
        (void)ibv_dereg_mr(g_smem.mr[s]);
#else
        (void)urma_unregister_seg(g_smem.tseg[s]);
#endif
        munmap(g_smem.va[s], c->seg_size);
    }
    dev_uninit();
    return 0;
}

/* ------------------------------------------------------------------ */
/* Client                                                              */
/* ------------------------------------------------------------------ */
#ifdef USE_RDMA
typedef mr_info_t rseg_t;
#else
typedef struct {
    uint64_t va;
    urma_target_seg_t *tseg;
} rseg_t;
#endif

typedef struct {
    /* 只读热数据 */
    uint32_t idx;
    uint32_t batch;
    uint32_t outstanding;
    uint32_t n_segs;
    uint32_t items_per_seg;
    uint32_t item_len;
    const rseg_t *rsegs;
#ifdef USE_RDMA
    struct ibv_qp *qp;
    struct ibv_cq *cq;
    struct ibv_send_wr *wr; /* batch 个 WR 组成的链表 */
    struct ibv_sge *lsge;   /* batch 个本端 sge */
#else
    urma_jetty_t *jetty;
    urma_jfc_t *jfc;
    urma_jfs_wr_t *wr;      /* batch 个 WR 组成的链表 */
    urma_sge_t *rsge;       /* batch 个远端 sge（READ: rw.src） */
    urma_sge_t *lsge;       /* batch 个本端 sge（READ: rw.dst） */
#endif
    int cpu_send;
    int cpu_poll;
    uint64_t rng;
    uint64_t lat_mask;      /* 采样掩码：seq & lat_mask == 0 的批次采样 */
    uint64_t ring_mask;
    uint64_t *t_post;       /* 采样批次的 post 时间 (ns)，按 seq & ring_mask 存放 */
    uint32_t op;
    _Atomic uint64_t *credit; /* SEND: server 回写的累计信用（条数），READ 为 NULL */
    uint64_t pace_ns;       /* 限速：两批之间的最小间隔，0 = 不限 */
    /* 发送线程写 */
    _Alignas(CACHELINE) _Atomic uint64_t posted;
    _Atomic int send_done;
    uint64_t credit_cache;
    uint64_t credit_stalls; /* 因没有信用而停等的次数 */
    bool stalled;
    /* poll 线程写 */
    _Alignas(CACHELINE) _Atomic uint64_t completed;
    _Atomic uint64_t errors;
    /* 时延统计：只有 poll 线程写，主线程读 */
    _Atomic uint64_t *lat_hist; /* LAT_BUCKETS 个桶 */
    _Atomic uint64_t lat_sum_ns;
    _Atomic uint64_t lat_max_ns;
} __attribute__((aligned(CACHELINE))) jctx_t;

static inline uint32_t lat_idx(uint64_t ns)
{
    if (ns < LAT_SUB) return (uint32_t)ns;
    uint32_t shift = (uint32_t)(63 - __builtin_clzll(ns)) - LAT_SUB_BITS;
    uint64_t i = ((uint64_t)(shift + 1) << LAT_SUB_BITS) + (ns >> shift) - LAT_SUB;
    return i < LAT_BUCKETS ? (uint32_t)i : LAT_BUCKETS - 1;
}

/* 桶内最大值 (ns) */
static inline uint64_t lat_upper(uint32_t i)
{
    if (i < LAT_SUB) return i;
    uint32_t shift = (i >> LAT_SUB_BITS) - 1;
    return (((uint64_t)(i & (LAT_SUB - 1)) + LAT_SUB + 1) << shift) - 1;
}

/* 单写者，load + store 即可，不需要原子加 */
static inline void lat_add(_Atomic uint64_t *p, uint64_t v)
{
    atomic_store_explicit(p, atomic_load_explicit(p, memory_order_relaxed) + v, memory_order_relaxed);
}

static inline void lat_record(jctx_t *j, uint64_t ns)
{
    lat_add(&j->lat_hist[lat_idx(ns)], 1);
    lat_add(&j->lat_sum_ns, ns);
    uint64_t m = atomic_load_explicit(&j->lat_max_ns, memory_order_relaxed);
    if (ns > m) atomic_store_explicit(&j->lat_max_ns, ns, memory_order_relaxed);
}

typedef struct {
    uint64_t cnt[LAT_BUCKETS];
    uint64_t n;
    uint64_t sum;
} lat_snap_t;

/* 汇总所有 jetty/QP 从启动到现在的累计值 */
static void lat_collect(jctx_t *jc, uint32_t n, lat_snap_t *o)
{
    memset(o, 0, sizeof(*o));
    for (uint32_t i = 0; i < n; i++) {
        for (uint32_t b = 0; b < LAT_BUCKETS; b++) o->cnt[b] += atomic_load_explicit(&jc[i].lat_hist[b], memory_order_relaxed);
        o->sum += atomic_load_explicit(&jc[i].lat_sum_ns, memory_order_relaxed);
    }
    for (uint32_t b = 0; b < LAT_BUCKETS; b++) o->n += o->cnt[b];
}

static void lat_diff(lat_snap_t *d, const lat_snap_t *a, const lat_snap_t *b)
{
    for (uint32_t i = 0; i < LAT_BUCKETS; i++) d->cnt[i] = a->cnt[i] - b->cnt[i];
    d->n = a->n - b->n;
    d->sum = a->sum - b->sum;
}

/* 取走并清零本周期最大值 */
static uint64_t lat_take_max(jctx_t *jc, uint32_t n)
{
    uint64_t mx = 0;
    for (uint32_t i = 0; i < n; i++) {
        uint64_t m = atomic_exchange_explicit(&jc[i].lat_max_ns, 0, memory_order_relaxed);
        if (m > mx) mx = m;
    }
    return mx;
}

/* 分位值 num/100000，单位 us；返回所在桶的上界，且不超过实测最大值 */
static double lat_pct(const lat_snap_t *d, uint32_t num, uint64_t max_ns)
{
    if (d->n == 0) return 0;
    uint64_t rank = (d->n * num + 99999) / 100000, acc = 0;
    for (uint32_t b = 0; b < LAT_BUCKETS; b++) {
        acc += d->cnt[b];
        if (acc >= rank) {
            uint64_t v = lat_upper(b);
            return (double)(max_ns && v > max_ns ? max_ns : v) / 1000.0;
        }
    }
    return (double)max_ns / 1000.0;
}

static inline uint64_t xs64(uint64_t *s)
{
    uint64_t x = *s;
    x ^= x >> 12; x ^= x << 25; x ^= x >> 27;
    *s = x;
    return x * 0x2545F4914F6CDD1DULL;
}

static inline uint32_t range32(uint32_t r, uint32_t n)
{
    return (uint32_t)(((uint64_t)r * n) >> 32);
}

#ifdef USE_RDMA
#define R_ADDR(x) (x).wr.rdma.remote_addr
#define R_KEY(x)  (x).wr.rdma.rkey
#define R_SEGKEY  rkey
#else
#define R_ADDR(x) (x).addr
#define R_KEY(x)  (x).tseg
#define R_SEGKEY  tseg
#endif

/* SEND 流控：第 posted 批发出后累计条数不能超过信用。READ 直接放行 */
static inline bool has_credit(jctx_t *j, uint64_t posted)
{
    if (j->credit == NULL) return true;
    uint64_t need = (posted + 1) * j->batch;
    if (likely(need <= j->credit_cache)) return true;
    j->credit_cache = atomic_load_explicit(j->credit, memory_order_acquire);
    if (need <= j->credit_cache) { j->stalled = false; return true; }
    if (!j->stalled) { j->stalled = true; j->credit_stalls++; }
    return false;
}

static inline void fill_batch(jctx_t *j)
{
    if (j->op == OP_SEND) return; /* SEND 的落点由对端 RQE 决定，WR 不用改 */
    const uint32_t B = j->batch, nseg = j->n_segs, nitem = j->items_per_seg, len = j->item_len;
    const rseg_t *rs = j->rsegs;
#ifdef USE_RDMA
    struct ibv_send_wr *r = j->wr;
#else
    urma_sge_t *r = j->rsge;
#endif
    uint64_t s = j->rng;
    if (nseg == 1) {
        const uint64_t base = rs[0].va;
        for (uint32_t k = 0; k < B; k++) {
            uint64_t x = xs64(&s);
            R_ADDR(r[k]) = base + (uint64_t)range32((uint32_t)x, nitem) * len;
        }
    } else {
        for (uint32_t k = 0; k < B; k++) {
            uint64_t x = xs64(&s);
            const rseg_t *sg = &rs[range32((uint32_t)(x >> 32), nseg)];
            R_ADDR(r[k]) = sg->va + (uint64_t)range32((uint32_t)x, nitem) * len;
            R_KEY(r[k]) = sg->R_SEGKEY;
        }
    }
    j->rng = s;
}

#ifdef USE_RDMA
/* 返回 0 成功，1 SQ 满需重试，-1 致命错误 */
static inline int post_batch(jctx_t *j)
{
    struct ibv_send_wr *bad = NULL;
    int st = ibv_post_send(j->qp, j->wr, &bad);
    if (likely(st == 0)) return 0;
    if (st == ENOMEM && bad == j->wr) return 1;
    LOG("QP %u post failed: %s bad_wr=%p first=%p", j->idx, strerror(st), (void *)bad, (void *)j->wr);
    return -1;
}

static inline int poll_cqe(jctx_t *j, cqe_t *cr) { return ibv_poll_cq(j->cq, POLL_BATCH, cr); }
#else
/* 返回 0 成功，1 SQ 满需重试，-1 致命错误 */
static inline int post_batch(jctx_t *j)
{
    urma_jfs_wr_t *bad = NULL;
    urma_status_t st = urma_post_jetty_send_wr(j->jetty, j->wr, &bad);
    if (likely(st == URMA_SUCCESS)) return 0;
    if ((st == URMA_ENOMEM || st == URMA_EAGAIN) && bad == j->wr) return 1;
    LOG("jetty %u post failed: status=%d bad_wr=%p first=%p", j->idx, (int)st, (void *)bad, (void *)j->wr);
    return -1;
}

static inline int poll_cqe(jctx_t *j, cqe_t *cr) { return urma_poll_jfc(j->jfc, POLL_BATCH, cr); }
#endif
static inline int poll_once(jctx_t *j, uint64_t *done, cqe_t *cr)
{
    int n = poll_cqe(j, cr);
    if (n > 0) {
        uint64_t base = *done;
        for (int i = 0; i < n; i++) {
            if (unlikely(!cqe_ok(&cr[i]))) { /* 出错后未发完的 WR 会全部 flush 成错误 CQE，只打印前几条 */
                if (atomic_fetch_add_explicit(&j->errors, 1, memory_order_relaxed) < MAX_ERR_LOG) cqe_log(j->idx, &cr[i]);
            }
            uint64_t seq = base + (uint64_t)i;   /* 顺序完成，第 seq 个 CQE 对应第 seq 批 */
            if ((seq & j->lat_mask) == 0) lat_record(j, now_ns() - j->t_post[seq & j->ring_mask]);
        }
        *done += (uint64_t)n;
        atomic_store_explicit(&j->completed, *done, memory_order_release);
    } else if (n < 0) {
        atomic_fetch_add_explicit(&j->errors, 1, memory_order_relaxed);
        LOG(QNAME " %u poll returned %d", j->idx, n);
        return -1;
    }
    return n;
}

static void *send_thread(void *arg)
{
    jctx_t *j = arg;
    bind_cpu(j->cpu_send);
    const uint64_t out = j->outstanding;
    uint64_t posted = 0, comp = 0;
    uint64_t next_ns = now_ns();

    fill_batch(j);
    while (likely(!atomic_load_explicit(&g_stop, memory_order_relaxed))) {
        if (posted - comp >= out) {
            comp = atomic_load_explicit(&j->completed, memory_order_acquire);
            if (posted - comp >= out) { cpu_relax(); continue; }
        }
        if (!has_credit(j, posted)) { cpu_relax(); continue; }
        if (j->pace_ns) {
            uint64_t t = now_ns();
            if (t < next_ns) { cpu_relax(); continue; }
            next_ns = (next_ns + j->pace_ns > t + 10 * j->pace_ns) ? next_ns + j->pace_ns : t + j->pace_ns;
        }
        if ((posted & j->lat_mask) == 0) j->t_post[posted & j->ring_mask] = now_ns();
        int r = post_batch(j);
        if (unlikely(r != 0)) {
            if (r > 0) { cpu_relax(); continue; }
            atomic_fetch_add_explicit(&j->errors, 1, memory_order_relaxed);
            break;
        }
        posted++;
        atomic_store_explicit(&j->posted, posted, memory_order_release);
        fill_batch(j); /* post 返回后驱动已拷走 WQE，可立即为下一批填地址（与硬件执行重叠） */
    }
    atomic_store_explicit(&j->send_done, 1, memory_order_release);
    return NULL;
}

static void drain(jctx_t *j, uint64_t *done, cqe_t *cr)
{
    uint64_t posted = atomic_load_explicit(&j->posted, memory_order_acquire);
    struct timespec t0, t1;
    clock_gettime(CLOCK_MONOTONIC, &t0);
    while (*done < posted) {
        if (poll_once(j, done, cr) < 0 || atomic_load_explicit(&j->errors, memory_order_relaxed)) break;
        clock_gettime(CLOCK_MONOTONIC, &t1);
        if (t1.tv_sec - t0.tv_sec > 3) {
            LOG(QNAME " %u drain timeout: posted=%lu done=%lu", j->idx, (unsigned long)posted, (unsigned long)*done);
            break;
        }
    }
}

static void *poll_thread(void *arg)
{
    jctx_t *j = arg;
    bind_cpu(j->cpu_poll);
    cqe_t cr[POLL_BATCH];
    uint64_t done = 0;
    while (!atomic_load_explicit(&j->send_done, memory_order_acquire)) {
        if (poll_once(j, &done, cr) < 0) break;
    }
    drain(j, &done, cr);
    return NULL;
}

/* -T single：一个线程既发又收 */
static void *single_thread(void *arg)
{
    jctx_t *j = arg;
    bind_cpu(j->cpu_send);
    cqe_t cr[POLL_BATCH];
    const uint64_t out = j->outstanding;
    uint64_t posted = 0, done = 0;
    uint64_t next_ns = now_ns();

    fill_batch(j);
    while (likely(!atomic_load_explicit(&g_stop, memory_order_relaxed))) {
        while (posted - done < out && has_credit(j, posted)) {
            if (j->pace_ns) {
                uint64_t t = now_ns();
                if (t < next_ns) break;
                next_ns = (next_ns + j->pace_ns > t + 10 * j->pace_ns) ? next_ns + j->pace_ns : t + j->pace_ns;
            }
            if ((posted & j->lat_mask) == 0) j->t_post[posted & j->ring_mask] = now_ns();
            int r = post_batch(j);
            if (unlikely(r != 0)) {
                if (r > 0) break;
                atomic_fetch_add_explicit(&j->errors, 1, memory_order_relaxed);
                goto end;
            }
            posted++;
            fill_batch(j);
        }
        atomic_store_explicit(&j->posted, posted, memory_order_relaxed);
        if (poll_once(j, &done, cr) < 0) goto end;
    }
end:
    atomic_store_explicit(&j->posted, posted, memory_order_release);
    atomic_store_explicit(&j->send_done, 1, memory_order_release);
    drain(j, &done, cr);
    return NULL;
}

/* 同步执行一次 8 字节单边操作，用于启动前抽查；write = false 为 READ */
#ifdef USE_RDMA
typedef uint32_t vkey_t;    /* lkey */
#define VERIFY_HINT(key) LOG("排查: 两端 GID/网段/MTU 是否匹配，ibv_rc_pingpong 或 ib_read_bw 是否能通")
#else
typedef struct { urma_target_seg_t *ltseg; urma_target_jetty_t *tj; } vkey_t;
#define VERIFY_HINT(key) do {                                                                           \
        LOG("本端 EID " EID_FMT, EID_ARGS(g_dev.eid));                                                   \
        LOG("对端 EID " EID_FMT, EID_ARGS((key).tj->id.eid));                                            \
        LOG("排查: urma_admin show topo 看这两个 EID 的端口是否连通、CNA 是否有效；再用 urma_perftest 同设备同 eid 验证"); \
    } while (0)
#endif

static int verify_rw(jctx_t *j, bool write, uint32_t seg, uint32_t item, uint64_t *lbuf, vkey_t key)
{
    const char *name = write ? "WRITE" : "READ";
    const uint64_t raddr = j->rsegs[seg].va + (uint64_t)item * j->item_len;
    cqe_t cr[POLL_BATCH];
#ifdef USE_RDMA
    struct ibv_sge ls = { .addr = (uint64_t)(uintptr_t)lbuf, .length = sizeof(uint64_t), .lkey = key };
    struct ibv_send_wr wr = {0}, *bad = NULL;
    wr.opcode = write ? IBV_WR_RDMA_WRITE : IBV_WR_RDMA_READ;
    wr.send_flags = IBV_SEND_SIGNALED;
    wr.sg_list = &ls;
    wr.num_sge = 1;
    wr.wr.rdma.remote_addr = raddr;
    wr.wr.rdma.rkey = j->rsegs[seg].rkey;
    int pr = ibv_post_send(j->qp, &wr, &bad);
    if (pr) { LOG("verify: post %s failed: %s", name, strerror(pr)); return -1; }
#else
    urma_sge_t rs = { .addr = raddr, .len = sizeof(uint64_t), .tseg = j->rsegs[seg].tseg };
    urma_sge_t ls = { .addr = (uint64_t)(uintptr_t)lbuf, .len = sizeof(uint64_t), .tseg = key.ltseg };
    urma_jfs_wr_t wr = {0}, *bad = NULL;
    wr.opcode = write ? URMA_OPC_WRITE : URMA_OPC_READ;
    wr.flag.bs.complete_enable = 1;
    wr.tjetty = key.tj;
    wr.user_ctx = 0x7E57;
    wr.rw.src.sge = write ? &ls : &rs; wr.rw.src.num_sge = 1;
    wr.rw.dst.sge = write ? &rs : &ls; wr.rw.dst.num_sge = 1;
    if (urma_post_jetty_send_wr(j->jetty, &wr, &bad) != URMA_SUCCESS) { LOG("verify: post %s failed", name); return -1; }
#endif
    uint64_t t0 = now_ns();
    int got = 0;
    bool hinted = false;
    while (got == 0) {
        got = poll_cqe(j, cr);
        if (got < 0) { LOG("verify: poll failed"); return -1; }
        uint64_t el = now_ns() - t0;
        if (got == 0 && !hinted && el > 2000000000ULL) {
            hinted = true;
            LOG("verify: %s 2 秒还没有完成，继续等硬件报错 (最多 %d 秒)", name, VERIFY_WAIT_S);
        }
        if (got == 0 && el > VERIFY_WAIT_S * 1000000000ULL) {
            LOG("verify: %s %d 秒内没有任何 CQE (连错误 CQE 也没有)", name, VERIFY_WAIT_S);
            VERIFY_HINT(key);
            return -1;
        }
    }
    if (!cqe_ok(&cr[0])) { LOG("verify: %s 失败", name); cqe_log(j->idx, &cr[0]); VERIFY_HINT(key); return -1; }
    return 0;
}

/* 启动前抽查，用第 0 个 jetty/QP：
 *   READ/SEND: 随机读 item，核对 server 写入的 tag；dirty 时只检查能否读通
 *   WRITE:     随机写 item 再读回比对 */
static int verify_data(jctx_t *j, const cfg_t *c, bool dirty, uint64_t *lbuf, vkey_t key)
{
    if (c->verify_cnt == 0 || j->item_len < sizeof(uint64_t)) return 0;
    uint64_t rng = 0x9E3779B97F4A7C15ULL ^ (c->op == OP_WRITE ? j->rng : 0);
    for (uint32_t n = 0; n < c->verify_cnt; n++) {
        uint64_t x = xs64(&rng);
        uint32_t s = range32((uint32_t)(x >> 32), j->n_segs);
        uint32_t it = range32((uint32_t)x, j->items_per_seg);
        uint64_t want = ((uint64_t)s << 32) | it, got = 0;
        /* 其他 client 正在 WRITE 时，同一 item 可能恰好被覆盖，重试几次再判失败 */
        for (int retry = 0; retry < (c->op == OP_WRITE ? 5 : 1); retry++) {
            if (c->op == OP_WRITE) {
                want = xs64(&rng);
                *lbuf = want;
                if (verify_rw(j, true, s, it, lbuf, key) != 0) return -1;
            }
            *lbuf = ~want;
            if (verify_rw(j, false, s, it, lbuf, key) != 0) return -1;
            got = *(volatile uint64_t *)lbuf;
            if (got == want) break;
        }
        if (got != want && (c->op == OP_WRITE || !dirty)) {
            LOG("verify: seg %u item %u mismatch: got 0x%lx want 0x%lx", s, it, (unsigned long)got, (unsigned long)want);
            return -1;
        }
    }
    if (c->op == OP_WRITE) LOG("verify: %u random WRITE + 读回比对 OK", c->verify_cnt);
    else LOG("verify: %u random READs OK%s", c->verify_cnt, dirty ? " (server 内存已被 WRITE 改写或未填充，只查连通，不核对内容)" : "");
    return 0;
}

static double now_s(void)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (double)t.tv_sec + (double)t.tv_nsec * 1e-9;
}

/* 端口当前 MTU (字节)，0 = 未知 */
#ifdef USE_RDMA
#define PORT_MTU(me, peer) (128u << ((me).mtu < (peer).mtu ? (me).mtu : (peer).mtu))
#else
static uint32_t port_mtu(void)
{
    uint32_t m = (uint32_t)g_dev.attr.port_attr[0].active_mtu;
    return (g_dev.attr.port_cnt && m >= URMA_MTU_256 && m <= URMA_MTU_8192) ? 128u << m : 0;
}
#endif

static uint64_t sum_completed(jctx_t *js, uint32_t n)
{
    uint64_t s = 0;
    for (uint32_t i = 0; i < n; i++) s += atomic_load_explicit(&js[i].completed, memory_order_relaxed);
    return s;
}

static int run_client(cfg_t *c)
{
    dev_init(c);
#ifdef USE_RDMA
    uint32_t sl = c->priority >= 0 ? (uint32_t)c->priority : 0;
    uint32_t rd_init = (uint32_t)g_dev.attr.max_qp_init_rd_atom;
    if (rd_init > 255) rd_init = 255;
    if (c->rd_atomic && c->rd_atomic < rd_init) rd_init = c->rd_atomic;
    if (rd_init == 0) DIE("设备不支持发起 RDMA READ (max_qp_init_rd_atom=0)");
    const uint32_t dev_max_wr = (uint32_t)g_dev.attr.max_qp_wr, dev_max_cqe = (uint32_t)g_dev.attr.max_cqe;
#else
    const urma_device_cap_t *cap = &g_dev.attr.dev_cap;
    uint8_t pri = pick_priority(c->priority, c->use_ctp);
    const uint32_t dev_max_wr = cap->max_jfs_depth, dev_max_cqe = cap->max_jfc_depth;
#endif

    /* 深度：在途批数 x batch，受设备上限约束 */
    uint32_t max_depth = dev_max_wr ? dev_max_wr : 4096;
    uint32_t jfs_depth = c->outstanding * c->batch;
    if (jfs_depth > max_depth) {
        c->outstanding = max_depth / c->batch;
        if (c->outstanding == 0) DIE("batch %u > 设备 SQ 深度上限 %u", c->batch, max_depth);
        jfs_depth = c->outstanding * c->batch;
        LOG("warn: outstanding clamped to %u (设备 SQ 深度上限=%u)", c->outstanding, max_depth);
    }
    /* JFC 正常每批 1 个 CQE；出错时每个 WR 都可能 flush 出 CQE，按 jfs 深度给足避免溢出 */
    uint32_t jfc_depth = jfs_depth;
    if (dev_max_cqe && jfc_depth > dev_max_cqe) jfc_depth = dev_max_cqe;

    /* 连接 server */
    struct addrinfo hints = { .ai_family = AF_INET, .ai_socktype = SOCK_STREAM }, *ai = NULL;
    char port[16];
    snprintf(port, sizeof(port), "%u", c->port);
    if (getaddrinfo(c->server_ip, port, &hints, &ai) != 0 || ai == NULL) DIE("resolve %s failed", c->server_ip);
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (connect(fd, ai->ai_addr, ai->ai_addrlen) != 0) DIE("connect %s:%u failed: %s", c->server_ip, c->port, strerror(errno));
    freeaddrinfo(ai);
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));

    hello_t h = { .magic = RQ_MAGIC, .version = RQ_VERSION, .jettys = c->jettys, .op = c->op, .batch = c->batch,
                  .verify_cnt = c->verify_cnt };
    const bool send_op = c->op == OP_SEND, write_op = c->op == OP_WRITE;
    if (send_op) { /* 默认取在途量的 2 倍，向上取 2 的幂 */
        uint32_t want = c->rx_depth ? c->rx_depth : (2 * jfs_depth > 1024 ? 2 * jfs_depth : 1024);
        h.rx_depth = 1;
        while (h.rx_depth < want) h.rx_depth <<= 1;
    }
#ifdef USE_RDMA
    h.rd_init = rd_init;
    h.sl = sl;
#else
    h.trans_mode = (uint32_t)c->trans_mode;
    h.use_ctp = c->use_ctp;
    h.priority = pri;
#endif
    hello_ack_t ack;
    if (send_all(fd, &h, sizeof(h)) != 0 || recv_all(fd, &ack, sizeof(ack)) != 0 ||
        ack.magic != RQ_MAGIC || ack.status != 0)
        DIE("handshake failed (server 日志有原因；两端程序须同为 URMA 版或 RDMA 版)");
    if (ack.n_segs == 0 || ack.n_segs > MAX_SEGS || ack.item_len == 0) DIE("bad server layout");
    if (send_op && ack.rx_depth == 0) DIE("bad server rx_depth");
    const uint32_t inl = ((send_op || write_op) && ack.item_len <= c->inline_sz) ? ack.item_len : 0;
    if (c->inline_sz && !inl) LOG("warn: --inline %u 不生效 (仅 --op send/write 且消息长度 %u <= inline)", c->inline_sz, ack.item_len);
    /* 信用内存：每个 jetty/QP 一个 cache line，由 server 单边写入 */
    char *cmem = alloc_mem(4096 * ((c->jettys * CACHELINE + 4095) / 4096), false);
    const uint64_t cmem_len = 4096 * ((c->jettys * CACHELINE + 4095) / 4096);
    for (uint32_t i = 0; i < c->jettys; i++) *(uint64_t *)(cmem + i * CACHELINE) = ack.rx_depth;

    uint64_t items64 = ack.seg_size / ack.item_len;
    if (items64 == 0 || items64 > UINT32_MAX) DIE("items per seg %lu out of range", (unsigned long)items64);
#ifdef USE_RDMA
    if (ack.item_len > g_dev.port.max_msg_sz)
        DIE("item_len %u > max_msg_sz %u", ack.item_len, g_dev.port.max_msg_sz);
    if (ack.rd_atomic == 0 || ack.rd_atomic > rd_init) DIE("bad rd_atomic %u", ack.rd_atomic);

    rseg_t *rsegs = cl_alloc(sizeof(rseg_t) * ack.n_segs);
    ep_t me[MAX_JETTY], peer[MAX_JETTY];
    if (recv_all(fd, rsegs, sizeof(rseg_t) * ack.n_segs) != 0 ||
        recv_all(fd, peer, sizeof(ep_t) * c->jettys) != 0)
        DIE("recv MR/QP info failed");

    qp_set_t qs;
    if (qp_set_create(&qs, c->jettys, jfs_depth, jfc_depth, 0, inl, !c->no_td) != 0) DIE("create QP failed");
    for (uint32_t i = 0; i < c->jettys; i++) qp_fill_ep(&qs, i, c, &me[i]);
    if (send_all(fd, me, sizeof(ep_t) * c->jettys) != 0) DIE("send QP info failed");
    for (uint32_t i = 0; i < c->jettys; i++) {
        if (qp_connect(&qs, i, &me[i], &peer[i], c, ack.rd_atomic, sl) != 0) DIE("connect QP failed");
    }
    struct ibv_mr *cmr = NULL;
    if (send_op) {
        cmr = reg_seg(cmem, cmem_len, IBV_ACCESS_LOCAL_WRITE | IBV_ACCESS_REMOTE_WRITE);
        mr_info_t cm = { .va = (uint64_t)(uintptr_t)cmem, .rkey = cmr->rkey };
        if (send_all(fd, &cm, sizeof(cm)) != 0) DIE("send credit info failed");
    }
    int32_t peer_st;
    if (recv_all(fd, &peer_st, sizeof(peer_st)) != 0 || peer_st != 0) DIE("server side QP connect failed");
#else
    if (inl > cap->max_jfs_inline_len) DIE("--inline %u > max_jfs_inline_len %u", inl, cap->max_jfs_inline_len);
    if (send_op && c->use_ctp && ack.item_len > 4096)
        LOG("warn: CTP 下单条 SEND 最大 4KB (URMA User Guide)，当前 %u，可能失败；可改 --rtp", ack.item_len);
    if (write_op && cap->max_write_size && ack.item_len > cap->max_write_size)
        DIE("item_len %u > max_write_size %u", ack.item_len, cap->max_write_size);
    if (c->op == OP_READ && cap->max_read_size && ack.item_len > cap->max_read_size)
        DIE("item_len %u > max_read_size %u", ack.item_len, cap->max_read_size);

    urma_seg_t *segs = calloc(ack.n_segs, sizeof(urma_seg_t));
    urma_jetty_id_t peer_ids[MAX_JETTY], my_ids[MAX_JETTY];
    if (recv_all(fd, segs, sizeof(urma_seg_t) * ack.n_segs) != 0 ||
        recv_all(fd, peer_ids, sizeof(urma_jetty_id_t) * c->jettys) != 0)
        DIE("recv seg/jetty info failed");

    /* 资源 */
    jetty_set_t js;
    jetty_set_create(&js, c->jettys, jfs_depth, jfc_depth, c, c->trans_mode, pri, 0, inl);
    for (uint32_t i = 0; i < c->jettys; i++) my_ids[i] = js.jetty[i]->jetty_id;
    if (send_all(fd, my_ids, sizeof(urma_jetty_id_t) * c->jettys) != 0) DIE("send jetty ids failed");

    for (uint32_t i = 0; i < c->jettys; i++) {
        if (jetty_import(&js, i, &peer_ids[i], c, c->trans_mode, c->use_ctp) != 0) DIE("import jetty failed");
    }
    urma_target_seg_t *cmr = NULL;
    if (send_op) {
        cmr = reg_seg(cmem, cmem_len, c);
        if (send_all(fd, &cmr->seg, sizeof(urma_seg_t)) != 0) DIE("send credit info failed");
    }
    int32_t peer_st;
    if (recv_all(fd, &peer_st, sizeof(peer_st)) != 0 || peer_st != 0) DIE("server side import/bind failed");

    rseg_t *rsegs = cl_alloc(sizeof(rseg_t) * ack.n_segs);
    urma_target_seg_t **itseg = calloc(ack.n_segs, sizeof(*itseg));
    for (uint32_t s = 0; s < ack.n_segs; s++) {
        itseg[s] = import_seg(&segs[s]);
        if (itseg[s] == NULL) DIE("urma_import_seg %u failed", s);
        rsegs[s].va = segs[s].ubva.va;
        rsegs[s].tseg = itseg[s];
    }
#endif
    /* 本端目标缓冲：每个 jetty 一块 batch*item_len，一次注册 */
    uint64_t lper = ((uint64_t)c->batch * ack.item_len + 4095) & ~4095ULL;
    uint64_t llen = lper * c->jettys + 4096;
    char *lbuf = alloc_mem(llen, c->hugepage);
#ifdef USE_RDMA
    struct ibv_mr *lmr = reg_seg(lbuf, llen, IBV_ACCESS_LOCAL_WRITE);
#else
    urma_target_seg_t *ltseg = reg_seg(lbuf, llen, c);
#endif

    jctx_t *jc = cl_alloc(sizeof(jctx_t) * c->jettys);
    for (uint32_t i = 0; i < c->jettys; i++) {
        jctx_t *j = &jc[i];
        j->idx = i;
        j->batch = c->batch;
        j->outstanding = c->outstanding;
        j->n_segs = ack.n_segs;
        j->items_per_seg = (uint32_t)items64;
        j->item_len = ack.item_len;
        j->rsegs = rsegs;
        j->op = c->op;
        j->credit = send_op ? (_Atomic uint64_t *)(cmem + i * CACHELINE) : NULL;
        j->credit_cache = ack.rx_depth;
#ifdef USE_RDMA
        j->qp = qs.qp[i];
        j->cq = qs.cq[i];
#else
        j->jetty = js.jetty[i];
        j->jfc = js.jfc_s[i];
#endif
        uint64_t ring = 1;
        while (ring < (uint64_t)c->outstanding + 1) ring <<= 1;
        j->ring_mask = ring - 1;
        j->t_post = cl_alloc(sizeof(uint64_t) * ring);
        j->lat_mask = c->lat_sample - 1;
        j->lat_hist = cl_alloc(sizeof(*j->lat_hist) * LAT_BUCKETS);
        if (c->rate_mops > 0) {
            double batches_per_s = c->rate_mops * 1e6 / c->batch / c->jettys;
            j->pace_ns = (uint64_t)(1e9 / batches_per_s);
            if (j->pace_ns == 0) j->pace_ns = 1;
        }
        j->rng = 0x853C49E6748FEA9BULL ^ ((uint64_t)(i + 1) * 0x9E3779B97F4A7C15ULL) ^ (uint64_t)getpid();
#ifdef USE_RDMA
        j->wr = cl_alloc(sizeof(struct ibv_send_wr) * c->batch);
        j->lsge = cl_alloc(sizeof(struct ibv_sge) * c->batch);
        char *mybuf = lbuf + lper * i;
        for (uint32_t k = 0; send_op && ack.item_len >= sizeof(uint64_t) && k < c->batch; k++) {
            uint64_t tag = ((uint64_t)i << 32) | k; /* server 据此核对内容 */
            memcpy(mybuf + (uint64_t)k * ack.item_len, &tag, sizeof(tag));
        }
        for (uint32_t k = 0; k < c->batch; k++) {
            j->lsge[k].addr = (uint64_t)(uintptr_t)(mybuf + (uint64_t)k * ack.item_len);
            j->lsge[k].length = ack.item_len;
            j->lsge[k].lkey = lmr->lkey;
            struct ibv_send_wr *w = &j->wr[k];
            w->wr_id = i;
            w->opcode = IBV_WR_RDMA_READ;
            w->send_flags = (k == c->batch - 1) ? IBV_SEND_SIGNALED : 0; /* 每批只在尾部出一个 CQE */
            w->sg_list = &j->lsge[k];
            w->num_sge = 1;
            w->wr.rdma.rkey = rsegs[0].rkey;
            if (send_op) {
                w->opcode = IBV_WR_SEND;
            } else if (write_op) {
                w->opcode = IBV_WR_RDMA_WRITE;
            }
            if (inl) w->send_flags |= IBV_SEND_INLINE;
            w->next = (k == c->batch - 1) ? NULL : &j->wr[k + 1];
        }
#else
        j->wr = cl_alloc(sizeof(urma_jfs_wr_t) * c->batch);
        j->rsge = cl_alloc(sizeof(urma_sge_t) * c->batch);
        j->lsge = cl_alloc(sizeof(urma_sge_t) * c->batch);
        char *mybuf = lbuf + lper * i;
        for (uint32_t k = 0; send_op && ack.item_len >= sizeof(uint64_t) && k < c->batch; k++) {
            uint64_t tag = ((uint64_t)i << 32) | k; /* server 据此核对内容 */
            memcpy(mybuf + (uint64_t)k * ack.item_len, &tag, sizeof(tag));
        }
        for (uint32_t k = 0; k < c->batch; k++) {
            j->rsge[k].len = ack.item_len;
            j->rsge[k].tseg = rsegs[0].tseg;
            j->lsge[k].addr = (uint64_t)(uintptr_t)(mybuf + (uint64_t)k * ack.item_len);
            j->lsge[k].len = ack.item_len;
            j->lsge[k].tseg = ltseg;
            urma_jfs_wr_t *w = &j->wr[k];
            w->opcode = URMA_OPC_READ;
            w->flag.bs.complete_enable = (k == c->batch - 1) ? 1 : 0; /* 每批只在尾部出一个 CQE */
            w->tjetty = js.tjetty[i];
            w->user_ctx = i;
            if (send_op) {
                w->opcode = URMA_OPC_SEND;
                w->flag.bs.inline_flag = inl ? 1 : 0;
                w->send.src.sge = &j->lsge[k];
                w->send.src.num_sge = 1;
            } else if (write_op) {
                w->opcode = URMA_OPC_WRITE;
                w->flag.bs.inline_flag = inl ? 1 : 0;
                w->rw.src.sge = &j->lsge[k]; /* WRITE: src = 本端 */
                w->rw.src.num_sge = 1;
                w->rw.dst.sge = &j->rsge[k]; /* WRITE: dst = 远端 */
                w->rw.dst.num_sge = 1;
            } else {
                w->rw.src.sge = &j->rsge[k]; /* READ: src = 远端 */
                w->rw.src.num_sge = 1;
                w->rw.dst.sge = &j->lsge[k]; /* READ: dst = 本端 */
                w->rw.dst.num_sge = 1;
            }
            w->next = (k == c->batch - 1) ? NULL : &j->wr[k + 1];
        }
#endif
        if (c->n_cpus > 0) {
            if (c->single_thread) {
                j->cpu_send = c->cpus[i % c->n_cpus];
                j->cpu_poll = -1;
            } else {
                j->cpu_send = c->cpus[(2 * i) % c->n_cpus];
                j->cpu_poll = c->cpus[(2 * i + 1) % c->n_cpus];
            }
        } else {
            j->cpu_send = j->cpu_poll = -1;
        }
    }

#ifdef USE_RDMA
    if (verify_data(&jc[0], c, ack.dirty != 0, (uint64_t *)(lbuf + lper * c->jettys), lmr->lkey) != 0) DIE("data verify failed");
#else
    if (verify_data(&jc[0], c, ack.dirty != 0, (uint64_t *)(lbuf + lper * c->jettys),
                    (vkey_t){ .ltseg = ltseg, .tj = js.tjetty[0] }) != 0) DIE("data verify failed");
#endif

    LOG("client: total in-flight %s = %u (" QNAME " %u x outstanding %u x batch %u), rate limit=%s, err_timeout=%d",
        OPNAME(c->op), c->jettys * c->outstanding * c->batch, c->jettys, c->outstanding, c->batch,
        c->rate_mops > 0 ? "on" : "off", c->err_timeout >= 0 ? c->err_timeout : DEF_ERR_TIMEOUT);
    if (c->rate_mops > 0) LOG("client: rate limit %.2f M ops/s total", c->rate_mops);
#ifdef USE_RDMA
    if (send_op) LOG("client: SEND rx_depth=%u/QP inline=%u", ack.rx_depth, inl);
    else if (write_op) LOG("client: WRITE inline=%u (不受 rd_atomic 限制)", inl);
    else LOG("client: 网络上同时在途的 READ 最多 %u (QP %u x rd_atomic %u)，其余在 SQ 里排队",
        c->jettys * ack.rd_atomic, c->jettys, ack.rd_atomic);
    LOG("client: QPs=%u batch=%u outstanding=%u (sq_depth=%u) mode=%s RC mtu=%d sl=%u tclass=%u segs=%u "
        "items/seg=%u item_len=%u",
        c->jettys, c->batch, c->outstanding, jfs_depth, c->single_thread ? "single" : "split",
        128 << (me[0].mtu < peer[0].mtu ? me[0].mtu : peer[0].mtu), sl, c->tclass, ack.n_segs,
        (uint32_t)items64, ack.item_len);
#else
    if (send_op) LOG("client: SEND rx_depth=%u/jetty inline=%u", ack.rx_depth, inl);
    else if (write_op) LOG("client: WRITE inline=%u", inl);
    LOG("client: jettys=%u batch=%u outstanding=%u (jfs_depth=%u, in-flight WR/jetty=%u) mode=%s "
        "%s+%s priority=%u segs=%u items/seg=%u item_len=%u",
        c->jettys, c->batch, c->outstanding, jfs_depth, c->outstanding * c->batch,
        c->single_thread ? "single" : "split", c->trans_mode == URMA_TM_RC ? "RC" : "RM",
        c->use_ctp ? "CTP" : "RTP", pri, ack.n_segs, (uint32_t)items64, ack.item_len);
#endif
    pthread_t th_s[MAX_JETTY], th_p[MAX_JETTY];
    for (uint32_t i = 0; i < c->jettys; i++) {
        if (c->single_thread) {
            pthread_create(&th_s[i], NULL, single_thread, &jc[i]);
        } else {
            pthread_create(&th_p[i], NULL, poll_thread, &jc[i]);
            pthread_create(&th_s[i], NULL, send_thread, &jc[i]);
        }
    }

    /* 统计 */
    const double B = (double)c->batch;
    double t_start = now_s(), t_prev = t_start, t_meas = 0;
    uint64_t prev = 0, meas_base = 0;
    uint64_t *jprev = calloc(c->jettys, sizeof(uint64_t));
    bool measuring = (c->warmup == 0);
    if (measuring) t_meas = t_start;
#ifdef USE_RDMA
    const uint32_t mtu = PORT_MTU(me[0], peer[0]);
#else
    const uint32_t mtu = port_mtu();
#endif
    /* 每条消息的数据包数；MTU 未知时按 1 个算 */
    const uint32_t pkts = mtu ? (ack.item_len + mtu - 1) / mtu : 1;
    lat_snap_t *ls = calloc(4, sizeof(*ls)); /* 当前 / 上一周期 / 测量起点 / 差值 */
    if (ls == NULL) DIE("oom");
    lat_snap_t *l_cur = &ls[0], *l_prev = &ls[1], *l_base = &ls[2], *l_d = &ls[3];
    uint64_t meas_max = 0, tick_cnt = 0;
    double t_tick = t_start, peak_bps = 0;
    uint32_t ticks = 0;
    char opn[16];
    snprintf(opn, sizeof(opn), "%s ops/s", OPNAME(c->op));
    printf("%8s %14s %10s %10s %10s %10s %10s %10s %8s   (时延单位 us，按批统计)\n", "time(s)",
           opn, "BW(GB/s)", "lat_avg", "lat_p50", "lat_p99", "lat_p999", "lat_max", "errors");
    while (!atomic_load(&g_stop)) {
        usleep(TICK_MS * 1000u);
        uint64_t cur = sum_completed(jc, c->jettys);
        double t = now_s();
        double tick_bps = (double)(cur - tick_cnt) / (t - t_tick);
        if (measuring && tick_bps > peak_bps) peak_bps = tick_bps;
        tick_cnt = cur;
        t_tick = t;
        if (++ticks < c->interval * (1000 / TICK_MS)) continue;
        ticks = 0;

        uint64_t errs = 0;
        for (uint32_t i = 0; i < c->jettys; i++) errs += atomic_load(&jc[i].errors);
        double dt = t - t_prev;
        double bps = (double)(cur - prev) / dt;
        lat_collect(jc, c->jettys, l_cur);
        lat_diff(l_d, l_cur, l_prev);
        uint64_t lmax = lat_take_max(jc, c->jettys);
        if (measuring && lmax > meas_max) meas_max = lmax;
        printf("%8.1f %14.0f %10.3f %10.2f %10.2f %10.2f %10.2f %10.2f %8lu%s\n", t - t_start, bps * B,
               bps * B * ack.item_len / 1e9, l_d->n ? (double)l_d->sum / (double)l_d->n / 1000.0 : 0.0,
               lat_pct(l_d, 50000, lmax), lat_pct(l_d, 99000, lmax), lat_pct(l_d, 99900, lmax), (double)lmax / 1000.0,
               (unsigned long)errs, measuring ? "" : "  (warmup)");
        if (c->per_jetty) {
            for (uint32_t i = 0; i < c->jettys; i++) {
                uint64_t v = atomic_load_explicit(&jc[i].completed, memory_order_relaxed);
                printf("    " QNAME " %3u: %12.0f ops/s\n", i, (double)(v - jprev[i]) / dt * B);
                jprev[i] = v;
            }
        }
        fflush(stdout);
        prev = cur;
        t_prev = t;
        memcpy(l_prev, l_cur, sizeof(*l_prev));
        if (errs) { LOG("errors detected, stop"); break; }
        if (!measuring && t - t_start >= c->warmup) {
            measuring = true;
            t_meas = t;
            meas_base = cur;
            memcpy(l_base, l_cur, sizeof(*l_base));
        }
        if (measuring && c->duration && t - t_meas >= c->duration) break;
    }
    double t_end = now_s();
    uint64_t end_cnt = sum_completed(jc, c->jettys);
    /* 停止之前取快照，不把收尾排空阶段算进时延 */
    lat_collect(jc, c->jettys, l_cur);
    lat_diff(l_d, l_cur, l_base);
    uint64_t last_max = lat_take_max(jc, c->jettys);
    if (measuring && last_max > meas_max) meas_max = last_max;
    atomic_store(&g_stop, 1);

    for (uint32_t i = 0; i < c->jettys; i++) {
        pthread_join(th_s[i], NULL);
        if (!c->single_thread) pthread_join(th_p[i], NULL);
    }

    uint32_t done = 1;
    (void)send_all(fd, &done, sizeof(done));
    bool failed = false;
    uint64_t sent = 0, stalls = 0;
    for (uint32_t i = 0; i < c->jettys; i++) {
        failed |= atomic_load(&jc[i].errors) != 0;
        sent += atomic_load(&jc[i].posted) * c->batch;
        stalls += jc[i].credit_stalls;
    }
    if (send_op) { /* 和 server 对账 */
        rx_result_t res = {0};
        uint64_t expect = failed ? 0 : sent;
        if (send_all(fd, &expect, sizeof(expect)) != 0 || recv_all(fd, &res, sizeof(res)) != 0) {
            LOG("没有收到 server 的对账结果");
            failed = true;
        } else if (!failed && (res.msgs != sent || res.bad)) {
            LOG("对账失败: 发送 %lu 条，server 收到 %lu 条，异常 %lu", (unsigned long)sent, (unsigned long)res.msgs,
                (unsigned long)res.bad);
            failed = true;
        }
    }
    close(fd);
    if (failed) LOG("本轮有错误，结果无效，不输出 summary");
    if (!failed && measuring && t_end > t_meas) {
        double ops = (double)(end_cnt - meas_base) * B / (t_end - t_meas);
        printf("\n==== summary (%.1fs, excluding %us warmup) ====\n", t_end - t_meas, c->warmup);
        double peak = peak_bps * B, len = (double)ack.item_len;
        if (peak < ops) peak = ops; /* 测量时间不足一个窗口时 */
        printf("%-11s: %.3f M  (batch=%u, 1 CQE/batch, %.3f M batch/s)\n",
               opn, ops / 1e6, c->batch, ops / B / 1e6);
        printf("per %-7s: %.3f M ops/s\n", QNAME, ops / c->jettys / 1e6);
        printf("%-11s  %12s %12s\n", "", "average", "peak(" TICK_STR "ms)");
        printf("%-11s: %12.3f %12.3f  Mpps  (每条 %u 个数据包, mtu=%u%s)\n", "packet rate", ops * pkts / 1e6,
               peak * pkts / 1e6, pkts, mtu, mtu ? "" : " 未知");
        printf("%-11s: %12.3f %12.3f  GB/s  (item_len=%u, 不含包头)\n", "bandwidth", ops * len / 1e9, peak * len / 1e9,
               ack.item_len);
        printf("%-11s: %12.3f %12.3f  Gb/s\n", "", ops * len * 8 / 1e9, peak * len * 8 / 1e9);
        static const struct { const char *name; uint32_t num; } pc[] = {
            {"p50", 50000}, {"p99", 99000}, {"p999", 99900}, {"p9999", 99990}, {"p99999", 99999},
        };
        printf("latency(us) : 每批 %u 条从 post 到收到 CQE 的时间，%lu 个样本 (每 %u 批采 1 次)\n", c->batch,
               (unsigned long)l_d->n, c->lat_sample);
        if (l_d->n) {
            printf("  %-8s: %12.2f\n", "avg", (double)l_d->sum / (double)l_d->n / 1000.0);
            for (uint32_t i = 0; i < sizeof(pc) / sizeof(pc[0]); i++) {
                uint64_t need = 100000 / (100000 - pc[i].num); /* 至少要有 1 个样本落在该分位之外 */
                printf("  %-8s: %12.2f%s\n", pc[i].name, lat_pct(l_d, pc[i].num, meas_max),
                       l_d->n < need ? "  (样本不足，仅供参考；加大 -D 或减小 --lat-sample)" : "");
            }
            printf("  %-8s: %12.2f\n", "max", (double)meas_max / 1000.0);
        }
        if (send_op) printf("server 收到 %lu 条，与发送一致；等信用 %lu 次 (占批数 %.2f%%，高说明 server 接收是瓶颈)\n",
                            (unsigned long)sent, (unsigned long)stalls, sent ? 100.0 * (double)stalls * B / (double)sent : 0.0);
    }

#ifdef USE_RDMA
    qp_set_destroy(&qs);
    (void)ibv_dereg_mr(lmr);
    if (cmr) (void)ibv_dereg_mr(cmr);
#else
    jetty_set_destroy(&js);
    for (uint32_t s = 0; s < ack.n_segs; s++) (void)urma_unimport_seg(itseg[s]);
    (void)urma_unregister_seg(ltseg);
    if (cmr) (void)urma_unregister_seg(cmr);
#endif
    munmap(lbuf, llen);
    munmap(cmem, cmem_len);
#ifdef USE_RDMA
    for (uint32_t i = 0; i < c->jettys; i++) { free(jc[i].wr); free(jc[i].lsge); free(jc[i].t_post); free((void *)jc[i].lat_hist); }
    free(jc); free(rsegs); free(jprev); free(ls);
#else
    for (uint32_t i = 0; i < c->jettys; i++) { free(jc[i].wr); free(jc[i].rsge); free(jc[i].lsge); free(jc[i].t_post); free((void *)jc[i].lat_hist); }
    free(jc); free(rsegs); free(itseg); free(segs); free(jprev); free(ls);
#endif
    dev_uninit();
    return failed ? 1 : 0;
}

/* ------------------------------------------------------------------ */
/* 参数                                                                */
/* ------------------------------------------------------------------ */
static uint64_t parse_size(const char *s)
{
    char *e = NULL;
    double v = strtod(s, &e);
    switch (e && *e ? (*e | 0x20) : 0) {
        case 'k': v *= 1024; break;
        case 'm': v *= 1024 * 1024; break;
        case 'g': v *= 1024.0 * 1024 * 1024; break;
        default: break;
    }
    return (uint64_t)v;
}

static int parse_cpus(const char *s, int *out, int max)
{
    int n = 0;
    char *dup = strdup(s), *save = NULL;
    for (char *tok = strtok_r(dup, ",", &save); tok && n < max; tok = strtok_r(NULL, ",", &save)) {
        int a, b;
        if (sscanf(tok, "%d-%d", &a, &b) == 2) {
            for (int x = a; x <= b && n < max; x++) out[n++] = x;
        } else {
            out[n++] = atoi(tok);
        }
    }
    free(dup);
    return n;
}

static void usage(const char *p)
{
    fprintf(stderr,
#ifdef USE_RDMA
        "RDMA READ 极限 QPS 压测 (RC)\n"
#else
        "URMA READ 极限 QPS 压测\n"
#endif
        "  server: %s -s [options]\n"
        "  client: %s -c <server_ip> [options]\n\n"
        "公共:\n"
#ifdef USE_RDMA
        "  -d <dev>          RDMA 设备名，必填，如 mlx5_0 / hns_0 (ibv_devinfo)\n"
        "  -e <gid_idx>      GID index，RoCE 默认自动选 RoCEv2 (IPv4 优先)；IB 默认用 LID\n"
        "  --ib-port <n>     设备端口号 (默认 1)\n"
#else
        "  -d <dev>          裸 UDMA 设备名，必填，如 udmac0d1e4 (urma_admin show -a)\n"
        "  -e <eid_idx>      eid index (默认 0)；用 port EID 走指定物理端口\n"
#endif
        "  -p <port>         带外 TCP 端口 (默认 %u)\n"
#ifdef USE_RDMA
        "  -P <sl>           service level 0-15 (默认 0)，server 跟随 client\n"
        "  --tclass <n>      GRH traffic class = DSCP<<2 (默认 0)，两端都要加\n"
        "  --mtu <bytes>     path MTU 256/512/1024/2048/4096 (默认取两端端口的较小值)\n"
        "  --rd-atomic <n>   每 QP 在途 READ 上限 (默认取两端设备上限的较小值)\n"
#else
        "  -m <rm|rc>        传输模式 (默认 rm)\n"
        "  --rtp             改用 RTP (默认 CTP；RTP 只能用直连端口的 port EID)，server 跟随 client\n"
        "  -P <prio>         jetty priority，默认按 dev_cap 自动匹配 CTP/RTP\n"
        "  --token-plain     seg/jfr 用 PLAIN_TEXT token (默认 NONE)\n"
#endif
        "  --hugepage        用 2M 大页分配内存 (失败自动回退)\n"
        "server:\n"
        "  -n <segs>         内存段数 (默认 4，上限 %u)\n"
        "  -S <size>         每段大小，支持 K/M/G (默认 64M)\n"
        "  -L <len>          每个 item 固定长度，即每次 READ 长度 (默认 64)\n"
        "  --no-fill         不写 item tag（client 只查连通，不核对内容）\n"
        "  -C <cpulist>      SEND 接收线程绑核列表，第 i 个 jetty 用第 i 个核\n"
        "client:\n"
        "  --op <read|write|send>  单边随机 READ (默认) / 单边随机 WRITE / 双边 SEND/RECV，长度 = server 的 -L\n"
        "  --rx-depth <n>    send: server 每个 jetty 的接收队列深度 (默认 2*o*b，至少 1024，取 2 的幂)\n"
        "  --inline <n>      send/write: 消息长度 <= n 时用 inline 发送 (默认 0 = 不用)\n"
#ifdef USE_RDMA
        "  --no-td           不用 thread domain (默认用，post 免锁)\n"
        "  (以下 jetty 即 QP，jfs_depth 即 SQ 深度)\n"
#else
        ""
#endif
        "  -j <jettys>       jetty 数，每个 jetty 一个 send 线程 + 一个 poll 线程 (默认 4)\n"
        "  -b <batch>        每批随机 READ 数 = 每次 post 的 WR 数 (默认 32)\n"
        "  -o <outstanding>  每个 jetty 在途批数 (默认 32，jfs_depth = o*b)\n"
        "  -T <split|single> split: 发/收各一线程 (默认); single: 单线程发收\n"
        "  -C <cpulist>      绑核列表，如 4-35 或 4,6,8；split 下 jetty i 用第 2i/2i+1 个\n"
        "  -D <sec>          测试时长 (默认 20，不含预热；0=直到 Ctrl-C)\n"
        "  -w <sec>          预热 (默认 3)\n"
        "  -i <sec>          打印间隔 (默认 1)\n"
        "  -V <n>            启动前随机抽查 n 个 item 内容 (默认 64，0 关闭)\n"
        "  -v                打印每个 jetty 的 QPS\n"
        "  -R <Mops>         总速率上限 (M ops/s，均分到各 jetty)，用于找稳定上限，默认不限\n"
        "  --lat-sample <n>  每 n 批采样一次完成时延 (2 的幂，默认 64，1 = 每批都采)\n"
        "  --err-timeout <n> 重传超时 [0,31]，超时 = 4.096us*2^n (默认 %d ≈ %.0fms)\n",
        p, p, DEFAULT_PORT, MAX_SEGS, DEF_ERR_TIMEOUT,
        4.096 * (double)(1u << DEF_ERR_TIMEOUT) / 1000.0);
}

enum { OPT_RTP = 1000, OPT_TOKEN, OPT_HUGE, OPT_NOFILL, OPT_LATS, OPT_ERRTO,
       OPT_IBPORT, OPT_TCLASS, OPT_MTU, OPT_RDATOM, OPT_NOTD, OPT_OP, OPT_RXD, OPT_INL };

static void parse_args(int argc, char **argv, cfg_t *c)
{
    static struct option lo[] = {
#ifdef USE_RDMA
        {"ib-port", required_argument, 0, OPT_IBPORT},
        {"tclass", required_argument, 0, OPT_TCLASS},
        {"mtu", required_argument, 0, OPT_MTU},
        {"rd-atomic", required_argument, 0, OPT_RDATOM},
        {"no-td", no_argument, 0, OPT_NOTD},
#else
        {"rtp", no_argument, 0, OPT_RTP},
        {"token-plain", no_argument, 0, OPT_TOKEN},
#endif
        {"hugepage", no_argument, 0, OPT_HUGE},
        {"no-fill", no_argument, 0, OPT_NOFILL},
        {"lat-sample", required_argument, 0, OPT_LATS},
        {"err-timeout", required_argument, 0, OPT_ERRTO},
        {"op", required_argument, 0, OPT_OP},
        {"rx-depth", required_argument, 0, OPT_RXD},
        {"inline", required_argument, 0, OPT_INL},
        {"help", no_argument, 0, 'h'},
        {0, 0, 0, 0},
    };
    int o;
    bool role = false;
    while ((o = getopt_long(argc, argv, "sc:p:d:e:m:P:n:S:L:j:b:o:T:C:D:w:i:V:R:vh", lo, NULL)) != -1) {
        switch (o) {
            case 's': c->is_server = true; role = true; break;
            case 'c': c->is_server = false; role = true; snprintf(c->server_ip, sizeof(c->server_ip), "%s", optarg); break;
            case 'p': c->port = (uint16_t)atoi(optarg); break;
            case 'd': snprintf(c->dev_name, sizeof(c->dev_name), "%s", optarg); break;
#ifdef USE_RDMA
            case 'e': c->gid_idx = atoi(optarg); break;
            case 'm': DIE("RDMA READ 只支持 RC，不需要 -m");
            case OPT_IBPORT: c->ib_port = (uint32_t)atoi(optarg); break;
            case OPT_TCLASS: c->tclass = (uint32_t)atoi(optarg); break;
            case OPT_RDATOM: c->rd_atomic = (uint32_t)atoi(optarg); break;
            case OPT_NOTD: c->no_td = true; break;
            case OPT_MTU:
                for (uint32_t m = IBV_MTU_256; m <= IBV_MTU_4096; m++) if (atoi(optarg) == (128 << m)) c->mtu = m;
                if (c->mtu == 0) DIE("--mtu must be 256/512/1024/2048/4096");
                break;
#else
            case 'e': c->eid_idx = (uint32_t)atoi(optarg); break;
            case 'm':
                if (strcmp(optarg, "rc") == 0) c->trans_mode = URMA_TM_RC;
                else if (strcmp(optarg, "rm") == 0) c->trans_mode = URMA_TM_RM;
                else DIE("bad -m %s", optarg);
                break;
#endif
            case 'P': c->priority = atoi(optarg); break;
            case 'n': c->n_segs = (uint32_t)atoi(optarg); break;
            case 'S': c->seg_size = parse_size(optarg); break;
            case 'L': c->item_len = (uint32_t)parse_size(optarg); break;
            case 'j': c->jettys = (uint32_t)atoi(optarg); break;
            case 'b': c->batch = (uint32_t)atoi(optarg); break;
            case 'o': c->outstanding = (uint32_t)atoi(optarg); break;
            case 'T': c->single_thread = (strcmp(optarg, "single") == 0); break;
            case 'C': c->n_cpus = parse_cpus(optarg, c->cpus, MAX_JETTY * 2); break;
            case 'D': c->duration = (uint32_t)atoi(optarg); break;
            case 'w': c->warmup = (uint32_t)atoi(optarg); break;
            case 'i': c->interval = (uint32_t)atoi(optarg); break;
            case 'V': c->verify_cnt = (uint32_t)atoi(optarg); break;
            case 'v': c->per_jetty = true; break;
#ifndef USE_RDMA
            case OPT_RTP: c->use_ctp = false; break;
            case OPT_TOKEN: c->token_plain = true; break;
#endif
            case OPT_HUGE: c->hugepage = true; break;
            case OPT_NOFILL: c->no_fill = true; break;
            case 'R': c->rate_mops = atof(optarg); break;
            case OPT_OP:
                if (strcmp(optarg, "send") == 0) c->op = OP_SEND;
                else if (strcmp(optarg, "read") == 0) c->op = OP_READ;
                else if (strcmp(optarg, "write") == 0) c->op = OP_WRITE;
                else DIE("--op must be read, write or send");
                break;
            case OPT_RXD: c->rx_depth = (uint32_t)atoi(optarg); break;
            case OPT_INL: c->inline_sz = (uint32_t)atoi(optarg); break;
            case OPT_LATS: c->lat_sample = (uint32_t)atoi(optarg); break;
            case OPT_ERRTO: c->err_timeout = atoi(optarg); break;
            case 'h':
            default: usage(argv[0]); exit(o == 'h' ? 0 : 1);
        }
    }
    if (!role) { usage(argv[0]); exit(1); }
#ifdef USE_RDMA
    if (c->dev_name[0] == '\0') DIE("-d <dev> 必填，如 -d mlx5_0（ibv_devinfo 查看）");
    if (c->priority > 15) DIE("-P (SL) must be 0..15");
    if (c->tclass > 255) DIE("--tclass must be 0..255");
    if (c->ib_port == 0 || c->ib_port > 255) DIE("--ib-port must be 1..255");
    if (c->gid_idx > 255) DIE("-e must be 0..255");
#else
    if (c->dev_name[0] == '\0') DIE("-d <dev> 必填，如 -d udmac0d1e4（urma_admin show -a 查看）");
#endif
    if (c->n_segs == 0 || c->n_segs > MAX_SEGS) DIE("-n must be 1..%u", MAX_SEGS);
    if (c->item_len == 0 || c->seg_size < c->item_len) DIE("need -S >= -L > 0");
    if (c->seg_size / c->item_len > UINT32_MAX) DIE("items per seg must < 2^32");
    if (c->jettys == 0 || c->jettys > MAX_JETTY) DIE("-j must be 1..%u", MAX_JETTY);
    if (c->batch == 0 || c->batch > MAX_BATCH) DIE("-b must be 1..%u", MAX_BATCH);
    if (c->outstanding == 0) DIE("-o must > 0");
    if (c->rx_depth > (1u << 20)) DIE("--rx-depth must be <= 1048576");
    if (c->interval == 0) c->interval = 1;
    if (c->lat_sample == 0 || (c->lat_sample & (c->lat_sample - 1))) DIE("--lat-sample must be power of 2");
    if (c->err_timeout > 31) DIE("--err-timeout must be 0..31");
}

static void on_sig(int s)
{
    (void)s;
    atomic_store(&g_stop, 1);
}

int main(int argc, char **argv)
{
    parse_args(argc, argv, &g_cfg);
    struct sigaction sa = {0};
    sa.sa_handler = on_sig;
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    signal(SIGPIPE, SIG_IGN);
    return g_cfg.is_server ? run_server(&g_cfg) : run_client(&g_cfg);
}
