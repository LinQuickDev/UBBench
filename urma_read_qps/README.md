# urma_read_qps / rdma_read_qps：READ 极限 QPS 压测

同一份源码编两个程序，压测框架、随机算法、统计口径一致，结果可以直接对比：

| 程序 | 编译 | 依赖 | 传输 |
|---|---|---|---|
| `urma_read_qps` | `make` | liburma | RM/RC + CTP/RTP，裸 UDMA 端口 |
| `rdma_read_qps` | `make rdma` | libibverbs | RC QP，RoCEv2 或 IB |

两个程序都支持三种测试，用 client 的 `--op` 选择：`read`（默认，单边随机 READ）、`write`（单边随机 WRITE，见第 11 节）和 `send`（双边 SEND/RECV，见第 10 节）。

第 1~8 节讲 URMA 版的 READ，RDMA 版的差异在第 9 节，SEND/RECV 在第 10 节，WRITE 在第 11 节。两端程序版本必须一致，更新后两台机器都要重新编译。


只用裸 UDMA 设备（如 `udmac0d1e4`），不走 bonding。设备名决定芯片和 UE，`-e` 的 eid_index 决定用哪个 EID，也就是走哪个物理端口。

client 每批随机挑 32 个（`-b` 可改）固定长度的远端地址，组成 32 个 READ WR 的链表，一次 post，只在最后一个 WR 上出 CQE（每批 1 个 CQE）。每个 jetty 配一个发送线程和一个 poll 线程。

## 1. 编译（独立于 umdk 源码树）

依赖：已安装的 umdk-urma（头文件 `/usr/include/ub/umdk/urma`，库 `/usr/lib64/liburma.so`）。

```bash
cd urma_read_qps
make                      # 使用已安装的头文件和库
# 没有安装头文件、只有源码树时：
make URMA_INC="-I<umdk>/src/urma/lib/urma/core/include"
# liburma 不在 /usr/lib64：
make URMA_LIB=-L/opt/umdk/lib64
```

只有一个源文件，也可以直接编译：

```bash
gcc -O3 -mcpu=native -std=gnu11 -I/usr/include/ub/umdk/urma urma_read_qps.c -o urma_read_qps -lurma -lpthread
```

## 2. 选设备和 EID（裸端口）

```bash
urma_admin show -a      # 列出 udma 设备及全部 EID
urma_admin show topo    # 看 primary/port EID、CNA 和两端直连的端口
```

- 设备名 `udmac<X>d<Y>e<Z>`：X = 芯片，Y = IODie，Z = UE。
- 默认 **RM + CTP**，primary EID 和 port EID 都能用。
- **port EID**：只走对应的那个物理端口，测单端口极限用它。
- **primary EID**：可以走本 IODie 所有端口，能到达同一平面的所有节点。
- 如果要改用 RTP（`--rtp`），只能用 port EID，而且两端必须是**直连的那对端口**。
- 程序启动时会校验 eid_index 是否存在，并打印对应的 EID，可以和 `show topo` 对照。
- eid_index 和端口的对应关系每台机器不同，以 `urma_admin show -a` / `show topo` 为准。

## 3. 运行

**server**（被读端，先启动，常驻，可同时接多个 client 进程）：

```bash
# 8 段，每段 1GB 连续内存，每个 item 64B → 每段 16M 个 item
./urma_read_qps -s -d udmac0d1e4 -e <port_eid_idx> -n 8 -S 1G -L 64 --hugepage
```

**client**（发起 READ）：

```bash
# 16 个 jetty，每批 32 个随机 READ，每 jetty 在途 32 批（1024 WR），跑 30s
./urma_read_qps -c <server_ip> -d udmac0d1e4 -e <port_eid_idx> -j 16 -b 32 -o 32 -D 30 -C 4-35
```

默认是 RM + CTP，server 会自动跟随 client 选择的传输层和 priority。

输出示例（数字仅示意格式）：

```
 time(s)     READ ops/s   BW(GB/s)    lat_avg    lat_p50    lat_p99   lat_p999    lat_max   errors   (时延单位 us，按批统计)
     1.0       41234567      2.639     ...
==== summary (30.0s, excluding 3s warmup) ====
READ ops/s : 48.912 M  (batch=32, 1 CQE/batch, 1.529 M batch/s)
per jetty  : 3.057 M ops/s
                  average  peak(100ms)
packet rate:       48.912       50.103  Mpps  (每条 1 个数据包, mtu=4096)
bandwidth  :        3.130        3.207  GB/s  (item_len=64, 不含包头)
           :       25.043       25.653  Gb/s
latency(us) : 每批 32 条从 post 到收到 CQE 的时间，716000 个样本 (每 64 批采 1 次)
  avg / p50 / p99 / p999 / p9999 / p99999 / max
```

指标含义：

- **ops/s**：就是要看的 QPS，每个 WR 算一次。
- **peak**：测量期内每 100ms 统计一次，取最高的一个窗口。不含预热，要看启动阶段的冲高请加 `-w 0`。peak 明显高于 average，说明吞吐跑不稳，见第 7 节。
- **packet rate**：只算数据包，等于 ops/s × ⌈消息长度 ÷ MTU⌉，由完成数推算，不含请求、ACK 和重传包，不是网卡计数。URMA 版的 MTU 取设备 port 0；显示“未知”时按每条 1 个包算。
- **bandwidth**：只算有效数据，不含包头。
- **latency**：是**一整批**从 post 到收到 CQE 的时间，不是单次 READ/SEND 的时延，并且包含在本地发送队列里排队的时间，`-o` 越大越高。要测接近单次的时延，用 `-j 1 -b 1 -o 1 --lat-sample 1`。
- **p99999 需要足够多的样本**：至少 10 万个，建议 100 万以上。不够时会标“样本不足”，加大 `-D` 或减小 `--lat-sample`。max 只统计被采样的批次，要抓到真正的最大值用 `--lat-sample 1`，代价是每批多两次读时钟，会略微拉低 QPS。
- 分位值误差不超过 1.6%；avg 和 max 是精确值。

## 4. 参数

| 参数 | 端 | 默认 | 说明 |
|---|---|---|---|
| `-s` / `-c <ip>` | | | server / client |
| `-d <dev>` | 两端 | 必填 | 裸 UDMA 设备名，如 `udmac0d1e4` |
| `-e <idx>` | 两端 | 0 | eid index，决定走哪个端口 |
| `-p <port>` | 两端 | 18555 | 带外 TCP 端口 |
| `-m rm\|rc` | client | rm | 传输模式，server 跟随 client |
| `--rtp` | client | CTP | 改用 RTP（只能用直连端口的 port EID），server 自动跟随 |
| `-P <prio>` | 两端 | 自动 | jetty priority；默认从 `dev_cap.priority_info` 找第一个匹配 CTP（或 RTP）的，server 不指定时跟随 client |
| `--token-plain` | 两端 | NONE | seg/jfr 用明文 token |
| `--hugepage` | 两端 | 关 | 2M 大页，失败自动回退 4K 页 |
| `-n <segs>` | server | 4 | 内存段数（≤4096），每段独立 mmap + 注册，段内连续 |
| `-S <size>` | server | 64M | 每段大小，支持 K/M/G |
| `-L <len>` | server | 64 | item 固定长度 = 每次 READ 的长度（≤ `max_read_size`） |
| `--no-fill` | server | 关 | 不写 item tag，省初始化时间（client 启动抽查只查连通，不核对内容） |
| `-j <n>` | client | 4 | jetty 数（≤256），每个 jetty 一个 send 线程 + 一个 poll 线程 |
| `-b <n>` | client | 32 | 每批 READ 数 = 每次 post 的 WR 链长度 |
| `-o <n>` | client | 32 | 每个 jetty 在途批数；`jfs_depth = o × b`，超过 `max_jfs_depth` 会自动收敛 |
| `-T split\|single` | client | split | split：发、收各一个线程；single：一个线程既发又收 |
| `-C <cpus>` | client | 不绑 | 如 `4-35` 或 `4,6,8`；split 下 jetty i 的 send 用第 2i 个、poll 用第 2i+1 个 |
| `-D <s>` | client | 20 | 测试时长（不含预热），0 = 直到 Ctrl-C |
| `-w <s>` | client | 3 | 预热时长，不计入 summary |
| `-i <s>` | client | 1 | 打印间隔 |
| `-V <n>` | client | 64 | 正式测试前随机读 n 个 item，核对 server 写的 tag（`seg<<32 \| item`），0 关闭 |
| `-v` | client | 关 | 打印每个 jetty 的 QPS |
| `-R <Mops>` | client | 不限 | 总速率上限（M ops/s，均分到各 jetty），用来找能稳定跑住的上限 |
| `--lat-sample <n>` | client | 64 | 每 n 批采样一次批完成时延（post → CQE），2 的幂，1 = 每批都采 |
| `--err-timeout <n>` | client | 17 | jfs 重传超时 = 4.096us × 2^n（17 ≈ 537ms，10 ≈ 4ms） |

## 5. 实现要点（为什么这样写）

- **热路径只改地址**：每个 jetty 预先建好 32 个 WR 的链表和 SGE，每批只更新 32 个远端 `addr`（多段时还有 `tseg` 指针），然后一次 `urma_post_jetty_send_wr`，一次门铃。
- **随机数无除法**：xorshift64* 出 64 位随机数，高 32 位选段、低 32 位选 item，用 `(r * n) >> 32` 映射到区间。
- **每批 1 个 CQE**：只有最后一个 WR 带 `complete_enable`。默认是顺序完成，尾部 CQE 到达时 SQ 的 ci 已推进过整批。
- **无锁背压**：发送线程只写 `posted`，poll 线程只写 `completed`，两者在不同 cache line。`posted - completed < outstanding` 才发下一批，不会把 SQ 打满。
- **lock_free**：每个 jetty 只有一个发送线程、每个 JFC 只有一个 poll 线程，所以 jetty 和 JFC 都开了 `lock_free`。UDMA 驱动里 poll 只更新 SQ 的 ci，不拿 SQ 锁，发收分在两个线程是安全的。
- **每 jetty 独立 JFC**，poll 线程之间互不竞争。
- **本端目标缓冲固定**：每个 jetty 有一块 `b × L` 的本地缓冲，每批写回同一组槽位（压测不关心数据内容，且对 cache 更友好）。
- **裸端口**：不依赖 `urma_ubagg.h`，不设置 bonding 模式；jetty 导入用普通 `urma_rjetty_t`，`max_sge = 1`。

## 6. 冲 50M pps 的调参建议

1. **先跑基线**：用同样的设备和 eid 跑 `urma_perftest read_bw -d udmac0d1e4 -e <idx> -s 64 ...`（以你环境的 perftest 参数为准），确认单端口的硬件上限。
2. **加 jetty**：单个发送线程 post 32 个 WR 一般在亚微秒到 1µs 级，所以单 jetty 大约几百万到一两千万 ops/s。从 `-j 8` 开始往上加到 QPS 不再增长（16 / 24 / 32）。
3. **在途量**：`-o` 至少 16~64。QPS 不随 jetty 数增长但 CPU 没跑满时，加大 `-o`；`-o × -b` 要 ≤ `max_jfs_depth`。
4. **绑核**：`-C` 绑到网卡所在 IODie / NUMA 的核上，避开 0 号核和中断核。split 模式每个 jetty 占 2 个核；核不够时用 `-T single`，单线程发收往往每核效率更高，可以两种都测。
5. **多进程**：单进程到顶后，可以用多个 client 进程（`-C` 用不同核）同时连同一个 server，把各进程的 ops/s 相加。
6. **大页**：两端都加 `--hugepage`（需要先 `echo N > /proc/sys/vm/nr_hugepages`），总内存很大、地址随机分布时可以减少 UMMU/TLB miss。
7. **item 长度**：`-L 8`~`64` 测小包极限 pps。`-L` 越大越先被带宽限住（BW 列可以对照）。
8. **一个 IODie 的多个端口**：一个进程只绑一个 eid（一个端口）。想把一个 die 的所有端口一起压满，就按端口各起一组 server/client 进程（用不同的 `-e`、`-p`、`-C`），把 ops/s 相加。注意同一 IODie 上的不同 UE 共享物理端口带宽。

## 7. 吞吐先高后掉 / 多 jetty 反而更低

现象：加大负载后吞吐先冲高，然后掉到一个很低的稳定值，或者一开始就很低。这是过载崩溃：在途 READ 太多，超过了硬件某项资源的处理能力，引发丢包/NAK → 重传，重传又占用同样的处理能力，于是系统卡在低吞吐状态出不来。

先看输出里的时延列：
> 出现错误 CQE 时程序会停止、不输出 summary，并返回非 0。

- **lat_max 出现几百 ms（接近 `--err-timeout` 对应的超时，默认约 537ms）**：有 WR 在等超时重传。用 `--err-timeout 10` 再测，掉速后的吞吐明显上升即可确认。
- **lat_p50 整体抬高（比如从几十 us 到几百 us），lat_max 不大**：是硬件排队或服务能力下降（比如 server 端 UMMU 页表遍历），不是超时重传。

排查实验（每次只改一个变量）：
1. 固定 `-j 6`，`-o` 取 4 / 8 / 16 / 32：找到崩溃时的总在途量（启动日志会打印 `total in-flight READ`）。
2. 固定总在途量，改 jetty 数：崩溃点只跟总在途量有关，说明是在途 READ 相关的资源上限。
3. 不限在途量，用 `-R 45 / 50 / 55` 限速：找出能稳定跑住的最高速率。
4. server 加 `--hugepage`，或者把 `-n`/`-S` 缩小（比如 1 段 64M）：崩溃消失或推后，说明是 server 端地址翻译（UMMU/TLB）。
5. 两端各在掉速前后执行 `urma_admin show_stats -d <dev> -R 8 -k 8`，对比 tx_pkt/rx_pkt 的增长速度和 *_pkt_err：包速没降但有效吞吐降了，说明在重传。同时看 `dmesg`。

## 8. 常见问题

| 现象 | 排查 |
|---|---|
| `urma_get_device_by_name` 失败 | `urma_admin show -a` 确认设备名；容器内看是否已分配 EID |
| `eid_index ... 不在 EID 列表中` | 这个 eid 不在当前命名空间，或编号写错，用 `urma_admin show -a` 查 |
| import jetty 失败 / verify 超时 | CTP 依赖 CNA 路由：`show topo` 看两端端口 CNA 是否有效且连通（CNA 为 Invalid 时不通）；用 `--rtp` 时必须是直连端口的 port EID；手动 `-P` 时两端要一致；日志里出现 "no priority matches CTP" 时用 `-P` 指定 CTP 对应的 priority |
| `CQE error status=...` | 远端访问错误一般是 token 策略不一致（两端都加或都不加 `--token-plain`）；ACK 超时是链路问题 |
| `verify: READ ... 没有任何 CQE` 或 `status=9`（重传超时） | 请求发出后没有收到对端应答。import 成功不代表链路通。依次查：两端 `-d`/`-e` 对应的端口在 `show topo` 中是否连通、CNA 是否有效；`-P` 是否一致；是否在同一台机器自己连自己；是否有别的压测正占满链路。想快速看到错误码可加 `--err-timeout 10` |
| verify mismatch | 读回内容和预期不符，说明地址或内存访问有问题；WRITE 测试时也可能是其他 client 正在写同一小块内存，加大 `-n`/`-S` 后重试 |
| outstanding clamped | `-o × -b` 超过了 `max_jfs_depth`，工具会自动降低 |

## 9. RDMA 版（rdma_read_qps）

### 编译

```bash
# 依赖 rdma-core 开发包：openEuler/RHEL: rdma-core-devel，Ubuntu/Debian: libibverbs-dev
make rdma
# 头文件或库不在默认位置：
make rdma IBV_INC=-I/path/include IBV_LIB=-L/path/lib
```

### 运行

```bash
ibv_devinfo                 # 查设备名、端口状态
# server
./rdma_read_qps -s -d mlx5_0 -n 8 -S 1G -L 64 --hugepage
# client：16 个 QP，每批 32 个随机 READ
./rdma_read_qps -c <server_ip> -d mlx5_0 -j 16 -b 32 -o 8 -D 30 -C 4-35
```

`<server_ip>` 只用于 TCP 交换建链信息，不必是 RDMA 网卡的 IP。两端都要用 `rdma_read_qps`，和 URMA 版混用会握手失败。

### 参数差异

没列出的参数（`-n -S -L -j -b -o -T -C -D -w -i -V -v -R --hugepage --lat-sample` 等）和 URMA 版相同。`-j` 是 QP 数。`-m`、`--rtp`、`--token-plain` 在 RDMA 版没有。

| 参数 | 端 | 默认 | 说明 |
|---|---|---|---|
| `-d <dev>` | 两端 | 必填 | 设备名，如 `mlx5_0`、`hns_0` |
| `-e <idx>` | 两端 | 自动 | GID index。RoCE 自动选 RoCEv2，IPv4 地址优先；IB 默认用 LID，指定后走 GRH |
| `--ib-port <n>` | 两端 | 1 | 设备端口号 |
| `-P <sl>` | client | 0 | service level，server 跟随 |
| `--tclass <n>` | 两端 | 0 | traffic class = DSCP << 2，无损队列按 DSCP 映射时要设 |
| `--mtu <bytes>` | 两端 | 自动 | path MTU，取两端较小值 |
| `--rd-atomic <n>` | 两端 | 自动 | 每个 QP 在途 READ 上限，取两端设备能力的较小值 |
| `--err-timeout <n>` | 两端 | 14 | QP 重传超时 = 4.096us × 2^n（14 ≈ 67ms） |
| `--no-td` | client | 关 | 不用 thread domain，用来对比锁开销 |

### 和 URMA 版最大的不同：每个 QP 的在途 READ 有硬上限

RC QP 真正发到网络上的 READ 数受 `rd_atomic` 限制，很多网卡是 16。超出的 WR 只在 SQ 里排队，所以：

- **提高并发靠加 QP（`-j`），不靠加 `-o`**。单 QP 上限约等于 `rd_atomic ÷ 往返时延`，例如 16 ÷ 2us = 8M ops/s。
- `-o` 只要保证 SQ 不空就够，建议 2~8。再大只会抬高 `lat_*`，因为它从 post 开始计时，包含排队时间。
- 和 URMA 对比在途量时，RDMA 要看启动日志里的 `网络上同时在途的 READ 最多 N`，不要看 `total in-flight READ`。

### 性能设计

- 每个 QP 独立 CQ，每批一次 `ibv_post_send`、一个 CQE，热路径只改远端地址和 rkey。
- client 的每个 QP 放进单独的 thread domain：驱动去掉 QP 锁，mlx5 上还会独占门铃页，多线程 post 不互相争抢。驱动不支持时自动回退，启动日志会打印 `thread domain: n/N QP`。

### 常见问题

| 现象 | 排查 |
|---|---|
| `ibv_reg_mr failed` | `ulimit -l unlimited` |
| 没找到可用的 RoCEv2 GID | 网卡没配 IP；用 `show_gids` 查，再用 `-e` 指定 |
| QP -> RTR failed | GID 选错或两端网段不通 |
| `ibv_create_qp failed` | SQ 太深，减小 `-o` |
| `transport retry counter exceeded` | 网络不通或丢包：查两端 GID、MTU、PFC/ECN 配置和 `--tclass` |
| `remote access error` | server 端内存已释放或 server 重启过，重跑 client |
| QPS 随负载上升反而下降 | 看 `/sys/class/infiniband/<dev>/ports/1/hw_counters/` 里的 `out_of_sequence`、`local_ack_timeout_err`、`rnr_nak_retry_err`（mlx5 的计数名） |

最好先用同样条件跑一次 `ib_read_bw -d <dev> -s 64 -q 16 -l 32 -Q 32` 作基线（`-l`、`-Q` 以你的 perftest 版本支持为准）。

## 10. SEND/RECV 测试（--op send）

URMA 版和 RDMA 版用法相同，下面以 URMA 版为例，RDMA 版换成 `rdma_read_qps` 和对应的 `-d` 即可。

```bash
# server：-L 是消息长度；-C 绑接收线程，第 i 个 jetty 用第 i 个核
./urma_read_qps -s -d udmac0d1e4 -e <eid_idx> -n 1 -S 64M -L 64 -C 4-19
# client
./urma_read_qps -c <server_ip> -d udmac0d1e4 -e <eid_idx> --op send -j 16 -b 32 -o 8 -D 30 -C 4-35
```

server 不用指定 `--op`，由 client 决定；同一个 server 可以先后跑 read 和 send。`-n`/`-S` 的内存只用于 READ 和启动前的连通性抽查，测 send 时给小一点即可。

### 参数

| 参数 | 端 | 默认 | 说明 |
|---|---|---|---|
| `--op read\|write\|send` | client | read | 测试类型 |
| `--rx-depth <n>` | client | 自动 | server 每个 jetty/QP 的接收队列深度。默认 `2 × o × b`，至少 1024，向上取 2 的幂；超过设备上限会减半收敛。至少要 `4 × max(b, 32)` |
| `--inline <n>` | client | 0 | SEND 和 WRITE 都可用。消息长度 ≤ n 时用 inline 发送，省一次网卡读内存，但 WQE 变大。小消息建议对比 `--inline 64` 和不加 |
| `-C <cpus>` | server | 不绑 | 接收线程绑核 |

### 工作方式

- **发送端**：和 READ 相同，每批 post 32 个 WR，只有最后一个产生 CQE。
- **接收端**：每个 jetty/QP 一个线程，有独立的接收队列和 CQ，每收够 32 条批量补一次接收缓冲。
- **流控**：server 每补充 1/4 队列深度，就用一次 8 字节单边 WRITE 把累计额度写到 client 内存，client 不会超发，因此不会触发 RNR 重传。
- **对账**：结束时比对收发条数，不一致就报错、不输出 summary。每个 jetty 的前 `-V` 条还会核对内容，所有消息都核对长度。

### 看结果

- `SEND ops/s` 是 client 收到完成的消息数，也就是单向消息速率，不是请求 + 应答的往返次数。
- **SEND 通常比 READ 更吃 server CPU**：READ 不占 server CPU，而 SEND 的每条消息在 server 上都有一个 CQE，不能像发送端那样每批合并成一个。
- summary 最后一行的 **等信用占比**：接近 0 说明瓶颈在 client 或网络；明显偏高说明 server 接收线程跟不上，应给 server 绑核、加 `-j`，或加大 `--rx-depth`。
- RDMA 的 SEND 不受 `rd_atomic` 限制，所以单 QP 的 SEND 可能高于 READ，`-o` 也可以比 READ 开得大。
- **URMA CTP 下单条 SEND 最大 4KB**（见 URMA User Guide），`-L` 超过时会打印警告。
- 多个 client 同时测 send 时，每个 client 在 server 上都会另起一组接收线程，绑核会重叠。

## 11. WRITE 测试（--op write）

```bash
# server 和 READ 完全一样，不用加参数
./urma_read_qps -s -d udmac0d1e4 -e <eid_idx> -n 8 -S 1G -L 64 --hugepage
# client
./urma_read_qps -c <server_ip> -d udmac0d1e4 -e <eid_idx> --op write -j 16 -b 32 -o 8 -D 30 -C 4-35
```

RDMA 版换成 `rdma_read_qps` 和对应的 `-d`。

- **方式**：和 READ 相同，每批随机选 32 个 server item，各写入 `-L` 字节，只有最后一个 WR 产生 CQE。数据来自本端固定的 32 个槽位。
- **`WRITE ops/s`** 是 client 收到完成的写次数。完成表示对端网卡已确认，不代表 server CPU 已经看到数据。
- **启动前抽查**：随机写若干 item 再读回比对（`-V 0` 关闭）。正式压测阶段不逐条核对内容。
- **WRITE 会改写 server 内存**：跑过 WRITE 后，后续 READ/SEND 测试的启动抽查只检查能否读通，不再核对内容，日志会说明。需要核对内容时重启 server。
- **RDMA 的 WRITE 不受 `rd_atomic` 限制**，单 QP 通常比 READ 高，`-o` 可以开得更大。
- **`--inline`**：小消息建议对比 `--inline 64` 和不加。URMA 的上限是设备的 `max_jfs_inline_len`。
