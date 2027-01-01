# Sanguine Benchmark Record

Generated from [`benchmarks/runs/`](../benchmarks/runs/) via `blood run sanguine.bench.main -- render` (verified in CI by `blood run sanguine.bench.main -- render --check`). Do not edit between the markers by hand.

- **Local refactor loop:** `blood run sanguine.bench.main -- paired --against origin/main --quick`
- **Commit a milestone campaign:** `blood run sanguine.bench.main -- record --from <campaign.json> --label "<title>"`

<!-- BEGIN GENERATED: sanguine.bench.render -->

### Recorded Campaigns & Hardware Profiles

| Run ID | Label | Revision(s) | Kind | Compiler | Hardware | Warp Runs | Sanguine Warp Errs / `503` | Other Recorded Errs (Ref / CAS / Fault) |
|---|---|---|---|---|---|---:|---:|---|
| `2026-12-23-m14-1-multi-raft` | M14.1 multi-Raft baseline | `m14.1-multi-raft` | `snapshot` | `blood 0.0.19` | Apple M1 Pro (32 GiB, arm64) | 14 | 0 / n/a | none |
| `2026-12-24-m12-large-objects` | M12 large-object & JBOD4 baseline | `992f5e7` | `snapshot` | `blood 0.0.19` | Apple M1 Pro (32 GiB, arm64) | 12 | 0 / n/a | none |
| `2026-12-25-m15-full-suite` | M15 full head-to-head & resilience suite | `bda1a78` | `snapshot` | `blood 0.0.19` | Apple M1 Pro (32 GiB, arm64) | 58 | 0 / n/a | ref-warp=12223, cas=8753 (`503`=300), fault=480, gc=-0.1% |
| `2026-12-25-m16-post-audit` | M16 (post-audit A1-A8 + 4-tier Raft RPC DAG fix) | `b25ffcf` | `snapshot` | `blood 0.0.19` | Apple M1 Pro (32 GiB, arm64) | 50 | 0 / n/a | ref-warp=13771, cas=450 (`503`=0), fault=685 |
| `2026-12-26-pr32-single-node` | Effect of PR #32 alone, single node | `d284d1f` → `d6b15e1` | `paired` | `blood 0.0.19` | Apple M1 Pro (32 GiB, arm64) | 16 | 0 / 0 | none |
| `2026-12-26-post-refactor` | Post-refactor paired campaign | `e0875e4` → `d094a56` | `paired` | `blood 0.0.19` | Apple M1 Pro (32 GiB, arm64) | 162 | 0 / 0 | fault=2111 |

### Longitudinal Progress (by Hardware Profile)

#### Hardware: Apple M1 Pro (10c, 32 GiB, macOS-27.0.1-arm64-arm-64bit-Mach-O, arm64) (`apple-m1-pro-10c-32g-darwin-arm64`)

Medians of each run's `new` revision on this hardware profile. Single-run `snapshot` baselines and alternating multi-round `paired` campaigns are listed together for trajectory tracking; use paired A/B campaigns for strict apples-to-apples attribution.

**1 node, replicated**

| Workload | Unit | `m14-1-multi-raft` (`m14.1-multi-raft`) | `m12-large-objects` (`992f5e7`) | `m15-full-suite` (`bda1a78`) | `m16-post-audit` (`b25ffcf`) | `pr32-single-node` (`d6b15e1`) | `post-refactor` (`d094a56`) |
|---|---|---:|---:|---:|---:|---:|---:|
| `stat-4k` | obj/s | 40,035 | — | 38,264 | 25,792 | 24,976 | 28,531 |
| `get-4k` | obj/s | 36,217 | — | 32,122 | 24,365 | 23,659 | 28,193 |
| `put-4k` | obj/s | 434 | — | 320 | 690 | 909 | 1,354 |
| `put-64k` | obj/s | — | — | 329 | 493 | — | 1,345 |
| `put-1m` | MiB/s | 287 | — | 256 | 287 | — | 458 |
| `put-16m` | MiB/s | — | — | 958 | 573 | — | 1,129 |
| `put-64m` | MiB/s | — | 815 | 877 | 767 | — | 1,043 |
| `get-1m` | MiB/s | 2,873 | — | 2,843 | 3,061 | — | 3,513 |
| `get-16m` | MiB/s | — | — | 2,767 | 3,612 | — | 3,570 |
| `get-64m` | MiB/s | — | 3,086 | 3,105 | 3,436 | — | — |
| `range-64m` | MiB/s | — | 1,946 | 1,536 | 1,836 | — | 2,721 |
| `list-1k` | obj/s | 475,955 | — | 300,548 | 313,847 | 262,889 | 450,544 |
| `list-10k` | obj/s | — | — | 287,756 | 392,088 | — | 592,795 |
| `mixed-64k` | obj/s | 1,608 | — | 1,105 | 1,543 | — | 2,988 |

**1 node, 4 drives, EC 2+2**

| Workload | Unit | `post-refactor` (`d094a56`) |
|---|---|---:|
| `put-1m` | MiB/s | 203 |
| `put-64m` | MiB/s | 553 |
| `get-64m` | MiB/s | 3,260 |
| `range-64m` | MiB/s | 2,693 |

**3 nodes, EC 2+1**

| Workload | Unit | `m14-1-multi-raft` (`m14.1-multi-raft`) | `m15-full-suite` (`bda1a78`) | `m16-post-audit` (`b25ffcf`) | `post-refactor` (`d094a56`) |
|---|---|---:|---:|---:|---:|
| `put-4k` | obj/s | 148 | 98.0 | 99.8 | 112 |
| `put-1m` | MiB/s | 141 | 104 | 98.0 | 109 |
| `put-64m` | MiB/s | — | 276 | 253 | 791 |
| `get-4k` | obj/s | 12,520 | 7,991 | 9,665 | 11,848 |
| `stat-4k` | obj/s | 21,853 | 18,974 | 20,982 | 25,419 |
| `list-1k` | obj/s | 284,735 | 99,511 | 84,459 | 123,622 |
| `get-64m` | MiB/s | — | 1,388 | 1,103 | 1,890 |
| `range-64m` | MiB/s | — | 150 | 131 | 1,247 |

**3 nodes, replicated**

| Workload | Unit | `m15-full-suite` (`bda1a78`) | `m16-post-audit` (`b25ffcf`) | `post-refactor` (`d094a56`) |
|---|---|---:|---:|---:|
| `put-4k` | obj/s | 99.9 | 102 | 120 |
| `put-64m` | MiB/s | 231 | 198 | 469 |

**Kernels (`blood bench`, µs — lower is faster)**

| Kernel | `m16-post-audit` (`b25ffcf`) | `post-refactor` (`d094a56`) |
|---|---:|---:|
| `bench_crc32c_1m` | 601 | 206 |
| `bench_crc64nvme_1m` | 736 | 567 |
| `bench_md5_1m` | 2,029 | 1,609 |
| `bench_rs_decode_degraded_2_1_1m` | 1,507 | 778 |
| `bench_rs_decode_degraded_4_2_1m` | 2,259 | 814 |
| `bench_rs_decode_healthy_2_1_1m` | 654 | 503 |
| `bench_rs_encode_2_1_1m` | 4,039 | 2,867 |
| `bench_rs_encode_2_1_64k` | 255 | 180 |
| `bench_rs_encode_4_2_1m` | 4,993 | 2,895 |
| `bench_rs_encode_storage_2_1_1m` | 3,405 | 2,377 |
| `bench_rs_encode_stripe_2_1_1m` | — | 778 |
| `bench_sha256_1m` | 629 | 484 |

### Latest Paired Campaign: Post-refactor paired campaign (`2026-12-26-post-refactor`)

Base is `e0875e42697a513898efd8a0b59d30730f7af691`, new is `d094a56b6cd4678ac0357127aa77ed5061e17344`. Hardware: Apple M1 Pro (10c, 32 GiB, macOS-27.0.1-arm64-arm-64bit-Mach-O, arm64).
Notes: Base is origin/main after PR #32; one SSD and lo0 are shared by all nodes and by the load generator.

Healthy workloads: 162 runs. Client errors, base / new: 0 / 0. `503`s, base / new: 0 / 0.

#### Throughput and Latency

**1 node, replicated** — 78 runs of 7s; power: AC, load 5.9–13.4

| Workload | Unit | Base: median [min–max] | New: median [min–max] | Ratio | p50 ms | p99 ms | Errors | `503` |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| `stat-4k` | obj/s | `27,931` [25,569–29,027] | `28,531` [24,773–29,755] | 1.02× | 0.60 → 0.50 | 1.10 → 1.10 | 0 / 0 | 0 / 0 |
| `get-4k` | obj/s | `27,582` [27,176–28,944] | `28,193` [27,015–28,557] | 1.02× | 0.60 → 0.50 | 1.20 → 1.10 | 0 / 0 | 0 / 0 |
| `put-4k` | obj/s | `792` [760–825] | `1,354` [1,336–1,421] | **1.71×** | 18.7 → 10.7 | 60.2 → 23.1 | 0 / 0 | 0 / 0 |
| `put-64k` | obj/s | `732` [698–752] | `1,345` [1,243–1,374] | **1.84×** | 20.1 → 11.4 | 65.6 → 28.9 | 0 / 0 | 0 / 0 |
| `put-1m` | MiB/s | `308` [306–382] | `458` [429–463] | **1.49×** | 47.0 → 34.0 | 103 → 52.5 | 0 / 0 | 0 / 0 |
| `put-16m` | MiB/s | `1,118` [898–1,166] | `1,129` [1,043–1,213] | 1.01× | 114 → 113 | 171 → 160 | 0 / 0 | 0 / 0 |
| `put-64m` | MiB/s | `995` [989–1,021] | `1,043` [1,022–1,050] | 1.05× | 255 → 245 | 303 → 326 | 0 / 0 | 0 / 0 |
| `get-1m` | MiB/s | `3,485` [3,440–3,520] | `3,513` [3,489–3,518] | 1.01× | 4.50 → 4.50 | 7.50 → 7.20 | 0 / 0 | 0 / 0 |
| `get-16m` | MiB/s | `3,600` [3,559–3,611] | `3,570` [3,552–3,623] | 0.99× | 35.5 → 35.8 | 42.7 → 43.2 | 0 / 0 | 0 / 0 |
| `range-64m` | MiB/s | `2,541` [2,525–2,579] | `2,721` [2,685–2,741] | 1.07× | 0.80 → 0.70 | 1.40 → 1.30 | 0 / 0 | 0 / 0 |
| `list-1k` | obj/s | `419,691` [401,699–420,345] | `450,544` [446,803–451,899] | 1.07× | 2.20 → 2.00 | 4.40 → 4.10 | 0 / 0 | 0 / 0 |
| `list-10k` | obj/s | `535,357` [531,471–536,578] | `592,795` [587,629–593,584] | **1.11×** | 18.2 → 16.4 | 31.0 → 29.2 | 0 / 0 | 0 / 0 |
| `mixed-64k` | obj/s | `1,854` [1,795–1,912] | `2,988` [2,953–3,027] | **1.61×** | — → — | — → — | 0 / 0 | 0 / 0 |

**1 node, 4 drives, EC 2+2** — 24 runs of 7s; power: AC, load 7.5–14.5

| Workload | Unit | Base: median [min–max] | New: median [min–max] | Ratio | p50 ms | p99 ms | Errors | `503` |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| `put-1m` | MiB/s | `190` [178–197] | `203` [187–207] | 1.07× | 81.7 → 75.9 | 154 → 143 | 0 / 0 | 0 / 0 |
| `put-64m` | MiB/s | `266` [262–279] | `553` [549–715] | **2.08×** | 960 → 462 | 1,074 → 583 | 0 / 0 | 0 / 0 |
| `get-64m` | MiB/s | `3,266` [3,249–3,269] | `3,260` [3,256–3,271] | 1.00× | 77.7 → 77.8 | 94.8 → 90.6 | 0 / 0 | 0 / 0 |
| `range-64m` | MiB/s | `2,433` [2,423–2,447] | `2,693` [2,692–2,695] | **1.11×** | 0.80 → 0.70 | 1.60 → 1.40 | 0 / 0 | 0 / 0 |

**3 nodes, EC 2+1** — 48 runs of 7s; power: AC, load 7.4–22.5

| Workload | Unit | Base: median [min–max] | New: median [min–max] | Ratio | p50 ms | p99 ms | Errors | `503` |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| `put-4k` | obj/s | `111` [93.8–113] | `112` [107–118] | 1.01× | 141 → 134 | 271 → 245 | 0 / 0 | 0 / 0 |
| `put-1m` | MiB/s | `102` [96.6–105] | `109` [107–112] | 1.06× | 153 → 144 | 248 → 242 | 0 / 0 | 0 / 0 |
| `put-64m` | MiB/s | `303` [290–311] | `791` [768–793] | **2.61×** | 822 → 321 | 940 → 444 | 0 / 0 | 0 / 0 |
| `get-4k` | obj/s | `11,814` [11,700–11,885] | `11,848` [11,827–11,915] | 1.00× | 1.30 → 1.30 | 3.30 → 3.40 | 0 / 0 | 0 / 0 |
| `stat-4k` | obj/s | `25,880` [25,486–25,885] | `25,419` [25,261–25,716] | 0.98× | 0.60 → 0.60 | 1.70 → 1.70 | 0 / 0 | 0 / 0 |
| `list-1k` | obj/s | `119,317` [118,002–119,980] | `123,622` [123,137–123,703] | 1.04× | 8.20 → 7.90 | 13.2 → 13.7 | 0 / 0 | 0 / 0 |
| `get-64m` | MiB/s | `1,887` [1,875–1,894] | `1,890` [1,860–1,899] | 1.00× | 135 → 137 | 153 → 156 | 0 / 0 | 0 / 0 |
| `range-64m` | MiB/s | `1,224` [1,214–1,231] | `1,247` [1,210–1,249] | 1.02× | 1.60 → 1.60 | 3.00 → 3.00 | 0 / 0 | 0 / 0 |

**3 nodes, replicated** — 12 runs of 7s; power: AC, load 5.4–8.3

| Workload | Unit | Base: median [min–max] | New: median [min–max] | Ratio | p50 ms | p99 ms | Errors | `503` |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| `put-4k` | obj/s | `106` [92.3–111] | `120` [112–123] | **1.13×** | 142 → 128 | 279 → 226 | 0 / 0 | 0 / 0 |
| `put-64m` | MiB/s | `227` [217–228] | `469` [464–483] | **2.07×** | 1,132 → 548 | 1,251 → 747 | 0 / 0 | 0 / 0 |

Slower than base by more than 3%: none.

#### Memory and Storage

Base → new, medians, RSS of the largest node. `warp` first uploads the objects a read workload needs. That memory stays resident, so the setup peak says what uploads cost, and only the measured phase says what the workload itself adds.

| Workload | Setup peak, MiB | Measured phase: start, MiB | Measured phase: peak, MiB | Storage amplification |
|---|---:|---:|---:|---:|
| 1 node, replicated: `stat-4k` | 15.8 → 16.4 | 15.8 → 16.4 | 15.9 → 16.5 | 1.18× → 1.18× |
| 1 node, replicated: `get-4k` | 15.9 → 16.4 | 15.9 → 16.4 | 16.0 → 16.5 | 1.18× → 1.18× |
| 1 node, replicated: `put-4k` | 11.0 → 11.4 | 13.3 → 14.0 | 50.0 → 69.8 | 1.30× → 1.31× |
| 1 node, replicated: `put-64k` | 10.9 → 11.4 | 20.3 → 21.3 | 56.9 → 75.5 | 1.02× → 1.02× |
| 1 node, replicated: `put-1m` | 10.9 → 11.3 | 66.6 → 59.5 | 112 → 113 | 1.00× → 1.00× |
| 1 node, replicated: `put-16m` | 125 → 88.9 | 135 → 146 | 176 → 169 | 1.00× → 1.00× |
| 1 node, replicated: `put-64m` | 78.1 → 82.6 | 96.6 → 85.4 | 129 → 104 | 1.00× → 1.00× |
| 1 node, replicated: `get-1m` | 83.9 → 86.0 | 85.5 → 89.8 | 93.5 → 90.1 | 1.07× → 1.07× |
| 1 node, replicated: `get-16m` | 149 → 147 | 150 → 152 | 156 → 162 | 1.00× → 1.00× |
| 1 node, replicated: `range-64m` | 215 → 163 | 215 → 164 | 216 → 165 | 1.00× → 1.00× |
| 1 node, replicated: `list-1k` | 19.0 → 20.1 | 20.0 → 20.7 | 21.0 → 21.8 | 1.73× → 1.72× |
| 1 node, replicated: `list-10k` | 67.1 → 75.3 | 71.2 → 78.2 | 123 → 134 | 2.24× → 2.24× |
| 1 node, replicated: `mixed-64k` | 22.8 → 22.4 | 24.1 → 22.7 | 31.9 → 34.0 | — |
| 1 node, 4 drives, EC 2+2: `put-1m` | 11.6 → 12.1 | 141 → 93.1 | 221 → 133 | 2.00× → 2.00× |
| 1 node, 4 drives, EC 2+2: `put-64m` | 142 → 165 | 142 → 173 | 156 → 204 | 2.00× → 2.00× |
| 1 node, 4 drives, EC 2+2: `get-64m` | 148 → 182 | 151 → 187 | 157 → 192 | 2.00× → 2.00× |
| 1 node, 4 drives, EC 2+2: `range-64m` | 249 → 197 | 202 → 193 | 206 → 196 | 2.00× → 2.00× |
| 3 nodes, EC 2+1: `put-4k` | 15.1 → 20.4 | 19.3 → 21.2 | 28.6 → 30.2 | 2.30× → 2.31× |
| 3 nodes, EC 2+1: `put-1m` | 56.7 → 44.3 | 66.5 → 56.6 | 90.3 → 71.2 | 1.50× → 1.50× |
| 3 nodes, EC 2+1: `put-64m` | 78.2 → 113 | 88.8 → 125 | 111 → 144 | 1.50× → 1.50× |
| 3 nodes, EC 2+1: `get-4k` | 26.1 → 26.7 | 26.1 → 26.9 | 26.7 → 27.4 | 2.31× → 2.32× |
| 3 nodes, EC 2+1: `stat-4k` | 25.7 → 25.9 | 25.7 → 26.0 | 25.8 → 26.4 | 2.31× → 2.31× |
| 3 nodes, EC 2+1: `list-1k` | 29.8 → 31.1 | 31.1 → 32.1 | 32.6 → 33.7 | 4.74× → 4.78× |
| 3 nodes, EC 2+1: `get-64m` | 98.6 → 124 | 101 → 171 | 106 → 187 | 1.50× → 1.50× |
| 3 nodes, EC 2+1: `range-64m` | 148 → 168 | 148 → 170 | 150 → 173 | 1.50× → 1.50× |
| 3 nodes, replicated: `put-4k` | 20.0 → 15.1 | 20.7 → 20.8 | 26.6 → 27.9 | 3.56× → 3.57× |
| 3 nodes, replicated: `put-64m` | 153 → 114 | 200 → 119 | 314 → 130 | 3.00× → 3.00× |

Memory over a long read — 3 nodes, EC 2+1, four clients upload 64 MiB objects and then read them for 38 s. Peak MiB of the largest node per phase, every run listed; power: AC; failed requests: 0

| Build | Round | upload | read 0-3 s | read 3-8 s | read 8-18 s | read 18-38 s |
|---|---:|---:|---:|---:|---:|---:|
| base | 1 | 91.7 | 110 | 110 | 111 | 91.1 |
| base | 2 | 88.7 | 106 | 108 | 108 | 91.8 |
| new | 1 | 127 | 175 | 175 | 176 | 135 |
| new | 2 | 129 | 184 | 185 | 186 | 141 |

#### Contention, Faults, and Kernels

CAS, open-loop read, and listing — 8 runs; power: AC, load 3.4–6.9

| Target | Test | Base | New | Ratio | Notes |
|---|---|---:|---:|---:|---|
| 1 node | `If-None-Match` commits/s | 51.6 | 63.2 | 1.22× | linearizable, `503`: 0 |
| 1 node | `If-Match` counter commits/s | 73.4 | 73.8 | 1.00× | lost updates: 0, errors: 0 |
| 1 node | Open-loop GET p99, ms | 5.36 | 5.44 | 0.99× | achieved 1,515 / 1,515 rps, errors: 0 |
| 1 node | Full scan (2k keys), keys/s | 202,593 | 247,460 | 1.22× |  |
| 1 node | Narrow prefix p50, ms | 0.32 | 0.29 | 1.11× |  |
| 3 nodes, EC 2+1 | `If-None-Match` commits/s | 7.73 | 9.32 | 1.21× | linearizable, `503`: 0 |
| 3 nodes, EC 2+1 | `If-Match` counter commits/s | 18.9 | 22.5 | 1.19× | lost updates: 0, errors: 0 |
| 3 nodes, EC 2+1 | Open-loop GET p99, ms | 2.90 | 2.58 | 1.12× | achieved 1,515 / 1,515 rps, errors: 0 |
| 3 nodes, EC 2+1 | Full scan (2k keys), keys/s | 94,567 | 146,688 | 1.55× |  |
| 3 nodes, EC 2+1 | Narrow prefix p50, ms | 1.59 | 1.30 | 1.22× |  |

Fault injection — 20 runs, every run listed; power: AC

| Scenario | Round | Base | New |
|---|---:|---|---|
| Follower `SIGKILL`: degraded EC reads | 1 | 5,199 ops/s, p99 2.61 ms, 31200× `200`, 518× `503`, 0 corrupt, lost data: 0 | 5,414 ops/s, p99 2.33 ms, 32492× `200` (`503`: 0), 0 corrupt, lost data: 0 |
| Follower `SIGKILL`: degraded EC reads | 2 | 5,364 ops/s, p99 2.29 ms, 32188× `200`, 502× `503`, 0 corrupt, lost data: 0 | 5,333 ops/s, p99 2.35 ms, 32005× `200`, 990× `503`, 0 corrupt, lost data: 0 |
| Leader `SIGKILL`: writes to the groups it led | 1 | first commit after 673 ms, 25× `200`, 24× `503`, 0 lost, 0 stale | first commit after 759 ms, 25× `200`, 28× `503`, 0 lost, 0 stale |
| Leader `SIGKILL`: writes to the groups it led | 2 | first commit after 776 ms, 25× `200`, 28× `503`, 0 lost, 0 stale | first commit after 585 ms, 25× `200`, 21× `503`, 0 lost, 0 stale |
| Membership `3 → 4 → 3` under load | 1 | 258 ops/s, 1410× `200` (`503`: 0), 0 lost | 238 ops/s, 1306× `200` (`503`: 0), 0 lost |
| Membership `3 → 4 → 3` under load | 2 | 260 ops/s, 1422× `200` (`503`: 0), 0 lost | 241 ops/s, 1322× `200` (`503`: 0), 0 lost |
| Churn, then GC | 1 | 45.36 → 5.98 MiB (−86.8%, 336 blobs) after 4.0 s; 9.73 MiB at 3.5 s | 45.37 → 6.0 MiB (−86.8%, 336 blobs) after 6.1 s; 52.28 MiB at 3.5 s |
| Churn, then GC | 2 | 45.36 → 5.98 MiB (−86.8%, 336 blobs) after 4.0 s; 11.61 MiB at 3.5 s | 45.37 → 6.0 MiB (−86.8%, 336 blobs) after 6.6 s; 43.9 MiB at 3.5 s |
| JBOD `2+2`, one drive lost: reads | 1 | 6,873 ops/s, p99 1.99 ms, 41245× `200` (`503`: 0), 0 corrupt, lost data: 0 | 6,885 ops/s, p99 2.04 ms, 41317× `200` (`503`: 0), 0 corrupt, lost data: 0 |
| JBOD `2+2`, one drive lost: reads | 2 | 6,926 ops/s, p99 1.98 ms, 41560× `200` (`503`: 0), 0 corrupt, lost data: 0 | 6,951 ops/s, p99 2.00 ms, 41715× `200` (`503`: 0), 0 corrupt, lost data: 0 |

Kernels (`blood bench`) — power: AC

| Kernel | Base, µs | New, µs | Base / new |
|---|---:|---:|---:|
| `bench_crc32c_1m` | 205 | 206 | 0.99× |
| `bench_crc64nvme_1m` | 568 | 567 | 1.00× |
| `bench_md5_1m` | 1,601 | 1,609 | 1.00× |
| `bench_rs_decode_degraded_2_1_1m` | 1,155 | 778 | 1.49× |
| `bench_rs_decode_degraded_4_2_1m` | 1,734 | 814 | 2.13× |
| `bench_rs_decode_healthy_2_1_1m` | 502 | 503 | 1.00× |
| `bench_rs_encode_2_1_1m` | 3,138 | 2,867 | 1.09× |
| `bench_rs_encode_2_1_64k` | 197 | 180 | 1.10× |
| `bench_rs_encode_4_2_1m` | 3,887 | 2,895 | 1.34× |
| `bench_rs_encode_storage_2_1_1m` | 2,689 | 2,377 | 1.13× |
| `bench_rs_encode_stripe_2_1_1m` | — | 778 | new only |
| `bench_sha256_1m` | 484 | 484 | 1.00× |

<!-- END GENERATED -->

## Open Performance Items

- **Balanced 3-node EC shard rotation**: Versioned manifest codec, rolling-upgrade gate, and background repair.
- **Small-object read hot path**: Eliminate worker → reactor → worker bounce on `stat-4k`/`get-4k` without holding workers; `Date` header caching; `PackIndex` sharding.
- **3N EC `get-64m` RSS**: Bounded but elevated during sustained reads; root cause still open.
