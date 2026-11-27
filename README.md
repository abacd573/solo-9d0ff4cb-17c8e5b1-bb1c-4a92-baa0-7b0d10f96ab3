# 单节点 CPU 准入演练(初始化额外额度 + 在线校准)

批处理 Pod 启动解压模型时, 除了**常驻额度**还要申领一份**初始化额外额度**;
初始化完成后归还额外额度, 其他 Pod 当即可以申领。FastAPI 单节点演练,
SQLite 记账, CPU 一律按**毫核(millicore)**计。

v1.1 新增**节点余量在线校准**: 接回旧数据卷 / 怀疑 `node.allocated_millicores`
计数器与 Pod 实占漂移时, 按现有 Pod 的常驻额度和仍持有的初始化额度重算并写回。

## 启动

```bash
docker compose up --build
# 打开 http://localhost:8000/docs 操作全部接口
```

节点总额由 `NODE_TOTAL_MILLICORES`(默认 4000)在首次建库时写入;
节点无占用时可用 `PUT /node` 调整, `POST /admin/reset` 清空重跑演练。
`CALIBRATION_SCAN_DELAY_MS`(compose 默认 50ms)设置校准逐 Pod 扫描停顿,
方便在 `/docs` 观察"待核/扫描中", 设 0 为最快。

本地无 Docker 时:

```bash
pip install -r requirements.txt
uvicorn app.main:app            # 然后打开 http://localhost:8000/docs
```

## 在线校准怎么用(在 /docs 发起并查询)

1. 打开 `POST /node/calibrate`, **Try it out**:
   - 默认空 body `{}` = 同步扫完, 响应直接给出校准后的节点状态;
   - 想观察"待核/扫描中"窗口: 传
     `{"background": true, "scan_delay_ms": 300}`(立即返回 **202**),
     然后反复调用 `GET /node` 或 `GET /node/calibration` 看进度。
2. `GET /node` 里关注:
   - `calibration_status`: `pending_verification`(**待核**) / `verified`(已校准);
   - `calibrating` / `calibration.active`: 本进程是否真有扫描在跑;
   - `calibration.phase`: `scanning` / `failed` / `interrupted` / `verified` / `idle`;
   - `calibration.scanned_pods` / `total_pods` / `error` / `can_retry`;
   - `remaining_millicores` 仍是计数器原始值(待核时可能不准),
     `verified_remaining_millicores` 在待核时为 `null`, 校准后才是可信余量。
3. 校准成功后才按校准余量接单; 出错或强杀/重启后状态仍是
   `pending_verification` 且 `can_retry=true`, 再次 `POST /node/calibrate` 即可重试。

兼容路径别名: `POST /admin/calibrate`、`POST /node/calibration`、
`POST /node/recalibrate`、`POST /admin/recalibrate`、`POST /calibrate`、
`POST /nodes/1/calibrate`; 状态查询另有 `GET /node/calibration`、`GET /admin/calibration`。

## 接口

| 方法/路径 | 语义 |
|---|---|
| `POST /node/calibrate` | **在线校准**: 先把节点置为待核并落库, 逐 Pod 扫描后用一条 SUM 权威重算并写回; 支持 `background` / `scan_delay_ms` / `fail_after_pods`(故障注入) |
| `GET /node` / `GET /node/calibration` | 节点总额/已分配/余量 + 校准状态、扫描进度、错误、可否重试 |
| `POST /pods` | 首次启动准入: 常驻+额外**两份都拿到才接单**(原子), 返回第 1 轮 `round_token`; **待核期间 409** |
| `POST /pods/{id}/init/complete` | 初始化完成通知: 令牌匹配且**当前轮首次完成才归还**额外额度; 重复通知幂等 no-op; 旧令牌 409; **待核/扫描中仍允许** |
| `POST /pods/{id}/reinit` | 运行中重做初始化: **只重新申领额外额度**, 领不到就继续 RUNNING; 申领成功则轮次+1、发新令牌; 待核期间新增申领 409(已在初始化中的幂等查询不增占用, 仍放行) |
| `GET /pods/{id}` / `GET /pods` | 查询 Pod 阶段(INITIALIZING/RUNNING)和节点余量 |
| `DELETE /pods/{id}` | 删除 Pod, 释放其全部占用; **待核/扫描中仍允许** |
| `PUT /node` | 配置节点总额(无占用且**非待核**时) |
| `POST /admin/reset` | 清空重跑(**待核期间 409**) |

## 校准的关键正确性

- **先标待核再扫描, 状态持久化**: 校准一开始就在 node 行提交
  `calibration_status=pending_verification`。进程被 `kill -9` / 重启后,
  易失的内存扫描标记消失, 但库里仍是待核; 启动时若没有错误记录会补一条
  `calibration_interrupted_by_restart ...`, 节点继续拒绝新增占用, 可重试。
- **待核门禁**: 新增占用(`POST /pods`、会增加额外额度的 `reinit`)、
  `PUT /node`、`/admin/reset` 统一 `409 node_pending_verification`。
- **扫描中可归还/删除且账实一致**: 扫描逐 Pod 进行, `sleep` 在全局锁外,
  所以归还和删除能真正并发提交。最终写回前, 在**同一把锁、同一个事务**里执行
  `SUM(resident + CASE extra_held WHEN 1 THEN extra ELSE 0 END)` 并翻转
  `verified`, 因此写回值严格等于写回生效瞬间已提交的 Pod 实占;
  写回之后提交的归还/删除再在这个正确基线之上做原子加减法。
- **超总额照实入账**: 实占可以大于 `total`, 此时 `allocated > total`、
  `remaining` 为负; 不驱逐、不删除任何 Pod。校准为 verified 后新申领仍被
  条件 UPDATE 挡住(`insufficient_node_cpu`), 删除 Pod 即按真实值下降。
- **旧数据卷自动迁移**: 老库 node 表没有校准列时, 启动按需
  `ALTER TABLE ... ADD COLUMN` 补齐, 已有数据和漂移计数器原样保留;
  是否校准仍由值班员显式发起(“开始校准时才标待核”)。
- **日常路径不遍历 Pod**: 申领/归还/删除仍是 node 单行原子条件 UPDATE, O(1);
  只有管理员显式触发的校准会扫描/聚合 Pod。

## 测试

```bash
python3 tests/smoke_test.py                  # 原有 29 项并发/令牌/幂等断言
python3 tests/calibration_test.py [base] --db /path/to/admission.db
                                             # 校准专项 39 项(漂移/门禁/扫描中
                                             # 归还删除/故障重试/超总额/后台模式)
python3 tests/restart_retry_check.py         # 自拉 uvicorn, kill -9 后同卷重启,
                                             # 验证"仍待核 -> 可重试 -> 成功" 10 项
```

`calibration_test.py` 不传 `--db` 时跳过需要直接改 SQLite 的漂移/超总额用例。

## 实测结果(本环境, 2026-11-26 起, 最终复核 2026-11-27)

本沙箱**没有 Docker / Compose / 任何容器运行时, 也无用户命名空间**
(`/var/run/docker.sock` 不存在, `CapEff=0`, `unshare -Ur` 被拒),
因此无法在这里真正执行 `docker compose up`。已做的等价验证:

- 用 `python3 -m venv` 等价方式不可用(镜像源裁剪了 ensurepip/无 root),
  改用 `get-pip.py --target=/tmp/pylibs` 安装
  `requirements.txt` 中锁定的 fastapi 0.115.6 / uvicorn 0.34.0,
  并另用全新 target 复验 `pip install -r requirements.txt` 可干净安装;
  以与镜像 `CMD` 相同的 `uvicorn app.main:app` 启动实测。
- `tests/smoke_test.py`:**29/29 通过**(无回归)。
- `tests/calibration_test.py ... --db <db>`:**39/39 通过**, 包含:
  计数器偏高 9999 / 偏低 100 的漂移均被修正为 Pod 实占 2500/1000;
  待核时 POST /pods、PUT /node、reset、新增型 reinit 全部 409;
  扫描中完成初始化归还 + 删除 Pod, 写回值精确等于操作后的 Pod SUM(2700);
  故障注入后 500 且持续待核、门禁仍在、归还/删除仍可提交、重试成功;
  超总额时 allocated=3000、remaining=-1000、两个 Pod 保留、新申领 409;
  `background=true` 返回 202 并可轮询到 verified。
- `tests/restart_retry_check.py`:**10/10 通过**; 另手工复现:
  5 Pod、3000ms/Pod 慢扫描, 看到 `scanned_pods=1` 后 `kill -9` 真正的
  uvicorn 进程(退出码 137), 库里保持 `pending_verification`、allocated
  仍是漂移值 7777; 同库重启后显示 `phase=interrupted` + 重启中断说明、
  `can_retry=true`, 三类操作仍 409, 重试校准写回真实值 2000 后恢复 201 接单。
- 额外压力自检: 8 轮 ×24 Pod、12 线程随机“归还/删除”交织慢校准,
  校准结束后计数器与直连 SQLite 的 Pod SUM **逐轮一致**;
  6 路并发重复校准恰好 1 个 200、5 个 `409 calibration_in_progress`。
- 旧 schema 数据卷: 按基线建无校准列的 node 表并写入漂移 4321/3 Pod 实占 3500,
  新代码启动自动补列, `POST /node/calibrate` 写回 3500、余量 500,
  之后按 500m 精确接单。
- `/docs` 与 `/openapi.json` 均 200, 校准入口和无重复 operationId 已核对;
  `docker-compose.yml` 通过 PyYAML 解析, compose 里的 healthcheck
  urllib 命令等价执行成功。

## 未完成项 / 限制

- **Docker Compose 未在本环境实际 `up`**(无容器运行时/特权);
  Dockerfile/compose 按标准写法交付, 依赖层已用等价 pip/uvicorn 验证。
  评测/值班环境如有 Docker, 直接 `docker compose up --build` 即可,
  然后在 http://localhost:8000/docs 点 `POST /node/calibrate`。
- 单节点单进程演练: 记账用单连接 + 可重入锁, compose 也只起 1 个 uvicorn
  worker; 未做多副本/多节点扩展(多 worker 时内存校准互斥标记不共享,
  需改用 DB 行锁/选主)。
- 校准的“逐 Pod 扫描”目前核对的是 SQLite 中 Pod 的额度列; 真实节点可在该
  循环里接 kubelet/CRI/cgroup 做实读, 最终仍以锁内 SUM/对账写回为准。
  `scan_delay_ms` 是演练观测窗口用的参数, 生产可置 0。
- 无认证鉴权, `/admin/reset`、`/node/calibrate` 等管理接口裸奔, 仅限本地演练。
- 轮次令牌为不透明随机串, 未做过期时间; Pod 崩溃不自动回收(需显式 DELETE)。
