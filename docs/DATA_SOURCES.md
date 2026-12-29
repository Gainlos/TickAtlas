# 免费真实 L2/L3 行情数据源复刻指南 (Free Data Sources Guide)

本仓库**不包含任何原始行情数据文件**（`data/` 与 `bridge/cache/` 已在 `.gitignore` 中忽略）。任何部署 TickAtlas 的开发者或量化研究员，都可以通过以下 **3 类完全免费、交易所原始级别的真实 L3 数据源**在几分钟内完整复刻全部功能。

---

## 数据源总览

| 市场 / 品种 | 数据来源 | 级别与特点 | 获取方式 |
| :--- | :--- | :--- | :--- |
| **美股 NASDAQ 股票** (`AAPL/AMZN/MSFT/INTC/GOOG`) | 官方 LOBSTER TotalView-ITCH 样本 | **真实 L3 FIFO + 冰山隐藏单 (Type 5)**，合计 >210 万笔 | **零配置自动拉取**（启动后点击顶部按钮） |
| **CME 期货** (`ES` 标普500 / `GC` COMEX 黄金) | Hugging Face `ticksstart` Databento MBO 样本 | **真实 L3 MBO**，原生跳动 (`$0.25` / `$0.10`)，单日 820万–1,940万行 | **零配置自动拉取**（点击顶部 `ES期货` / `GC黄金`） |
| **中国 A 股深交所全市场** (`20170103`–`20210208`) | Hugging Face `ml-resources` 免费研究归档 | **真实深交所逐笔委托 + 逐笔成交双表 Parquet**，单日 ~1.1 亿行全市场 | 免费申请 HF 权限后，一条命令下载到 `data/ashare/` |
| **自有/商业数据** | Wind / 聚宽 / 米筐 / 通联 / 掘金 / Databento | 深/沪双表 CSV/Parquet、十档 MBP 快照、通用 Databento MBO | 通过「导入 CSV / 目录」或 Python SDK 直接加载 |

---

## 一、美股 NASDAQ TotalView-ITCH 真实 L3（免登录，自动拉取）

- **来源**：LOBSTER 官方公开样本（`2012-06-21`，10 档 `message_10.csv` + `orderbook_10.csv`，由 `lobsterdata.com` 与 Hugging Face 镜像提供）。
- **复刻方法**：无需任何手动下载。运行 `npm run dev` 打开 `http://127.0.0.1:5186`：
  - 启动默认自动拉取并重建 `AAPL`（404,821 笔真实 L3 事件）。
  - 顶部一键切换 `AAPL` / `AMZN` / `MSFT` / `INTC` / `GOOG`。
  - 数据自动缓存在 `bridge/cache/lobster/`，并生成 SHA-256 指纹 `mmap` 缓存（二次加载 < 30 ms）。

---

## 二、CME Globex 期货真实 L3 MBO（免登录，自动拉取）

- **来源**：Hugging Face 公开 Databento MBO Parquet 样本（无需注册或 Token）：
  - **ES (E-mini S&P 500 期货，`$0.25` 原生跳)**：`https://huggingface.co/datasets/ticksstart/cme-es-futures-order-book-mbo-tick-data-1-day`（`es-mbo-2026-11-09.parquet`，286 MB）
  - **GC (COMEX 黄金期货，`$0.10` 原生跳)**：`https://huggingface.co/datasets/ticksstart/cme-gold-gc-futures-order-book-mbo-tick-data-1-day`（`gc-mbo-2026-11-09.parquet`，156 MB）
- **复刻方法**：
  - 点击顶部 **`ES期货`** 或 **`GC黄金`**，Bridge 自动下载至 `bridge/cache/cme/`，并使用原生 Rust `ta_normalize_cme_mbo` 完整回放切片前盘口（保留真实 FIFO 排队序），支持按美盘 RTH 时段切片切换（`08:30–09:30` / `09:30–10:30` / `10:30–12:00` / `12:00–14:30` / `14:30–16:00 NY`）。
- **通用 Databento 兼容**：如你有任意 Databento 导出的 `GLBX.MDP3`（如 `ZN`、`CL`、`NQ`）或 `XNAS.ITCH`（如 `SPY`、`NVDA`）MBO `.parquet` / `.csv`，直接通过 **「导入 CSV / 目录」** 选择 `CME / Databento MBO`（或自动探测）即可加载。

---

## 三、中国 A 股深交所真实 L3 双表 Parquet（免费申请，一键脚本复刻）

- **来源**：Hugging Face 免费开源数据集（覆盖 `2017-01-03` 至 `2021-02-08` 共 1,000 个交易日，Wind 格式全市场双表 Parquet）：
  - 主仓库：`https://huggingface.co/datasets/ml-resources/china-a-share-l2-level2-limit-order-book-tick-data`
  - 镜像仓库：`https://huggingface.co/datasets/venvoo/china-a-share-l2-level2-limit-order-book-tick-data`

### 第 1 步：免费申请访问权限并创建只读 Token
1. 登录 Hugging Face 账号，打开上方主仓库页面并点击 **Agree / Request Access**（面向研究免费开放）。
2. 在 Hugging Face `Settings -> Access Tokens` 创建一个 **Read** 权限的 Token。
3. **安全提示**：仅通过终端临时环境变量 `HF_TOKEN` 传入，**切勿将 Token 写入任何项目文件或提交到 Git**。

### 第 2 步：下载任意交易日到 `data/ashare/<YYYYMMDD>/`
无需额外安装依赖，直接使用项目根目录的 Python 环境即可（支持断点检查，以 `20210208` 为例，双表合计约 1.0 GB，包含全深市 2,000+ 只股票）：

```bash
HF_TOKEN="hf_替换为你的只读Token" python3 - <<'PY'
import os
import urllib.parse
import urllib.request
from pathlib import Path

repo = "ml-resources/china-a-share-l2-level2-limit-order-book-tick-data"
days = ["20210208"]  # 可追加多个交易日，例如 ["20210205", "20210208"]
token = os.environ["HF_TOKEN"]

for day in days:
    out_dir = Path("data/ashare") / day
    out_dir.mkdir(parents=True, exist_ok=True)
    for fname in ("逐笔委托.parquet", "逐笔成交.parquet"):
        dst = out_dir / fname
        if dst.exists() and dst.stat().st_size > 1_000_000:
            print(f"[skip] {dst} already exists ({dst.stat().st_size / 1e6:.1f} MB)")
            continue
        url = f"https://huggingface.co/datasets/{repo}/resolve/main/{day}/{urllib.parse.quote(fname)}"
        req = urllib.request.Request(url, headers={"Authorization": f"Bearer {token}", "User-Agent": "TickAtlas"})
        tmp = dst.with_suffix(".parquet.part")
        print(f"[downloading] {day}/{fname} ...")
        with urllib.request.urlopen(req, timeout=120) as resp, tmp.open("wb") as f:
            total = int(resp.headers.get("Content-Length") or 0)
            done = 0
            while chunk := resp.read(1024 * 1024):
                f.write(chunk)
                done += len(chunk)
        tmp.replace(dst)
        print(f"[done] {dst} ({done / 1e6:.1f} MB / {total / 1e6:.1f} MB)")
PY
```

### 第 3 步：在 TickAtlas 中加载任意深交所个股
1. 打开 `http://127.0.0.1:5186`，点击顶部 **「导入 CSV / 目录」**。
2. 在 **「股票代码过滤」** 输入任意深交所个股代码（支持 `000725.SZ` 或裸 6 位 `000725`；若留空则自动挑选当日最活跃个股）。
3. 在下方 **「方式二：本地目录扫描」** 保持默认路径 `data/ashare`，点击 **「扫描目录」**，自动识别并配对 `20210208/逐笔委托 + 逐笔成交`。
4. 点击 **「加载双表」**（首次 DuckDB 全表扫描 + Rust L3 重建约 5 秒，随后自动写入 `mmap` 缓存，二次打开仅需 ~20 ms）。

### A 股数据集说明与推荐体验标的
- **深市 vs 沪市说明**：该公开归档时间范围为 `2017-01` 至 `2021-02`。由于上交所逐笔委托数据自 `2021-04` 起才正式全面发布，本归档中的 `逐笔委托.parquet` 仅含**深交所**标的（`00xxxx.SZ` / `30xxxx.SZ`），上交所标的仅含逐笔成交；若你持有 2021-04 之后的自有沪市双表（`BizIndex`），TickAtlas 同样原生支持。
- **交易所协议细节已内置**：TickAtlas 已针对该套 Wind/SZSE Parquet 自动处理 `ex_order_id`（优先于全零 `order_id`）、本方最优 `'U'` 占位价对齐，以及创业板（`300`/`301`）与科创板（`688`）官方 **±2% 价格笼子暂存队列**，连续竞价时段 `09:30:00–14:57:00 CST` 实测持续交叉盘口为 `0`。
- **推荐体验标的（以 `20210208` 为例）**：
  - `000725.SZ`（京东方A · 主板 10% · 56.7 万笔，超厚百万股级十档盘口墙，典型低价大盘股 Maker vs Taker 排队对照）
  - `300059.SZ`（东方财富 · 创业板 20% + ±2% 价格笼子 · 57.8 万笔，高流动性趋势突破与 OFI 预测验证）
  - `002594.SZ`（比亚迪）、`002475.SZ`（立讯精密）、`000100.SZ`（TCL科技）、`300274.SZ`（阳光电源）

---

## 四、使用自有券商 / 交易所导出数据

如果你已有本地行情文件（CSV 或 Parquet），放到任意目录并通过 **「导入 CSV / 目录」** 或 Python SDK (`client.load_dual_csv(...)`) 加载即可。TickAtlas 自动识别 Wind / 聚宽 / 米筐 / 通联 / 交易所原始字段别名与价格缩放（元 vs 定点整数 `×10000`）：

- **A 股逐笔委托表核心列**：`证券代码/wind_code/SecurityID`、`时间/time/TransactTime`、`委托序号/ex_order_id/ApplSeqNum/OrderIndex`、`价格/price`、`数量/volume/OrderQty`、`方向/order_code/Side`、`委托类型/order_type/OrdType`
- **A 股逐笔成交表核心列**：`证券代码/wind_code/SecurityID`、`时间/time/TransactTime`、`成交序号/trade_id/ApplSeqNum/BizIndex`、`叫买序号/bid_order_id/BidApplSeqNum`、`叫卖序号/ask_order_id/OfferApplSeqNum`、`价格/price/LastPx`、`数量/volume/LastQty`、`买卖标志/bs_flag/TradeBSFlag`、`成交类别/trade_code/ExecType`（深交所撤单标识 `'4'` / `'C'`）
- **L2 十档快照（MBP）**：支持 `bid_px1..10`, `bid_vol1..10`, `ask_px1..10`, `ask_vol1..10` 及成交量/成交额列，自动在界面标识为 L2 快照模式。
