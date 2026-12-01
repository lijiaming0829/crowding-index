# -*- coding: utf-8 -*-
"""
拥挤度指数 · 付鹏「小红书指数」思路的工程化复刻
每日数据采集 + 指数计算

原理（付鹏原始观点）：
  当小红书上的泛生活博主开始集体讨论/种草某类资产，说明最后一批增量资金已入场，
  该资产的拥挤度见顶，随后大概率回调。本质是"擦鞋童理论"+ 拥挤交易。
  原始方法依赖站内爬虫，无公开样本与回测；本脚本用可验证的公开信号复刻其内核。

四因子：
  PEN 渗透度     — 该资产在中文互联网的讨论存量（Bing 全网计数，弱信号）
  ACC 爆发度     — 近 3 天资讯占近 50 条的比例（东财资讯真实发布时间）
  NAR 叙事一致性 — 标题中狂热词命中率（"暴涨/闭眼买/上车"占比越高越危险）
  CRW 价格拥挤度 — 距 180 日高点距离 + 量能放大 + 波动率
"""
import json
import math
import os
import re
import sys
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import requests

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

BASE = os.path.dirname(os.path.abspath(__file__))
DATA_FILE = os.path.join(BASE, "site", "data.json")
HIST_FILE = os.path.join(BASE, "site", "history.json")
CST = timezone(timedelta(hours=8))

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
HEAD = {"User-Agent": UA, "Accept-Language": "zh-CN,zh;q=0.9"}

# ---------------------------------------------------------------------------
# 资产池：id, 名称, 分类, 数据源, 资讯关键词
# ---------------------------------------------------------------------------
ASSETS = [
    # 美股
    dict(id="ndx", pen_kw="纳指",  name="纳斯达克100", cat="美股", src=("em", "100.NDX"),   kw="纳斯达克",   kw2="纳指"),
    dict(id="spx", pen_kw="标普500",  name="标普500",     cat="美股", src=("em", "100.SPX"),   kw="标普500",    kw2="美股"),
    dict(id="dji", pen_kw="道琼斯",  name="道琼斯",      cat="美股", src=("em", "100.DJIA"),  kw="道琼斯",     kw2="美股"),
    dict(id="nvda", pen_kw="英伟达", name="英伟达",      cat="美股", src=("em", "105.NVDA"),  kw="英伟达",     kw2="芯片股"),
    dict(id="tsla", pen_kw="特斯拉", name="特斯拉",      cat="美股", src=("em", "105.TSLA"),  kw="特斯拉",     kw2="马斯克"),
    dict(id="aapl", pen_kw="苹果", name="苹果",        cat="美股", src=("em", "105.AAPL"),  kw="苹果公司",   kw2="库克"),
    # 贵金属
    dict(id="xau", pen_kw="黄金",  name="伦敦金",      cat="贵金属", src=("sina", "hf_XAU"), kw="黄金",       kw2="金价"),
    dict(id="gc", pen_kw="黄金",   name="COMEX黄金",   cat="贵金属", src=("em", "101.GC00Y"), kw="黄金期货",  kw2="黄金"),
    dict(id="xag", pen_kw="白银",  name="伦敦银",      cat="贵金属", src=("sina", "hf_XAG"), kw="白银",       kw2="银价"),
    dict(id="xaut", pen_kw="黄金", name="黄金代币XAUT", cat="贵金属", src=("gate", "XAUT_USDT"), kw="黄金",   kw2="金价"),
    # 加密货币
    dict(id="btc", pen_kw="比特币",  name="比特币",      cat="加密货币", src=("gate", "BTC_USDT"), kw="比特币",  kw2="加密货币"),
    dict(id="eth", pen_kw="以太坊",  name="以太坊",      cat="加密货币", src=("gate", "ETH_USDT"), kw="以太坊",  kw2="加密货币"),
    dict(id="sol", pen_kw="Solana",  name="Solana",      cat="加密货币", src=("gate", "SOL_USDT"), kw="Solana",  kw2="加密货币"),
    # 宏观背景
    dict(id="cl", pen_kw="原油",   name="WTI原油",     cat="宏观",  src=("sina", "hf_CL"),   kw="原油",       kw2="油价"),
    dict(id="dxy", pen_kw="美元指数",  name="美元指数",    cat="宏观",  src=("em", "100.UDI"),   kw="美元指数",   kw2="美元"),
]

HOT_WORDS = ["暴涨", "狂飙", "新高", "创新高", "闭眼", "上车", "赚翻", "翻倍", "疯抢",
             "抢购", "爆买", "普通人", "小白", "入门", "必买", "风口", "牛市", "暴富",
             "冲", "抄底", "财富自由", "躺赚", "满仓"]


def http_get(url, params=None, timeout=15, retries=2):
    last = None
    for i in range(retries + 1):
        try:
            r = requests.get(url, params=params, headers=HEAD, timeout=timeout)
            if r.status_code == 200:
                return r
            last = f"HTTP {r.status_code}"
        except Exception as e:
            last = f"{type(e).__name__}: {e}"
        time.sleep(1.0 + i)
    print(f"  [warn] {url.split('?')[0]} -> {last}")
    return None


# ---------------------------------------------------------------------------
# 行情
# ---------------------------------------------------------------------------
def quote_eastmoney(secid):
    r = http_get("https://push2.eastmoney.com/api/qt/stock/get",
                 {"secid": secid, "fields": "f43,f57,f58,f59,f60,f170,f169"})
    if not r:
        return None
    d = r.json().get("data")
    if not d:
        return None
    dec = d.get("f59")
    if dec is None:
        dec = 2
    return dict(price=d.get("f43", 0) / (10 ** dec), chg=d.get("f170", 0) / 100.0)


def quote_sina(code):
    # 新浪需要 Referer
    try:
        r = requests.get("https://hq.sinajs.cn/list=" + code,
                         headers={**HEAD, "Referer": "https://finance.sina.com.cn"}, timeout=12)
        raw = r.content.decode("gbk", errors="ignore")
        m = re.search(r'="([^"]*)"', raw)
        if not m or not m.group(1):
            return None
        f = m.group(1).split(",")
        if code.startswith("hf_"):
            cur, prev = float(f[0]), float(f[7])
            chg = (cur - prev) / prev * 100 if prev else 0.0
            return dict(price=cur, chg=chg)
        cur, chg = float(f[1]), float(f[2])
        return dict(price=cur, chg=chg)
    except Exception as e:
        print(f"  [warn] sina {code}: {e}")
        return None


def quote_gate(pair):
    r = http_get("https://api.gateio.ws/api/v4/spot/tickers", {"currency_pair": pair})
    if not r:
        return None
    try:
        d = r.json()[0]
        return dict(price=float(d["last"]), chg=float(d["change_percentage"]))
    except Exception:
        return None


def kline_eastmoney(secid, lmt=200):
    r = http_get("https://push2his.eastmoney.com/api/qt/stock/kline/get",
                 {"secid": secid, "fields1": "f1,f2,f3,f4,f5,f6",
                  "fields2": "f51,f52,f53,f54,f55,f56,f57,f58",
                  "klt": "101", "fqt": "1", "end": "20500101", "lmt": str(lmt)})
    if not r:
        return []
    try:
        kl = r.json()["data"]["klines"]
    except Exception:
        return []
    out = []
    for line in kl:
        p = line.split(",")
        out.append(dict(date=p[0], open=float(p[1]), close=float(p[2]),
                        high=float(p[3]), low=float(p[4]), vol=float(p[5])))
    return out


def kline_gate(pair, limit=200):
    r = http_get("https://api.gateio.ws/api/v4/spot/candlesticks",
                 {"currency_pair": pair, "interval": "1d", "limit": str(limit)})
    if not r:
        return []
    try:
        rows = r.json()
    except Exception:
        return []
    out = []
    for c in rows:
        ts = datetime.fromtimestamp(int(c[0]), CST).strftime("%Y-%m-%d")
        out.append(dict(date=ts, close=float(c[2]), high=float(c[3]),
                        low=float(c[4]), open=float(c[5]), vol=float(c[6])))
    return out


def kline_sina(code, days=200):
    """新浪外盘期货日K"""
    sym = code.replace("hf_", "")
    url = ("https://stock2.finance.sina.com.cn/futures/api/jsonp.php/var%20_"
           f"{sym}=/GlobalFuturesService.getGlobalFuturesDailyKLine?symbol={sym}")
    r = http_get(url, timeout=15)
    if not r:
        return []
    try:
        m = re.search(r"\((\[.*\])\)", r.text, re.S)
        rows = json.loads(m.group(1))
    except Exception:
        return []
    out = []
    for it in rows[-days:]:
        try:
            out.append(dict(date=it["date"][:10], open=float(it["open"]), high=float(it["high"]),
                            low=float(it["low"]), close=float(it["close"]),
                            vol=float(it.get("volume") or 0)))
        except Exception:
            continue
    return out


# ---------------------------------------------------------------------------
# 资讯热度（东财搜索，含真实发布时间）
# ---------------------------------------------------------------------------
def fetch_news(keyword, size=50):
    param = {"uid": "", "keyword": keyword, "type": ["cmsArticleWebOld"],
             "client": "web", "clientType": "web", "clientVersion": "curr",
             "param": {"cmsArticleWebOld": {"searchScope": "default", "sort": "time",
                                            "pageIndex": 1, "pageSize": size}}}
    url = ("https://search-api-web.eastmoney.com/search/jsonp?cb=cb&param="
           + urllib.parse.quote(json.dumps(param, ensure_ascii=False)))
    r = http_get(url, timeout=15)
    if not r:
        return []
    items = []
    for m in re.finditer(r'\\?"date\\?":\\?"([\d\-: ]+)\\?".{0,400}?\\?"title\\?":\\?"(.*?)\\?"', r.text):
        d, t = m.group(1), m.group(2)
        t = re.sub(r"<[^>]+>", "", t).replace("\\", "")
        items.append(dict(date=d, title=t))
    if not items:  # 兜底：分别抓
        dates = re.findall(r'"date":"([\d\-: ]+)"', r.text)
        titles = re.findall(r'"title":"(.*?)"', r.text)
        items = [dict(date=d, title=re.sub(r"<[^>]+>", "", t))
                 for d, t in zip(dates, titles)]
    return items[:size]


def fetch_bing_pen(name):
    """渗透度弱信号：全网含 '资产 小红书' 的页面量"""
    r = http_get("https://cn.bing.com/search",
                 {"q": f"{name} 小红书", "count": "10"}, timeout=15, retries=1)
    if not r:
        return None
    m = re.search(r'([\d,]+)\s*条结果', r.text)
    if m:
        try:
            return int(m.group(1).replace(",", ""))
        except Exception:
            return None
    return None


# ---------------------------------------------------------------------------
# 因子计算
# ---------------------------------------------------------------------------
def calc_factors(kl, news, pen_raw, today):
    f = {}
    # ACC 爆发度：用近 50 条资讯覆盖的时间跨度衡量讨论密度
    # 跨度越短 = 单位时间资讯越多 = 正在被集中讨论
    if news:
        ds = []
        for it in news:
            try:
                ds.append(datetime.strptime(it["date"][:10], "%Y-%m-%d").date())
            except Exception:
                pass
        if ds:
            span = max((today - min(ds)).days, 0)
            f["span"] = span
            f["acc_raw"] = max(0.0, min(1.0, 1 - math.log10(span + 1) / math.log10(180)))
            hit = sum(1 for it in news if any(w in it["title"] for w in HOT_WORDS))
            f["nar_raw"] = hit / len(news)
            f["news_n"] = len(news)
            f["news_3d"] = sum(1 for d in ds if (today - d).days <= 3)
            f["news_sample"] = [dict(t=it["title"][:60], d=it["date"][:10]) for it in news[:8]]
        else:
            f.update(acc_raw=0.0, nar_raw=0.0, news_n=0, news_3d=0, span=None, news_sample=[])
    else:
        f.update(acc_raw=0.0, nar_raw=0.0, news_n=0, news_3d=0, span=None, news_sample=[])

    # PEN 渗透度
    f["pen_raw"] = math.log10(pen_raw) if pen_raw else None

    # CRW 价格拥挤度
    if kl and len(kl) >= 25:
        closes = [x["close"] for x in kl]
        highs = [x["high"] for x in kl]
        vols = [x["vol"] for x in kl]
        price = closes[-1]
        hi = max(highs[-180:]) if len(highs) >= 180 else max(highs)
        dd = (price - hi) / hi if hi else 0.0            # <=0，越接近0越拥挤
        f["dd52"] = round(dd * 100, 2)
        v5 = sum(vols[-5:]) / 5 if len(vols) >= 5 else 0
        v20 = sum(vols[-20:]) / 20 if len(vols) >= 20 else (v5 or 1)
        vr = v5 / v20 if v20 else 1.0
        f["vol_ratio"] = round(vr, 2)
        rets = [(closes[i] / closes[i - 1] - 1) for i in range(-20, 0)] if len(closes) >= 21 else []
        if rets:
            mean = sum(rets) / len(rets)
            var = sum((x - mean) ** 2 for x in rets) / len(rets)
            f["vol20"] = round(math.sqrt(var) * math.sqrt(252) * 100, 1)
        else:
            f["vol20"] = 0.0
        # 归一化到 0-1（1=最拥挤）
        dd_score = max(0.0, min(1.0, 1 - abs(dd) / 0.5))
        vr_score = max(0.0, min(1.0, (vr - 0.5) / 1.5))
        vol_score = max(0.0, min(1.0, (f["vol20"] / 100) / 1.2))
        f["crw_raw"] = 0.55 * dd_score + 0.25 * vr_score + 0.20 * vol_score
        f["price"] = price
        f["chg20"] = round((price / closes[-21] - 1) * 100, 2) if len(closes) >= 21 else 0.0
    else:
        f["dd52"] = None
        f["vol_ratio"] = None
        f["vol20"] = None
        f["crw_raw"] = 0.0
        f["chg20"] = 0.0
    return f


def zscores(vals):
    clean = [v for v in vals if v is not None]
    if len(clean) < 3:
        return [0.0] * len(vals)
    mean = sum(clean) / len(clean)
    var = sum((v - mean) ** 2 for v in clean) / len(clean)
    sd = math.sqrt(var) if var > 0 else 1.0
    return [0.0 if v is None else (v - mean) / sd for v in vals]


def sigmoid(z):
    return 100.0 / (1.0 + math.exp(-max(-4.0, min(4.0, z))))


def level_of(score):
    if score >= 88:
        return "沸腾", "极度拥挤，付鹏信号最强"
    if score >= 74:
        return "过热", "大众已入场，警惕"
    if score >= 58:
        return "偏热", "讨论升温中"
    if score >= 42:
        return "温和", "尚在专业圈层"
    return "冷清", "无人问津，潜在机会"


# ---------------------------------------------------------------------------
# 主流程
# ---------------------------------------------------------------------------
def fetch_all_quotes():
    out = {}
    def work(a):
        s = a["src"]
        try:
            if s[0] == "em":
                q = quote_eastmoney(s[1])
            elif s[0] == "sina":
                q = quote_sina(s[1])
            else:
                q = quote_gate(s[1])
            out[a["id"]] = q
            print(f"  行情 {a['name']:<12} {q}")
        except Exception as e:
            out[a["id"]] = None
            print(f"  行情 {a['name']} 失败: {e}")
    with ThreadPoolExecutor(max_workers=6) as ex:
        list(ex.map(work, ASSETS))
    return out


def fetch_all_klines():
    out = {}
    def work(a):
        s = a["src"]
        try:
            if s[0] == "em":
                k = kline_eastmoney(s[1])
            elif s[0] == "gate":
                k = kline_gate(s[1])
            else:
                k = kline_sina(s[1])
            out[a["id"]] = k
            print(f"  K线  {a['name']:<12} {len(k)} 根")
        except Exception as e:
            out[a["id"]] = []
            print(f"  K线 {a['name']} 失败: {e}")
    with ThreadPoolExecutor(max_workers=5) as ex:
        list(ex.map(work, ASSETS))
    return out


def build_html(data, hist):
    """把数据内嵌进 HTML（线上静态资源需要 sharecode，页面内无法直接 fetch）"""
    tpl_path = os.path.join(BASE, "template.html")
    out_path = os.path.join(BASE, "site", "index.html")
    if not os.path.exists(tpl_path):
        print("  [warn] 缺少 template.html，跳过 HTML 生成")
        return
    with open(tpl_path, encoding="utf-8") as fp:
        tpl = fp.read()
    payload = json.dumps({"data": data, "hist": hist},
                         ensure_ascii=False, separators=(",", ":"))
    payload = payload.replace("</", "<\\/")
    new, n = re.subn(r'(<script id="payload" type="application/json">).*?(</script>)',
                     lambda m: m.group(1) + payload + m.group(2),
                     tpl, count=1, flags=re.S)
    if n == 0:
        print("  [warn] template.html 缺少 payload 占位，未生成 HTML")
        return
    with open(out_path, "w", encoding="utf-8") as fp:
        fp.write(new)
    print(f"  -> {out_path} ({len(new) // 1024} KB)")


def build_only():
    if not (os.path.exists(DATA_FILE) and os.path.exists(HIST_FILE)):
        print("缺少 data.json / history.json，无法构建")
        return
    with open(DATA_FILE, encoding="utf-8") as fp:
        data = json.load(fp)
    with open(HIST_FILE, encoding="utf-8") as fp:
        hist = json.load(fp)
    build_html(data, hist)
    print("=== 仅重建 HTML 完成 ===")


def main():
    now = datetime.now(CST)
    today = now.date()
    print(f"=== 采集开始 {now:%Y-%m-%d %H:%M} ===")

    quotes = fetch_all_quotes()
    klines = fetch_all_klines()

    print("--- 资讯热度 ---")
    news_map = {}
    for a in ASSETS:
        items = fetch_news(a["kw"])
        if len(items) < 5 and a.get("kw2"):
            items = fetch_news(a["kw2"])
        news_map[a["id"]] = items
        print(f"  资讯 {a['name']:<12} {len(items)} 条")
        time.sleep(0.35)

    print("--- 渗透度 ---")
    pen_map = {}
    for a in ASSETS:
        pen_map[a["id"]] = fetch_bing_pen(a.get("pen_kw") or a["name"])
        print(f"  渗透 {a['name']:<12} {pen_map[a['id']]}")
        time.sleep(1.2)

    rows = []
    for a in ASSETS:
        kl = klines.get(a["id"]) or []
        f = calc_factors(kl, news_map.get(a["id"], []), pen_map.get(a["id"]), today)
        q = quotes.get(a["id"]) or {}
        price = q.get("price") or f.get("price") or 0
        rows.append(dict(
            id=a["id"], name=a["name"], cat=a["cat"], price=price,
            chg=round(q.get("chg", 0.0), 2), factors=f,
            spark=[round(x["close"], 2) for x in kl[-60:]] if kl else [],
            pen=pen_map.get(a["id"]),
        ))

    z_pen = zscores([r["factors"]["pen_raw"] for r in rows])
    z_acc = zscores([r["factors"]["acc_raw"] for r in rows])
    z_nar = zscores([r["factors"]["nar_raw"] for r in rows])
    z_crw = zscores([r["factors"]["crw_raw"] for r in rows])

    # ---- 绝对水平打分（横截面 z 只用于相对排名，不能做总指数）----
    W = dict(pen=0.15, acc=0.30, nar=0.20, crw=0.35)
    pen_vals = [r["factors"]["pen_raw"] for r in rows if r["factors"]["pen_raw"] is not None]
    pen_fill = (sum(pen_vals) / len(pen_vals)) if pen_vals else 4.5
    for i, r in enumerate(rows):
        f = r["factors"]
        pen_raw = f.get("pen_raw")
        if pen_raw is None:
            pen_raw = pen_fill
            f["pen_est"] = True
        pen_abs = max(0.0, min(1.0, (pen_raw - 3.2) / 2.3))
        acc_abs = max(0.0, min(1.0, f["acc_raw"]))
        nar_abs = max(0.0, min(1.0, f["nar_raw"] * 3.5))
        crw_abs = max(0.0, min(1.0, f["crw_raw"]))
        raw = (W["pen"] * pen_abs + W["acc"] * acc_abs +
               W["nar"] * nar_abs + W["crw"] * crw_abs) * 100
        # 0-100 拉伸：40 分对应中枢，抬高区分度
        sc = round(sigmoid((raw - 40) / 11.0), 1)
        lv, tip = level_of(sc)
        r["score"] = sc
        r["raw"] = round(raw, 1)
        r["level"] = lv
        r["tip"] = tip
        r["f"] = dict(pen=round(pen_abs * 100, 1), acc=round(acc_abs * 100, 1),
                      nar=round(nar_abs * 100, 1), crw=round(crw_abs * 100, 1))
        r["rank_z"] = dict(pen=round(z_pen[i], 2), acc=round(z_acc[i], 2),
                           nar=round(z_nar[i], 2), crw=round(z_crw[i], 2))

    rows.sort(key=lambda x: -x["score"])
    for i, r in enumerate(rows):
        r["rank"] = i + 1
    market = round(sum(r["score"] for r in rows) / len(rows), 1)
    m_lv, m_tip = level_of(market)
    hot_n = sum(1 for r in rows if r["score"] >= 74)
    cold_n = sum(1 for r in rows if r["score"] < 42)

    data = dict(
        updated=now.strftime("%Y-%m-%d %H:%M"),
        date=today.isoformat(),
        index=dict(value=market, level=m_lv, tip=m_tip,
                   hot_n=hot_n, cold_n=cold_n, total=len(rows)),
        assets=rows,
        weights=W,
        sources=dict(
            quote="东方财富 / 新浪财经 / Gate.io",
            news="东方财富资讯搜索（真实发布时间，近 50 条）",
            pen="Bing 全网检索计数（非小红书站内数据，弱信号）",
        ),
    )

    # ---------------- 历史累积 ----------------
    hist = {"market": {"dates": [], "value": []}, "assets": {}}
    if os.path.exists(HIST_FILE):
        try:
            with open(HIST_FILE, encoding="utf-8") as fp:
                hist = json.load(fp)
        except Exception:
            pass
    hist.setdefault("market", {"dates": [], "value": []})
    hist.setdefault("assets", {})

    d = today.isoformat()
    if hist["market"]["dates"] and hist["market"]["dates"][-1] == d:
        hist["market"]["value"][-1] = market
    else:
        hist["market"]["dates"].append(d)
        hist["market"]["value"].append(market)

    for r in rows:
        a = hist["assets"].setdefault(r["id"], {"dates": [], "score": [], "price": []})
        if a["dates"] and a["dates"][-1] == d:
            a["score"][-1] = r["score"]
            a["price"][-1] = r["price"]
        else:
            a["dates"].append(d)
            a["score"].append(r["score"])
            a["price"].append(r["price"])
        # 首次运行：用 K 线回填价格序列
        if len(a["price"]) <= 1 and r["spark"]:
            kl = klines.get(r["id"]) or []
            hist_dates = [x["date"] for x in kl[-120:]]
            hist_prices = [round(x["close"], 2) for x in kl[-120:]]
            if hist_dates:
                a["price_hist"] = hist_prices
                a["price_hist_dates"] = hist_dates

    for k in list(hist["assets"].keys()):
        hist["assets"][k]["dates"] = hist["assets"][k]["dates"][-180:]
        hist["assets"][k]["score"] = hist["assets"][k]["score"][-180:]
        hist["assets"][k]["price"] = hist["assets"][k]["price"][-180:]
    hist["market"]["dates"] = hist["market"]["dates"][-180:]
    hist["market"]["value"] = hist["market"]["value"][-180:]

    with open(DATA_FILE, "w", encoding="utf-8") as fp:
        json.dump(data, fp, ensure_ascii=False, indent=1)
    with open(HIST_FILE, "w", encoding="utf-8") as fp:
        json.dump(hist, fp, ensure_ascii=False, indent=1)

    print(f"=== 完成 总指数 {market} ({m_lv}) 资产 {len(rows)} 个 ===")
    for r in rows[:5]:
        print(f"  {r['score']:>5} {r['level']} {r['name']}")
    print(f"  -> {DATA_FILE}")
    build_html(data, hist)


if __name__ == "__main__":
    if "--build-only" in sys.argv:
        build_only()
    else:
        main()
