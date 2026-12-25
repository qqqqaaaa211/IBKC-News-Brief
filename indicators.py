import csv, io, json, os, subprocess, sys
from urllib.parse import quote
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
today = datetime.now(KST).date()
start = today - timedelta(days=12)
KEY = os.environ.get("ECOS_API_KEY", "").strip()
ECOS = [("코스피", "802Y001", "0001000"), ("코스닥", "802Y001", "0089000"), ("원/달러 환율", "731Y003", "0000003")]
MKT = [("다우", "^DJI", ".DJI", "index"), ("S&P500", "^GSPC", ".INX", "index"), ("나스닥", "^IXIC", ".IXIC", "index"),
       ("필라델피아 반도체", "^SOX", ".SOX", "index"), ("브렌트유", "BZ=F", "LCOcv1", "energy"), ("WTI", "CL=F", "CLcv1", "energy")]
COLS = ["3년", "5년", "10년"]
KR = [("국고채", ["010200000", "010200001", "010210000"], 3)]
US = ("미국채", ["3 Yr", "5 Yr", "10 Yr"], 2)
SINGLE = [("CD 91일", "010502000", 2)]
TSY = ("https://home.treasury.gov/resource-center/data-chart-center/interest-rates/daily-treasury-rates.csv/%d/all"
       "?type=daily_treasury_yield_curve&field_tdr_date_value=%d&page&_format=csv")


def get(url, agent=None):
    r = subprocess.run(["curl", "-sS", "-f", "-m", "45"] + (["-A", agent] if agent else []) + [url], capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError("curl %d" % r.returncode)
    return r.stdout


def last2(rows):
    rows = sorted((d, float(v)) for d, v in rows if v not in ("", ".", None))
    if len(rows) < 2:
        raise RuntimeError("값이 2개 미만")
    (pd, pv), (d, v) = rows[-2], rows[-1]
    return {"date": d, "prev_date": pd, "close": v, "prev_close": pv}


def ecos(table, item):
    if not KEY:
        raise RuntimeError("ECOS_API_KEY 없음")
    d = json.loads(get("https://ecos.bok.or.kr/api/StatisticSearch/%s/json/kr/1/10/%s/D/%s/%s/%s"
                       % (KEY, table, start.strftime("%Y%m%d"), today.strftime("%Y%m%d"), item)))
    if "StatisticSearch" not in d:
        raise RuntimeError("ECOS 응답 오류 " + str((d.get("RESULT") or {}).get("CODE")))
    return last2((r["TIME"][:4] + "-" + r["TIME"][4:6] + "-" + r["TIME"][6:], r["DATA_VALUE"])
                 for r in d["StatisticSearch"]["row"])


def yahoo(sym):
    r = json.loads(get("https://query1.finance.yahoo.com/v8/finance/chart/%s?range=10d&interval=1d" % quote(sym),
                       "Mozilla/5.0"))["chart"]["result"][0]
    off = r["meta"]["gmtoffset"]
    return {datetime.fromtimestamp(t + off, timezone.utc).strftime("%Y-%m-%d"): c
            for t, c in zip(r["timestamp"], r["indicators"]["quote"][0]["close"]) if c is not None}


def naver(code, kind):
    path = "index/%s/price" % code if kind == "index" else "marketindex/energy/%s/prices" % code
    rows = json.loads(get("https://api.stock.naver.com/%s?page=1&pageSize=6" % path))
    return {r["localTradedAt"][:10]: float(r["closePrice"].replace(",", "")) for r in rows}


def market(sym, code, kind, upto):  # 두 출처의 종가가 같은 날짜·같은 값일 때만 쓴다
    y, n = yahoo(sym), naver(code, kind)
    days = sorted(d for d in n if not upto or d <= upto)
    if len(days) < 2:
        raise RuntimeError("네이버 값이 2개 미만")
    for d in days[-2:]:
        if d not in y:
            raise RuntimeError("야후에 %s 값 없음" % d)
        if round(y[d], 2) != round(n[d], 2):
            raise RuntimeError("야후·네이버 값 다름 (%s)" % d)
    return {"date": days[-1], "prev_date": days[-2], "close": n[days[-1]], "prev_close": n[days[-2]]}


def attempt(label, source, fn):
    try:
        x = fn()
        x.update(label=label, source=source)
        return x
    except Exception as e:  # 주소에 인증키가 들어 있으므로 오류 문구에 주소를 싣지 않는다
        return {"label": label, "source": source, "error": str(e) if isinstance(e, RuntimeError) else type(e).__name__}


def day(d):
    return "%d일" % int(d[8:])


out = []
for label, table, item in ECOS:
    out.append(attempt(label, "한국은행 ECOS", lambda: ecos(table, item)))
us_day = ""
for label, sym, code, kind in MKT:  # 원유는 미국 지수의 최근 거래일까지만 본다(진행 중인 당일 값 제외)
    x = attempt(label, "야후·네이버 증권", lambda: market(sym, code, kind, us_day if kind == "energy" else ""))
    if kind == "index" and "error" not in x:
        us_day = max(us_day, x["date"])
    out.append(x)
for x in out:
    if "error" in x:
        continue
    diff = x["close"] - x["prev_close"]
    x["pct"] = round(diff / x["prev_close"] * 100, 2)
    if x["label"] == "원/달러 환율":
        x.update(value="{:,.1f}원".format(x["close"]), change="{:.1f}원".format(abs(diff)), dir="up" if diff > 0 else "down")
    else:
        oil = "달러" if x["label"] in ("브렌트유", "WTI") else ""
        x.update(level="{:,.2f}".format(x["close"]) + oil, points="{:,.2f}".format(abs(diff)) + (oil or "포인트"))

def treasury():
    rows = []
    for y in sorted({start.year, today.year}):
        rows += [r for r in csv.DictReader(io.StringIO(get(TSY % (y, y)))) if r.get("Date")]
    return [last2((r["Date"][6:] + "-" + r["Date"][:2] + "-" + r["Date"][3:5], r.get(c)) for r in rows) for c in US[1]]


def cell(x, nd):
    bp = round((x["close"] - x["prev_close"]) * 100, 1)
    return {"value": "%.*f%%" % (nd, x["close"]), "change": "%gbp" % abs(bp),
            "dir": "up" if bp > 0 else "down" if bp < 0 else "flat"}


rate_errors, kr = [], {}
for label, item, nd in [(g + " " + c, i, nd) for g, items, nd in KR for c, i in zip(COLS, items) if i] + SINGLE:
    x = attempt(label, "한국은행 ECOS", lambda: ecos("817Y002", item))
    if "error" in x:
        rate_errors.append(x)
    else:
        kr[label] = (x, nd)
latest = max([x["date"] for x, nd in kr.values()] or [""])
kr = {k: cell(x, nd) for k, (x, nd) in kr.items() if x["date"] == latest}
groups = [{"label": g, "date": latest, "cells": [kr.get(g + " " + c) for c in COLS]} for g, items, nd in KR]
us = attempt(US[0], "미 재무부", lambda: {"cols": treasury()})
if "error" in us:
    rate_errors.append(us)
else:
    us_date = max(x["date"] for x in us["cols"])
    groups.append({"label": US[0], "date": us_date,
                   "cells": [cell(x, US[2]) if x["date"] == us_date else None for x in us["cols"]]})
groups = [g for g in groups if any(g["cells"])]
rows = [dict(kr[label], label=label) for label, item, nd in SINGLE if label in kr]
rates = None
if groups or rows:
    src = [n for n, hit in (("한은", latest), ("미 재무부", "error" not in us)) if hit]
    rates = {"date": latest or us_date, "note": "금리 %s 기준, %s" % (day(latest or us_date), "·".join(src)),
             "cols": COLS, "groups": groups, "rows": rows}

json.dump({"fetched_at": datetime.now(KST).strftime("%Y-%m-%d %H:%M KST"), "indicators": out, "rates": rates,
           "rate_errors": rate_errors},
          open("indicators.json", "w", encoding="utf-8"), ensure_ascii=False, indent=1)
print("## 고정 출처 지표 (기준일 | 값 | 전 거래일 대비)")
for x in out:
    if "error" in x:
        print("- %s: 받지 못함 (%s, %s)" % (x["label"], x["source"], x["error"]))
    elif "value" in x:
        print("- %s: %s | %s | %s %s (전 거래일 %s) | %s" % (x["label"], x["date"], x["value"],
              "▲" if x["dir"] == "up" else "▼", x["change"], x["prev_date"], x["source"]))
    else:
        print("- %s: %s | %s | %+.2f%% (%s, 전 거래일 %s) | %s" % (x["label"], x["date"], x["level"], x["pct"],
              x["points"], x["prev_date"], x["source"]))
print("## 금리 (%s)" % " | ".join(COLS))
for g in (rates or {}).get("groups", []):
    print("- %s (%s): %s" % (g["label"], g["date"], " | ".join(
        "없음" if not c else c["value"] + (" 보합" if c["dir"] == "flat" else (" ▲ " if c["dir"] == "up" else " ▼ ") + c["change"])
        for c in g["cells"])))
for r in (rates or {}).get("rows", []):
    print("- %s: %s %s" % (r["label"], r["value"], "보합" if r["dir"] == "flat" else ("▲ " if r["dir"] == "up" else "▼ ") + r["change"]))
print((rates or {}).get("note") or "- 금리를 받지 못함")
for x in rate_errors:
    print("- 받지 못함: %s (%s, %s)" % (x["label"], x["source"], x["error"]))
