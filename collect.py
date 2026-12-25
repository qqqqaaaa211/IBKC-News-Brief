import sys, json, re, html, subprocess, time, threading, os, hashlib, math, fcntl
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from concurrent.futures import ThreadPoolExecutor

URL = "https://naverapihub.apigw.ntruss.com/search/v1/news"
KST = timezone(timedelta(hours=9))
QUERIES = {
    "정부/공공/지자체": ["정부 대책 발표", "국토교통부", "금융위원회", "금융감독원", "한국은행", "관세청 수출입",
                   "고용동향 통계", "소비자물가", "공정거래위원회", "지자체 지원사업", "세금 제도 개편"],
    "경기종합": ["코스피 마감", "코스닥 마감", "외국인 순매수", "삼성전자", "SK하이닉스", "현대차", "반도체 업황",
              "배터리 업계", "실적 발표", "수출 증가", "경기 전망", "인수합병"],
    "금융/교통/부동산": ["원달러 환율", "주택담보대출 금리", "기준금리", "은행 대출", "아파트값", "전세 시장",
                    "청약 분양", "휘발유 가격", "대중교통 요금", "고속도로 교통"],
    "사회/교육/의료/이슈": ["오늘 날씨", "기상청 예보", "질병관리청", "독감 환자", "대입 수능", "교육부", "화재 사고",
                      "교통사고", "병원 의료"],
    "국제": ["뉴욕증시", "나스닥", "국제유가", "금값", "미 국채 금리", "달러 인덱스", "비트코인", "연준",
           "일본은행", "중국 경제", "미중 무역", "유럽중앙은행", "관세 협상"],
}
BROAD = {"속보": 5, "단독": 10, "긴급": 5}  # 예전 한도: 날짜순으로 받을 쪽 수(100건씩)
BROAD_NEW = ["속보", "단독", "긴급", "종합", "밝혔다", "발표", "정부", "경찰", "사고", "화재", "사망", "발생", "피해",
             "유출", "해킹", "적발", "중단", "경보", "주의보", "인상", "인하", "급등", "급락", "출시", "확정", "시행",
             "합의", "전망", "역대", "최대", "첫", "오늘", "내일", "뉴스"]  # 흔한 낱말: 낱말마다 관련도순 200건
SKIP = re.compile(r"\[(포토|사진|인사|부고|부음|동정|게시판|영상|사설|칼럼|기고)\]|운세")
SID = {"104": "국제", "101": "경기종합", "105": "경기종합"}  # 분야 검색에 안 걸린 사안은 네이버 분류로 분야를 정한다
LIMIT = {"밤사이 새 사안": 30, "주요 사안": 60, "정치면": 20}  # 묶음별 줄 수(분야 묶음은 20줄씩)
NIGHT = 10  # 최근 이 시간 안에 처음 보도된 사안을 "밤사이 새 사안"으로 본다
NEW_FROM = "2027-01-25"  # 이날부터 새 한도: 하루 5,000건, 초당 20건, display 20, start 181까지, 날짜순 정렬 없음
GAP = 0.1  # 호출 간격(초). 초당 10건을 넘지 않는다(한도는 초당 20건)
Q_MAX = 300  # 하루 추가 검색(q 검색어 수 + check의 확인 검색) 한도
Q_SHOW = 8  # q와 show가 화면에 보여 주는 기사 수(q가 받은 결과 전체는 q-log.jsonl에 남는다)
CACHE = None  # 전체 수집과 check에서 쓰는 폴더. 받아 둔 응답은 다시 부르지 않는다
NUM = re.compile(r"(?<!\d)(?<!\d\.)\d+(?:\.\d+)?")
lock = threading.Lock()
st = {"calls": 0, "failed": 0, "streak": 0, "refused": False}


def rich(a):  # 사진기사가 아니고, 수치가 많고, 늦게 나온 기사가 앞선다
    return "@" not in a["desc"], len(set(NUM.findall(a["title"] + a["desc"]))), a["published"]


def clean(s):
    return html.unescape(re.sub(r"<[^>]+>", "", s or "")).strip()


def wait_turn():  # 같은 폴더에서 도는 프로세스와 스레드가 이 파일 잠금을 차례로 쥐고 GAP만큼 쉰 뒤 부른다
    with open("naver-rate", "w") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        time.sleep(GAP)


def call(cid, query, sort, start=1, display=20):
    path = CACHE and os.path.join(CACHE, hashlib.md5(("%s|%s|%d|%d" % (query, sort, start, display)).encode()).hexdigest())
    if path and os.path.exists(path):
        return json.load(open(path, encoding="utf-8"))
    cmd = ["curl", "-sS", "--max-time", "25", "-G", URL, "-H", "X-NCP-APIGW-API-KEY-ID: " + cid,
           "--data-urlencode", "query=" + query, "-d", "display=%d" % display, "-d", "start=%d" % start,
           "-d", "sort=" + sort]
    out = ""
    with lock:
        st["calls"] += 1
    for attempt in range(3):
        if st["streak"] >= 60:  # 연달아 60번 실패(한도 초과, 인증 오류, 연결 끊김)하면 더 부르지 않는다
            break
        wait_turn()
        out = subprocess.run(cmd, capture_output=True, text=True).stdout
        try:
            d = json.loads(out)
        except ValueError:
            d = {}
        if "items" in d:
            st["streak"] = 0
            if path:
                json.dump(d["items"], open(path, "w", encoding="utf-8"), ensure_ascii=False)
            return d["items"]
        with lock:
            st["streak"] += 1
        if d.get("errorCode") in ("SE02", "SE03", "SE04"):  # 허용 범위 밖의 display·start·sort: 다시 불러도 같다
            st["refused"] = True
            break
        time.sleep(2 * (attempt + 1))
    with lock:
        st["failed"] += 1
    sys.stderr.write("FAILED %s %s %d: %s\n" % (query, sort, start, out[:200]))
    return None


def state(now, **kw):  # 오늘의 방식(예전·새 한도)과 추가 검색 횟수를 작업 폴더에 적어 둔다
    try:
        s = json.load(open("naver-state.json", encoding="utf-8"))
    except Exception:
        s = {}
    if s.get("date") != now.strftime("%Y-%m-%d"):
        s = {"date": now.strftime("%Y-%m-%d"), "q": 0}
    if kw:
        s.update(kw)
        json.dump(s, open("naver-state.json", "w", encoding="utf-8"))
    return s


def old_limits(cid, now):  # 예전 한도(100건씩, 날짜순)가 아직 되는지 하루에 한 번만 불러 확인한다
    s = state(now)
    if "old" not in s:
        ok = False
        if now.strftime("%Y-%m-%d") < NEW_FROM and os.environ.get("NAVER_MODE") != "new":
            items = call(cid, "속보", "date", 1, 100) or []
            ds = [kst(it) for it in items]
            ok = len(items) == 100 and None not in ds and ds == sorted(ds, reverse=True)
        s = state(now, old=ok)
    return s["old"]


def day_words(now, hours):  # 날짜순 정렬이 없으므로 검색어에 "25일" 같은 날짜를 붙여 최근 기사를 찾는다
    return ["%d일" % (now - timedelta(days=i)).day for i in range(int(hours // 24) + 1)]


def pages(cid, query, n):  # 관련도순으로 20건씩 n쪽(최대 200건). 20건보다 적게 오면 거기서 끝
    got = []
    for i in range(n):
        items = call(cid, query, "sim", 1 + 20 * i, 20)
        if items is None:
            return got if i else None
        got += items
        if len(items) < 20:
            break
    return got


def kst(it):
    try:
        return parsedate_to_datetime(it["pubDate"]).astimezone(KST)
    except Exception:
        return None


def brief(it):  # 검색 결과 한 건을 기록용으로 줄인다
    pub = kst(it)
    return {"title": clean(it.get("title")), "desc": clean(it.get("description")), "url": it.get("link", ""),
            "published": pub.strftime("%Y-%m-%d %H:%M") if pub else ""}


def search(cid, now, q):  # 검색어 하나: 예전 한도는 날짜순 30건(1건 호출), 새 한도는 관련도순 20건 + 날짜를 붙인 20건씩(3건 호출)
    if state(now).get("old"):
        items = call(cid, q, "date", 1, 30)
        if items is not None or not st["refused"]:
            return items or []
        with lock:
            state(now, old=False)  # 날짜순이 거절되면 그때부터 새 한도 방식으로 바꾼다
    seen, items = set(), []
    for v in [q] + ["%s %s" % (q, w) for w in day_words(now, 26)]:
        for it in call(cid, v, "sim", 1, 20) or []:
            if it.get("link") not in seen:
                seen.add(it.get("link"))
                items.append(it)
    return sorted(items, key=lambda it: kst(it) or now - timedelta(days=999), reverse=True)


def q_main(cid, now, terms):  # 추가 검색: 검색어 여러 개를 한 번에 받아 간격을 지키며 부르고, 결과를 q-log.jsonl에 남긴다
    old_limits(cid, now)
    s = state(now)
    todo, skip = terms[:max(0, Q_MAX - s["q"])], terms[max(0, Q_MAX - s["q"]):]
    state(now, q=s["q"] + len(todo))
    with ThreadPoolExecutor(8) as ex:
        results = list(ex.map(lambda t: search(cid, now, t), todo))
    with open("q-log.jsonl", "a", encoding="utf-8") as f:
        for t, items in zip(todo, results):
            rows = [brief(it) for it in items]
            f.write(json.dumps({"q": t, "items": rows}, ensure_ascii=False) + "\n")
            print("## %s (%s)" % (t, "%d건" % len(rows) if len(rows) <= Q_SHOW else "%d건 중 %d건" % (len(rows), Q_SHOW)))
            for r in sorted(rows, key=lambda r: not r["url"].startswith("https://n.news.naver.com/"))[:Q_SHOW]:  # 네이버뉴스 기사 먼저, 최근 것부터
                print(r["title"], "|", r["published"], "|", r["url"], "|", r["desc"])
    if skip:
        print("하루 추가 검색 한도 %d회에 도달해 %d건은 실행하지 않았습니다: %s" % (Q_MAX, len(skip), ", ".join(skip)))


def bigrams(t):
    t = re.sub(r"\[[^\]]*\]", "", t)
    t = re.sub(r"[^0-9A-Za-z가-힣]", "", t)
    return {t[i:i + 2] for i in range(len(t) - 1)}


def group(arts):  # 같은 사안끼리 묶는다. 제목의 드문 두 글자 조각이 많이 겹치거나(0.30 이상),
    for a in arts:  # 조금 겹치면서(0.10 이상) 한쪽 제목이 다른 쪽 제목+요약에 거의 들어 있으면(0.62 이상) 같은 사안으로 본다
        a["gt"] = bigrams(a["title"])
        a["ga"] = a["gt"] | bigrams(a["desc"][:160])
    n = len(arts)
    df = Counter(g for a in arts for g in a["gt"])
    w = {g: math.log((n + 1) / (c + 0.5)) for g, c in df.items()}
    rare = {g for g, c in df.items() if c <= max(3, n // 12)}
    for a in arts:
        a["wt"] = sum(w[g] for g in a["gt"]) or 1.0
    arts.sort(key=lambda a: a["published"], reverse=True)
    inv, edges = defaultdict(list), []
    for i, a in enumerate(arts):
        cand = Counter(j for g in a["gt"] & rare for j in inv[g])
        for j, c in cand.items():
            b = arts[j]
            wi = sum(w[g] for g in a["gt"] & b["gt"])
            jac = wi / (a["wt"] + b["wt"] - wi)
            if jac >= 0.30 or (jac >= 0.10 and c >= 2 and max(sum(w[g] for g in a["gt"] & b["ga"]) / a["wt"],
                                                              sum(w[g] for g in b["gt"] & a["ga"]) / b["wt"]) >= 0.62):
                edges.append((jac, i, j))
        for g in a["gt"] & rare:
            inv[g].append(i)
    parent, kinds = list(range(n)), [{a["title"]} for a in arts]  # kinds: 묶음 안의 서로 다른 제목들

    def find(x):
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def join(ra, rb):
        if len(kinds[ra]) < len(kinds[rb]):
            ra, rb = rb, ra
        parent[rb] = ra
        kinds[ra] |= kinds[rb]
    pending = []
    for jac, i, j in sorted(edges, reverse=True):  # 많이 겹치는 쌍부터 잇는다
        ra, rb = find(i), find(j)
        if ra != rb:
            if min(len(kinds[ra]), len(kinds[rb])) < 3 or max(len(kinds[ra]), len(kinds[rb])) < 8:
                join(ra, rb)  # 한쪽이 제목 두 가지 이하이거나 둘 다 제목 여덟 가지 미만인 묶음이면 바로 합친다
            else:
                pending.append((i, j))
    while pending:  # 큰 묶음이 낀 경우는 양쪽에서 서로 다른 제목 2개 이상씩이 이어 줄 때만 합친다
        link = defaultdict(lambda: (set(), set()))  # (다른 사안이 사진기사 한두 건으로 이어지는 것을 막는다)
        for i, j in pending:
            ra, rb = find(i), find(j)
            if ra != rb:
                x, y = (i, j) if ra < rb else (j, i)
                link[min(ra, rb), max(ra, rb)][0].add(arts[x]["title"])
                link[min(ra, rb), max(ra, rb)][1].add(arts[y]["title"])
        todo = [k for k, (ta, tb) in link.items() if len(ta) >= 2 and len(tb) >= 2]
        for ra, rb in todo:
            if find(ra) != find(rb):
                join(find(ra), find(rb))
        if not todo:
            break
        pending = [(i, j) for i, j in pending if find(i) != find(j)]
    groups = defaultdict(list)
    for i, a in enumerate(arts):
        groups[find(i)].append(a)
    return list(groups.values()), w


def build(arts, now):  # 묶음마다 대표 기사, 언론사 수, 분야, 들어갈 묶음을 정하고 보여 줄 순서대로 번호를 붙인다
    groups, w = group(arts)
    cut = (now - timedelta(hours=NIGHT)).strftime("%Y-%m-%d %H:%M")
    stories = []
    for c in groups:
        def sim(a, b):
            wi = sum(w[g] for g in a["gt"] & b["gt"])
            return wi / (a["wt"] + b["wt"] - wi)
        ref = list({a["title"]: a for a in c}.values())  # 제목이 같은 전재 기사는 한 번만 센다
        ref = ref if len(ref) <= 40 else ref[::len(ref) // 40 + 1]
        cent = {a["url"]: sum(sim(a, b) for b in ref if b["title"] != a["title"]) for a in c}
        near = [a for a in c if cent[a["url"]] >= 0.6 * max(cent.values())]  # 다른 제목들과 고르게 닮은 기사들 가운데
        head = max(near, key=rich)  # 사진기사가 아니고 수치가 많은 것
        rest = sorted((a for a in c if a is not head), key=lambda a: sim(head, a), reverse=True)  # 대표와 가장 다른 기사가 맨 끝
        votes = Counter(s for a in c for s in a["secs"])
        sids = Counter(a["sid"] for a in c)
        if sids["100"] * 2 > len(c):
            sec = "정치면"
        elif votes:
            sec = max(QUERIES, key=lambda s: votes[s])
        else:
            sec = SID.get(sids.most_common(1)[0][0], "사회/교육/의료/이슈")
        times = sorted(a["published"] for a in c)
        cov = len({a["press"] for a in c})
        blk = sec if sec == "정치면" else "밤사이 새 사안" if times[0] >= cut and cov >= 3 else "주요 사안" if cov >= 5 else sec
        stories.append({"coverage": cov, "n": len(c), "sec": sec, "block": blk, "hits": votes[sec], "first": times[0], "last": times[-1],
                        "arts": [{k: a[k] for k in ("title", "desc", "url", "published", "press")} for a in [head] + rest]})
    stories.sort(key=lambda s: (s["coverage"], s["last"]), reverse=True)
    blocks = {}
    for blk in ("밤사이 새 사안", "주요 사안"):  # 줄 수를 넘친 사안은 다음 묶음(주요 사안, 그다음 분야)으로 내려간다
        lst = [s for s in stories if s["block"] == blk]
        blocks[blk] = lst[:LIMIT[blk]]
        for s in lst[LIMIT[blk]:]:
            s["block"] = "주요 사안" if blk == "밤사이 새 사안" and s["coverage"] >= 5 else s["sec"]
    for sec in QUERIES:  # 분야 묶음: 분야 검색어에 걸렸거나 5곳 이상인 사안을 먼저, 그 안에서는 언론사 수, 걸린 검색 수, 최근 순
        lst = [s for s in stories if s["block"] == sec]
        blocks[sec] = sorted(lst, key=lambda s: (s["hits"] > 0 or s["coverage"] >= 5, s["coverage"], s["hits"], s["last"]), reverse=True)[:20]
    blocks["정치면"] = [s for s in stories if s["block"] == "정치면" and s["coverage"] >= 3][:LIMIT["정치면"]]
    n = 0
    for blk, lst in blocks.items():
        for s in lst:
            n += 1
            s["id"] = n
    for s in stories:
        if "id" not in s:
            n += 1
            s["id"], s["block"] = n, ""
    stories.sort(key=lambda s: s["id"])
    return stories, blocks


def when(s):
    f, l = s["first"], s["last"]
    return f[5:] if f == l else "%s~%s" % (f[5:], l[11:] if f[:10] == l[:10] else l[5:])


def collect(cid, now, hours):
    global CACHE
    since = now - timedelta(hours=hours)
    CACHE = "naver-cache"
    os.makedirs(CACHE, exist_ok=True)
    if old_limits(cid, now):
        mode = "예전 한도"
        jobs = [(sec, q, s, start) for sec, qs in QUERIES.items() for q in qs
                for s, start in (("date", 1), ("date", 101), ("sim", 1))]
        jobs += [("", q, "date", 1 + 100 * p) for q, n in BROAD.items() for p in range(n)]
        jobs += [("", w, "sim", start) for w in BROAD_NEW for start in (1, 101)]
        fetch = lambda j: call(cid, j[1], j[2], j[3], 100)
    else:
        words = day_words(now, hours)
        mode = "새 한도(날짜어 %s)" % "·".join(words)
        deep = 10 if len(words) <= 2 else 7
        jobs = [(sec, v, 10 if v == q else deep) for sec, qs in QUERIES.items()
                for q in qs for v in [q] + ["%s %s" % (q, w) for w in words]]
        jobs += [("", w, 10) for w in BROAD_NEW]  # 흔한 낱말은 관련도순이어도 최근 기사가 많이 나온다
        fetch = lambda j: pages(cid, j[1], j[2])
    with ThreadPoolExecutor(16) as ex:
        results = list(ex.map(fetch, jobs))
    arts = {}
    for job, items in zip(jobs, results):
        for it in items or []:
            link, pub, title = it.get("link", ""), kst(it), clean(it.get("title"))
            sid = re.search(r"sid=(\d+)", link)
            sid = sid.group(1) if sid else ""
            if not link.startswith("https://n.news.naver.com/") or pub is None or pub < since \
                    or pub > now + timedelta(minutes=5) or SKIP.search(title) or sid == "110":  # 110은 사설·칼럼
                continue
            m = re.search(r"/article/(\d+)/", link)
            a = arts.setdefault(link, {"title": title, "desc": clean(it.get("description")), "url": link, "sid": sid,
                                       "published": pub.strftime("%Y-%m-%d %H:%M"), "press": m.group(1) if m else "", "secs": []})
            if job[0]:
                a["secs"].append(job[0])
    stories, blocks = build(list(arts.values()), now)
    report = {"generated": now.strftime("%Y-%m-%d %H:%M KST"), "since": since.strftime("%Y-%m-%d %H:%M"), "mode": mode,
              "calls": st["calls"], "failed_calls": st["failed"], "articles": len(arts), "stories": stories}
    json.dump(report, open("candidates.json", "w", encoding="utf-8"), ensure_ascii=False)
    print("수집 시각", report["generated"], "| 대상:", report["since"], "이후 | 방식:", mode,
          "| 호출", st["calls"], "실패", st["failed"], "| 기사 %d건, 사안 %d개" % (len(arts), len(stories)))
    note = {"밤사이 새 사안": "최근 %d시간 안에 처음 보도, 3곳 이상, " % NIGHT, "주요 사안": "5곳 이상, ", "정치면": "3곳 이상, 제목만, "}
    for blk, lst in blocks.items():
        if not lst:
            continue
        print("\n## %s (%s%d줄)" % (blk, note.get(blk, ""), len(lst)))
        for s in lst:
            a, head = s["arts"][0], "- #%d [%d곳·%d건] " % (s["id"], s["coverage"], s["n"])
            if blk == "정치면":
                print(head + "%s | %s" % (a["title"], when(s)))
                continue
            print(head + "(%s) %s | %s | %s\n    %s" % (s["sec"][:2], a["title"], when(s), a["url"], a["desc"]))
            if s["n"] >= 5:
                print("    다른 제목: " + s["arts"][-1]["title"])


def show(ids):  # 사안 번호의 기사들을 요약과 함께 보여 준다(API를 부르지 않음). 수치가 많은 기사부터 8건
    by = {s["id"]: s for s in json.load(open("candidates.json", encoding="utf-8"))["stories"]}
    for i in ids:
        s = by.get(int(i)) if str(i).isdigit() else None
        if not s:
            print("## #%s 없음" % i)
            continue
        print("## #%d [%d곳·%d건] (%s) %s" % (s["id"], s["coverage"], s["n"], s["sec"], when(s)))
        seen, arts = set(), []
        for a in sorted(s["arts"], key=rich, reverse=True):
            if (a["title"], a["desc"]) not in seen:  # 제목과 요약이 같은 전재·사진 기사는 한 번만 보여 준다
                seen.add((a["title"], a["desc"]))
                arts.append(a)
        for a in arts[:Q_SHOW]:
            print("- %s | %s | %s\n    %s" % (a["title"], a["published"], a["url"], a["desc"]))
        if s["n"] > min(Q_SHOW, len(arts)):
            print("  (이 밖에 %d건)" % (s["n"] - min(Q_SHOW, len(arts))))


def flat(s):  # 숫자 표기를 맞춘다: 숫자 사이 쉼표 제거, 5천300 → 5300, 4천억 → 4000억
    s = re.sub(r"(?<=\d),(?=\d)", "", s.replace("\uff05", "%"))
    s = re.sub(r"(\d)천(\d{3})", r"\1\2", s)
    return re.sub(r"(\d)천(?!\d)", r"\g<1>000", s)


def norm(s):
    return re.sub(r"\s", "", flat(s))


def has(key, text):
    return re.search(r"(?<!\d)(?<!\d\.)%s(?!\d|\.\d)" % re.escape(key), text) is not None


def tokens(text, year):  # 본문에서 확인할 수치(세 자리 이상이거나 소수점·%가 붙은 수)를 (보여 줄 표기, 찾을 문자열)로 뽑는다
    t, out = flat(text), {}
    for m in NUM.finditer(t):
        v, prev, nxt = m.group(), t[m.start() - 1:m.start()], t[m.end():m.end() + 1]
        whole = v.split(".")[0]
        if re.match(r"[A-Za-z&]", prev) or ("." not in v and nxt == "년" and abs(int(v) - year) <= 1):
            continue  # S&P500 같은 이름 속 숫자, 올해 앞뒤 연도
        if len(whole) >= 3 or "." in v or nxt == "%":
            out.setdefault(v, (("{:,}".format(int(whole)) + v[len(whole):]) if len(whole) >= 4 and nxt != "년" else v, v))
    return list(out.values())


def check(cid, now, path):  # 발행 전 검사: 본문 수치가 인용 기사에 있는지, 주소와 게재일이 수집·검색 결과와 맞는지
    global CACHE
    try:
        cand = json.load(open("candidates.json", encoding="utf-8"))
    except Exception:
        print("candidates.json을 읽지 못해 수치·주소 검사를 건너뜁니다")
        return
    brf = json.load(open(path, encoding="utf-8"))
    CACHE = "naver-cache"
    os.makedirs(CACHE, exist_ok=True)
    art, title, story, logs = {}, {}, {}, []  # 주소 → [게재 시각, 글 목록], 주소 → 제목, 주소 → 같은 사안의 주소들

    def add(url, pub, tt, desc):
        art.setdefault(url, [pub, []])[1].append(norm(tt + " " + desc))
        title.setdefault(url, tt)
    for s in cand["stories"]:
        for a in s["arts"]:
            add(a["url"], a["published"], a["title"], a["desc"])
            story[a["url"]] = [x["url"] for x in s["arts"]]
    try:
        for line in open("q-log.jsonl", encoding="utf-8"):
            d = json.loads(line)
            logs.append((d["q"], d["items"]))
            for it in d["items"]:
                add(it["url"], it["published"], it["title"], it["desc"])
    except OSError:
        pass
    try:
        d = json.load(open("indicators.json", encoding="utf-8"))
        ind = norm(json.dumps(d, ensure_ascii=False) + " " + " ".join(  # 등락률은 지표 스크립트가 보여 주는 표기(0.90%)로도 찾는다
            "%.2f%%" % abs(x["pct"]) for x in d.get("indicators", []) if isinstance(x.get("pct"), (int, float))))
    except Exception:
        ind = ""
    count = Counter()
    lines, bad_url, probes = [], [], 0
    for si, sec in enumerate(brf["sections"], 1):
        if sec["name"] == "궁금한 이야기":
            continue
        for ii, it in enumerate(sec["items"], 1):
            ref, url = "item-%d-%d" % (si, ii), it.get("url", "")
            count["항목"] += 1
            if url not in art:
                bad_url.append("  %s %s" % (ref, url))
            elif art[url][0] and it.get("published") and it["published"] != art[url][0][:10]:
                lines.append("[게재일] %s %s → %s" % (ref, it["published"], art[url][0][:10]))
            text = it["title"] + " " + it["body"]
            strong = tokens(text, now.year)
            own = " ".join(art.get(url, ["", []])[1])
            rel = {u: " ".join(art[u][1]) for u in story.get(url, []) if u != url}  # 같은 사안의 다른 기사
            for q, items in logs:  # 이 기사가 나온 검색, 이 항목의 낱말로 한 검색의 다른 결과
                qw = re.findall(r"[가-힣A-Za-z]{2,}", q)
                if any(x["url"] == url for x in items) or (qw and sum(wd in text for wd in qw) >= min(2, len(qw))):
                    rel.update((x["url"], " ".join(art[x["url"]][1])) for x in items if x["url"] != url)
            for shown, key in [t for t in strong if not has(t[1], own) and not has(t[1], ind)][:3]:  # 인용 기사를 그 수치로 다시 찾아본다
                if has(key, own) or url not in title or probes >= 40 or state(now)["q"] >= Q_MAX:
                    continue
                before, q = st["calls"], "%s %s" % (title[url][:30], shown)
                res = [brief(x) for x in call(cid, q, "sim", 1, 100 if old_limits(cid, now) else 20) or []]
                if st["calls"] > before:
                    probes += 1
                    state(now, q=state(now)["q"] + 1)
                    open("q-log.jsonl", "a", encoding="utf-8").write(json.dumps({"q": q, "items": res}, ensure_ascii=False) + "\n")
                for x in res:
                    add(x["url"], x["published"], x["title"], x["desc"])
                    if x["url"] == url:
                        own += " " + norm(x["title"] + " " + x["desc"])
                    else:
                        rel[x["url"]] = " ".join(art[x["url"]][1])
            words = re.findall(r"[가-힣A-Za-z]{2,}", it["title"])
            need = max(2, (len(words) + 1) // 2) if len(words) > 1 else 1
            for u, (pub, ts) in art.items():  # 그 밖에 제목 낱말의 절반 이상이 들어 있는 기사
                if u != url and u not in rel:
                    joined = " ".join(ts)
                    if sum(wd in joined for wd in words) >= need:
                        rel[u] = joined
            other, none = defaultdict(list), []
            for shown, key in strong:
                count["수치"] += 1
                if has(key, own):
                    count["인용 기사"] += 1
                elif has(key, ind):
                    count["지표"] += 1
                else:
                    us = [u for u, tx in rel.items() if has(key, tx)]
                    if us:
                        count["다른 기사"] += 1
                        other[max(us, key=lambda u: (sum(has(x[1], rel[u]) for x in strong), u.startswith("https://n.news.naver.com/")))].append(shown)
                    else:
                        count["근거 없음"] += 1
                        none.append(shown)
            if none:
                lines.append("[근거 없음] %s %s" % (ref, ", ".join(none)))
            for u, ts in other.items():
                mine, yours = sum(has(x[1], own) for x in strong), sum(has(x[1], rel[u]) for x in strong)
                more = " (이 기사에는 본문 수치 %d개 중 %d개, 지금 기사에는 %d개)" % (len(strong), yours, mine) \
                    if yours > mine and u.startswith("https://n.news.naver.com/") else ""  # 바꿔 달 만한 기사일 때만 붙인다
                lines.append("[다른 기사] %s %s → %s | %s%s" % (ref, ", ".join(ts), title.get(u, "")[:40], u, more))
    print("수치 근거: 항목 %d건, 수치 %d개 | 인용 기사 %d · 지표 %d · 다른 기사 %d · 근거 없음 %d | 확인 검색 %d회 | 오늘 추가 검색 %d/%d회, API 호출 %d건"
          % (count["항목"], count["수치"], count["인용 기사"], count["지표"], count["다른 기사"], count["근거 없음"], probes,
             state(now)["q"], Q_MAX, state(now).get("calls", 0) + st["calls"]))
    for key in ("[근거 없음]", "[다른 기사]", "[게재일]"):
        for l in lines:
            if l.startswith(key):
                print(l)
    print("수집·검색에 없는 주소 %d" % len(bad_url))
    for l in bad_url:
        print(l)


def main():
    cid, now = sys.argv[1], datetime.now(KST)
    cmd = sys.argv[2] if len(sys.argv) > 2 else ""
    if cmd == "q":
        q_main(cid, now, sys.argv[3:])
    elif cmd == "show":
        show(sys.argv[3:])
    elif cmd == "check":
        check(cid, now, sys.argv[3] if len(sys.argv) > 3 else "briefing.json")
    else:
        collect(cid, now, float(cmd) if cmd else (74 if now.weekday() == 0 else 26))
    state(now, calls=state(now).get("calls", 0) + st["calls"])  # 오늘 이 폴더에서 부른 API 호출 누계


main()
