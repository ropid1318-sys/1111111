"""
DART 담보대출 수집 앱 — Flask 백엔드
실행: python app.py
접속: http://localhost:5000
"""

from flask import Flask, jsonify, request, send_from_directory
from flask_cors import CORS
import requests as req
import zipfile, io, re, os, sqlite3, logging, threading, time
from datetime import datetime, timedelta
from bs4 import BeautifulSoup
from apscheduler.schedulers.background import BackgroundScheduler

# ─── 앱 초기화 ────────────────────────────────────────────────
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
app = Flask(__name__, static_folder=BASE_DIR, template_folder=BASE_DIR)
CORS(app)

logging.basicConfig(level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s")
log = logging.getLogger(__name__)

DB_PATH   = os.path.join(BASE_DIR, "dart_loan.db")
DART_BASE = "https://opendart.fss.or.kr/api"

# 런타임 상태
state = {
    "api_key"    : "",
    "days_back"  : 1,
    "interval"   : 10,        # 분
    "delay"      : 0.5,
    "running"    : False,
    "collecting" : False,
    "last_run"   : None,
    "next_run"   : None,
    "progress"   : 0,
    "prog_text"  : "",
    "logs"       : [],        # 최근 200줄
    "job_id"     : None,
}
state_lock = threading.Lock()
scheduler  = BackgroundScheduler(timezone="Asia/Seoul")


# ─── DB 초기화 ────────────────────────────────────────────────
def init_db():
    con = sqlite3.connect(DB_PATH)
    con.execute("""
        CREATE TABLE IF NOT EXISTS loans (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            rcept_no    TEXT UNIQUE,
            collected   TEXT,
            corp_name   TEXT,
            report_nm   TEXT,
            rcept_dt    TEXT,
            borrower    TEXT,
            stock_name  TEXT,
            stock_count TEXT,
            loan_period TEXT,
            loan_rate   TEXT,
            institution TEXT
        )
    """)
    con.commit(); con.close()


def db_insert(records: list[dict]):
    con = sqlite3.connect(DB_PATH)
    added = 0
    for r in records:
        try:
            con.execute("""
                INSERT OR IGNORE INTO loans
                (rcept_no,collected,corp_name,report_nm,rcept_dt,
                 borrower,stock_name,stock_count,loan_period,loan_rate,institution)
                VALUES (?,?,?,?,?,?,?,?,?,?,?)
            """, (r["접수번호"], r["수집일시"], r["공시회사"], r["보고서명"],
                  r["공시일자"], r["차주"], r["담보주식"], r["담보주식수"],
                  r["대출기간"], r["대출금리"], r["대출기관"]))
            if con.execute("SELECT changes()").fetchone()[0]:
                added += 1
        except Exception as e:
            log.error(f"DB insert 오류: {e}")
    con.commit(); con.close()
    return added


def db_fetch(q="", field="", limit=500) -> list[dict]:
    con = sqlite3.connect(DB_PATH)
    col_map = {"corp":"corp_name","borrower":"borrower",
               "stock":"stock_name","inst":"institution"}
    sql = "SELECT * FROM loans WHERE 1=1"
    params: list = []
    if q:
        target = col_map.get(field, "")
        if target:
            sql += f" AND {target} LIKE ?"
            params.append(f"%{q}%")
        else:
            sql += """ AND (corp_name LIKE ? OR borrower LIKE ?
                        OR stock_name LIKE ? OR institution LIKE ?)"""
            params += [f"%{q}%"]*4
    sql += " ORDER BY id DESC LIMIT ?"
    params.append(limit)
    rows = con.execute(sql, params).fetchall()
    con.close()
    keys = ["id","접수번호","수집일시","공시회사","보고서명","공시일자",
            "차주","담보주식","담보주식수","대출기간","대출금리","대출기관"]
    return [dict(zip(keys, r)) for r in rows]


def db_stats() -> dict:
    con = sqlite3.connect(DB_PATH)
    total = con.execute("SELECT COUNT(*) FROM loans").fetchone()[0]
    corps = con.execute("SELECT COUNT(DISTINCT corp_name) FROM loans").fetchone()[0]
    rates = con.execute(
        "SELECT loan_rate FROM loans WHERE loan_rate != '-'"
    ).fetchall()
    con.close()
    nums = []
    for (r,) in rates:
        m = re.search(r"[\d.]+", r)
        if m: nums.append(float(m.group()))
    avg_rate = f"{sum(nums)/len(nums):.1f}%" if nums else "-"
    return {"total": total, "corps": corps, "avg_rate": avg_rate}


# ─── 로그 헬퍼 ───────────────────────────────────────────────
def push_log(msg: str, level="info"):
    entry = {"t": datetime.now().strftime("%H:%M:%S"), "msg": msg, "level": level}
    with state_lock:
        state["logs"].append(entry)
        if len(state["logs"]) > 200:
            state["logs"] = state["logs"][-200:]
    log.info(msg) if level == "info" else log.warning(msg)


def set_progress(pct: int, text: str):
    with state_lock:
        state["progress"] = pct
        state["prog_text"] = text


# ─── 파싱 유틸 ────────────────────────────────────────────────
FIELD_PATTERNS = {
    "차주"      : ["차주","채무자","대출자","담보설정자","질권설정자",
                   "차주(담보설정자)","차주(질권설정자)","피담보채무자"],
    "담보주식"  : ["담보주식","담보종목","주식명","담보유가증권","담보목적물",
                   "질권설정주식","담보주식명칭","담보주식(종목명)","종목명",
                   "담보대상주식","담보주식명","종목"],
    "담보주식수": ["담보주식수","주식수","수량","담보수량","주수",
                   "담보주식수(주)","담보주수","담보설정수량","질권설정주식수",
                   "담보설정주식수"],
    "대출기간"  : ["대출기간","기간","담보기간","대출(담보)기간","대출기한",
                   "만기일","담보설정기간","계약기간","대출계약기간","대여기간",
                   "차입기간","담보제공기간"],
    "대출금리"  : ["금리","대출금리","이자율","이율","대출이율","약정금리",
                   "대출(이자)금리","이자율(금리)","연이율","연금리",
                   "적용금리","대출금리(이자율)"],
    "대출기관"  : ["대출기관","금융기관","대여기관","채권자","대출은행",
                   "질권자","담보권자","담보설정기관","대여자","대출처",
                   "대출금융기관","대주"],
}
SECTION_KW = [
    "담보계약","담보내역","담보정보","담보설정","주식담보","담보대출",
    "대출내역","질권설정","담보제공","차입내역","대출계약",
    "담보에 관한 사항","대출에 관한 사항","담보계약에 관한 사항",
    "주식담보제공내역",
]

def _clean(t):
    t = re.sub(r"[\r\n\t\xa0\u3000]+"," ",t)
    t = t.translate(str.maketrans("０１２３４５６７８９（）％．－～","0123456789()%.-~"))
    return t.strip()

def _decode(raw):
    for enc in ("euc-kr","cp949","utf-8","utf-8-sig"):
        try: return raw.decode(enc)
        except: pass
    return raw.decode("utf-8", errors="replace")

def _norm(s):
    return re.sub(r"[\s\(\（\)\）\:\：\*\※\,\/\·]+","",s)

def _match_field(label):
    n = _norm(label)
    for field, pats in FIELD_PATTERNS.items():
        for p in pats:
            pn = _norm(p)
            if pn == n or pn in n or n in pn:
                return field
    return None

def _is_collateral(text):
    return any(kw in text for kw in SECTION_KW)

def _parse_vertical(table, meta):
    rows = table.find_all("tr")
    kv = []
    for row in rows:
        cells = row.find_all(["th","td"])
        if len(cells) < 2: continue
        label = _clean(cells[0].get_text())
        vals  = [_clean(c.get_text()) for c in cells[1:]]
        if label: kv.append((label, vals))
    if not kv: return []
    n = max((len(v) for _,v in kv), default=1)
    out = []
    for ci in range(n):
        rec = {}
        for label, vals in kv:
            f = _match_field(label)
            if f and f not in rec:
                v = vals[ci] if ci < len(vals) else (vals[0] if vals else "")
                if v.strip() and v not in ("-","—","해당없음","없음"):
                    rec[f] = v.strip()
        if len(rec) >= 2: out.append(_build(rec, meta))
    return out

def _parse_horizontal(table, meta):
    rows = table.find_all("tr")
    if len(rows) < 2: return []
    hdr_idx, hdr_fields = None, []
    for i, row in enumerate(rows[:4]):
        cells  = row.find_all(["th","td"])
        texts  = [_clean(c.get_text()) for c in cells]
        fields = [_match_field(t) for t in texts]
        if sum(1 for f in fields if f) >= 2:
            hdr_idx, hdr_fields = i, fields; break
    if hdr_idx is None: return []
    out = []
    for row in rows[hdr_idx+1:]:
        cells = row.find_all(["th","td"])
        vals  = [_clean(c.get_text()) for c in cells]
        rec   = {}
        for ci, f in enumerate(hdr_fields):
            if f and ci < len(vals):
                v = vals[ci].strip()
                if v and f not in rec and v not in ("-","—","해당없음"):
                    rec[f] = v
        if len(rec) >= 2: out.append(_build(rec, meta))
    return out

_TEXT_RE = re.compile(
    r"(?P<label>[가-힣a-zA-Z\(\)（）\s]{2,25}?)\s*[:\：\-\–]\s*(?P<value>[^\n\r]{1,100})"
)
def _parse_text(text, meta):
    rec = {}
    for m in _TEXT_RE.finditer(text):
        f = _match_field(_clean(m.group("label")))
        v = _clean(m.group("value")).strip()
        if f and f not in rec and v: rec[f] = v
    return [_build(rec, meta)] if len(rec) >= 2 else []

def _build(rec, meta):
    return {
        "수집일시"   : meta.get("collected_at",""),
        "접수번호"   : meta.get("rcept_no",""),
        "공시회사"   : meta.get("corp_name",""),
        "보고서명"   : meta.get("report_nm",""),
        "공시일자"   : meta.get("rcept_dt",""),
        "차주"       : rec.get("차주","-"),
        "담보주식"   : rec.get("담보주식","-"),
        "담보주식수" : rec.get("담보주식수","-"),
        "대출기간"   : rec.get("대출기간","-"),
        "대출금리"   : rec.get("대출금리","-"),
        "대출기관"   : rec.get("대출기관","-"),
    }

def _all_dash(r):
    return all(r.get(k,"-")=="-" for k in
               ["차주","담보주식","담보주식수","대출기간","대출금리","대출기관"])

def parse_html(raw: bytes, meta: dict) -> list[dict]:
    html = _decode(raw)
    soup = BeautifulSoup(html, "html.parser")
    full = soup.get_text()
    if not _is_collateral(full): return []
    out = []
    for tbl in soup.find_all("table"):
        tbl_txt = tbl.get_text()
        surr = "".join(str(s) for s in tbl.find_all_previous(string=True, limit=5))[:200]
        if not _is_collateral(tbl_txt + surr): continue
        recs = _parse_vertical(tbl, meta) or _parse_horizontal(tbl, meta)
        out += [r for r in recs if not _all_dash(r)]
    if not out:
        for tag in soup.find_all(["p","div","td","li"]):
            t = _clean(tag.get_text())
            if _is_collateral(t) and len(t) > 20:
                out += [r for r in _parse_text(t, meta) if not _all_dash(r)]
    return out

def extract_from_zip(zf: zipfile.ZipFile, meta: dict) -> list[dict]:
    out, seen = [], set()
    names = sorted(
        [n for n in zf.namelist() if n.lower().endswith((".html",".htm"))],
        key=lambda x: (not bool(re.search(r"\d", x)), x)
    )
    for name in names:
        try:
            for r in parse_html(zf.read(name), meta):
                key = (r["차주"], r["담보주식수"], r["대출기관"])
                if key not in seen:
                    seen.add(key)
                    out.append(r)
        except Exception as e:
            log.debug(f"파싱 오류({name}): {e}")
    return out


# ─── 수집 작업 ────────────────────────────────────────────────
def collect_job():
    with state_lock:
        if state["collecting"]:
            push_log("이미 수집 중입니다.", "warn"); return
        state["collecting"] = True

    push_log("수집 시작", "info")
    set_progress(5, "보고서 목록 조회 중...")

    key      = state["api_key"]
    days     = state["days_back"]
    delay    = state["delay"]
    end_dt   = datetime.now()
    start_dt = end_dt - timedelta(days=days)
    end_str  = end_dt.strftime("%Y%m%d")
    start_str= start_dt.strftime("%Y%m%d")

    try:
        # 목록 조회
        params = {"crtfc_key": key, "bgn_de": start_str, "end_de": end_str,
                  "pblntf_detail_ty": "D001", "page_count": 100, "page_no": 1}
        reports, page = [], 1
        while True:
            params["page_no"] = page
            r = req.get(f"{DART_BASE}/list.json", params=params, timeout=30)
            d = r.json()
            if d.get("status") == "013": break
            if d.get("status") != "000":
                push_log(f"API 오류: {d.get('message','알수없음')}", "error"); break
            reports += d.get("list", [])
            if page * 100 >= int(d.get("total_count", 0)): break
            page += 1; time.sleep(delay)

        push_log(f"보고서 {len(reports)}건 발견", "info")
        if not reports:
            push_log("해당 기간 대량보유보고서 없음", "warn")
            with state_lock: state["last_run"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            set_progress(100, "완료"); return

        total_added = 0
        collected_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        for i, report in enumerate(reports, 1):
            rcept_no  = report.get("rcept_no","")
            corp_name = report.get("corp_name","")
            pct = int(10 + 85 * i / len(reports))
            set_progress(pct, f"[{i}/{len(reports)}] {corp_name}")
            push_log(f"[{i}/{len(reports)}] {corp_name} ({rcept_no})", "info")

            try:
                zr = req.get(f"{DART_BASE}/document.xml",
                             params={"crtfc_key": key, "rcept_no": rcept_no},
                             timeout=60)
                zr.raise_for_status()
                zf   = zipfile.ZipFile(io.BytesIO(zr.content))
                meta = {"rcept_no": rcept_no, "corp_name": corp_name,
                        "report_nm": report.get("report_nm",""),
                        "rcept_dt" : report.get("rcept_dt",""),
                        "collected_at": collected_at}
                recs = extract_from_zip(zf, meta)
                if recs:
                    added = db_insert(recs)
                    total_added += added
                    push_log(f"  → {len(recs)}건 추출, {added}건 신규 저장", "success")
                else:
                    push_log(f"  → 담보대출 정보 없음", "info")
            except Exception as e:
                push_log(f"  → 오류: {e}", "error")

            time.sleep(delay)

        push_log(f"수집 완료 — 총 {total_added}건 신규 저장", "success")
        set_progress(100, f"완료 ({total_added}건 저장)")

    except Exception as e:
        push_log(f"수집 오류: {e}", "error")
        set_progress(0, "오류 발생")
    finally:
        with state_lock:
            state["collecting"] = False
            state["last_run"]   = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            if state["running"]:
                nxt = datetime.now() + timedelta(minutes=state["interval"])
                state["next_run"] = nxt.strftime("%Y-%m-%d %H:%M:%S")


# ─── REST API ────────────────────────────────────────────────

@app.route("/")
def index():
    return send_from_directory(BASE_DIR, "index.html")

@app.route("/api/config", methods=["GET","POST"])
def config():
    if request.method == "POST":
        d = request.json or {}
        with state_lock:
            if d.get("api_key"):  state["api_key"]   = d["api_key"]
            if d.get("days_back"): state["days_back"] = int(d["days_back"])
            if d.get("interval"):  state["interval"]  = int(d["interval"])
            if d.get("delay"):     state["delay"]     = float(d["delay"])
        return jsonify({"ok": True})
    with state_lock:
        return jsonify({
            "api_key_set": bool(state["api_key"]),
            "days_back"  : state["days_back"],
            "interval"   : state["interval"],
            "delay"      : state["delay"],
        })

@app.route("/api/status")
def status():
    with state_lock:
        return jsonify({
            "running"   : state["running"],
            "collecting": state["collecting"],
            "last_run"  : state["last_run"],
            "next_run"  : state["next_run"],
            "progress"  : state["progress"],
            "prog_text" : state["prog_text"],
            "logs"      : state["logs"][-50:],
        })

@app.route("/api/collect", methods=["POST"])
def collect():
    if not state["api_key"]:
        return jsonify({"ok": False, "msg": "API 키를 먼저 설정하세요"}), 400
    t = threading.Thread(target=collect_job, daemon=True)
    t.start()
    return jsonify({"ok": True, "msg": "수집 시작됨"})

@app.route("/api/scheduler", methods=["POST"])
def scheduler_control():
    d = request.json or {}
    action = d.get("action","")
    if action == "start":
        if not state["api_key"]:
            return jsonify({"ok": False, "msg": "API 키를 먼저 설정하세요"}), 400
        interval = state["interval"]
        with state_lock: state["running"] = True
        if scheduler.get_job("dart_job"):
            scheduler.reschedule_job("dart_job", trigger="interval", minutes=interval)
        else:
            scheduler.add_job(collect_job, "interval", minutes=interval, id="dart_job")
        nxt = datetime.now() + timedelta(minutes=interval)
        with state_lock: state["next_run"] = nxt.strftime("%Y-%m-%d %H:%M:%S")
        push_log(f"자동 수집 시작 ({interval}분 간격)", "success")
        threading.Thread(target=collect_job, daemon=True).start()
    elif action == "stop":
        with state_lock:
            state["running"] = False
            state["next_run"] = None
        if scheduler.get_job("dart_job"):
            scheduler.remove_job("dart_job")
        push_log("자동 수집 중지", "warn")
    return jsonify({"ok": True})

@app.route("/api/data")
def data():
    q     = request.args.get("q","")
    field = request.args.get("field","")
    rows  = db_fetch(q, field)
    stats = db_stats()
    return jsonify({"rows": rows, "stats": stats})

@app.route("/api/clear", methods=["POST"])
def clear():
    con = sqlite3.connect(DB_PATH)
    con.execute("DELETE FROM loans"); con.commit(); con.close()
    with state_lock: state["logs"] = []
    push_log("데이터 초기화 완료", "warn")
    return jsonify({"ok": True})


# ─── 진입점 ──────────────────────────────────────────────────
if __name__ == "__main__":
    init_db()
    scheduler.start()
    print("\n" + "="*50)
    print("  DART 담보대출 수집 앱")
    print("  http://localhost:5000  에서 접속하세요")
    print("="*50 + "\n")
    app.run(host="0.0.0.0", port=5000, debug=False)
