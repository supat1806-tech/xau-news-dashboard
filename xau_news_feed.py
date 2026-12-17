"""
XAUUSD News Dashboard v2
- ดึงข่าวจากเว็บข่าวหลักใน USA (RSS) กรองเฉพาะข่าวที่กระทบทอง
- วิเคราะห์ทิศทางข่าวต่อทอง: ▲ ขาขึ้น / ▼ ขาลง / ◆ ไม่ชัดเจน (rule-based) พร้อมเหตุผล
- แปลพาดหัวเป็นภาษาไทยอัตโนมัติ (แสดงควบคู่ภาษาอังกฤษ)
- ทุกข่าวมีปุ่มลิงก์ไปอ่านหน้าเว็บต้นฉบับ

ติดตั้ง:  pip install fastapi uvicorn httpx feedparser
รัน:      python xau_news_feed.py   ->  เปิด http://localhost:8003
API:      GET /api/news?q=fed&source=CNBC
"""
import asyncio, time, calendar, os, json
from datetime import datetime, timezone, timedelta

import feedparser
import httpx
import uvicorn
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse

PORT = 8003
CACHE_SECONDS = 120          # ดึงข่าวใหม่ทุก 2 นาที
MAX_ITEMS = 120
MAX_AGE_HOURS = 3            # แสดงเฉพาะข่าวไม่เกิน N ชั่วโมง (แก้ตรงนี้)
TRANSLATE = True             # ปิดการแปลได้ด้วย False
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/124.0 Safari/537.36")

# แหล่งข่าว (RSS) — ถ้าลิงก์ไหนเปลี่ยน แก้ตรงนี้ที่เดียว
FEEDS = {
    "CNBC":          "https://www.cnbc.com/id/10000664/device/rss/rss.html",
    "CNBC Markets":  "https://www.cnbc.com/id/20910258/device/rss/rss.html",
    "MarketWatch":   "https://feeds.content.dowjones.io/public/rss/mw_topstories",
    "Yahoo Finance": "https://finance.yahoo.com/news/rssindex",
    "Investing.com": "https://www.investing.com/rss/news_11.rss",
    "FXStreet":      "https://www.fxstreet.com/rss/news",
    "Fox Business":  "https://moxie.foxbusiness.com/google-publisher/markets.xml",
    # ข่าวโลก/สงคราม
    "CNBC World":    "https://www.cnbc.com/id/100727362/device/rss/rss.html",
    "NYT World":     "https://rss.nytimes.com/services/xml/rss/nyt/World.xml",
    "NYT Business":  "https://rss.nytimes.com/services/xml/rss/nyt/Business.xml",
    "Fox News World": "https://moxie.foxnews.com/google-publisher/world.xml",
}
# แหล่งทางการของเฟด (ข้ามตัวกรองคีย์เวิร์ด + เก็บข่าวย้อนหลัง 12 ชม.) ถ้ามีป้าย ✗ แปลว่าลิงก์ต้องตรวจ
OFFICIAL = {
    "Fed (นโยบายการเงิน)": "https://www.federalreserve.gov/feeds/press_monetary.xml",
    "Fed (สุนทรพจน์/ให้การ)": "https://www.federalreserve.gov/feeds/speeches_and_testimony.xml",
}
FEEDS.update(OFFICIAL)

# คีย์เวิร์ดที่กระทบทอง
KEYWORDS = [
    "gold", "xau", "bullion", "precious metal", "fed ", "federal reserve", "powell",
    "fomc", "rate cut", "rate hike", "interest rate", "inflation", "cpi", "pce",
    "nonfarm", "payroll", "jobs report", "unemployment", "treasury yield", "dollar",
    "dxy", "tariff", "safe haven", "safe-haven", "geopolitic", "central bank",
    "iran", "israel", "ukraine", "china", "oil", "gdp", "recession",
]
# คีย์เวิร์ดสงคราม/ภูมิรัฐศาสตร์ (ใส่ช่องว่างรอบ " war " กันตรงกับ warning/toward)
WAR = [
    " war ", "missile", "airstrike", "air strike", "strike on", "attack", "ceasefire",
    "cease-fire", "troops", "military", "invasion", "russia", "gaza", "hamas",
    "hezbollah", "middle east", "taiwan", "north korea", "sanctions", "nato", "escalat",
    "houthi", "red sea", "strait of hormuz", "bombed", "bomb threat",
]
KEYWORDS += WAR
# ข่าวสำคัญ (ติดป้ายแดง)
HIGH = ["gold", "xau", "bullion", "fomc", "fed ", "federal reserve", "powell",
        "cpi", "nonfarm", "payroll", "rate cut", "rate hike",
        " war ", "missile", "airstrike", "ceasefire", "invasion"]

# ---- SENTIMENT START ----
import re
TAG_RE = re.compile(r"<[^>]+>")

GOLD = r"\b(?:gold|xau(?:usd)?|bullion)\b"
USD = r"(?:us dollar|u\.s\. dollar|dxy|dollar index|greenback|usd|^dollar)"
UP = (r"(?:rises?|rose|rally|rallies|rallied|jumps?|surges?|soars?|climbs?|gains?|advances?|rebounds?|"
      r"higher|strengthens?|firms?|record(?: high)?|hits? (?:[\w-]+ ){0,2}highs?)")
DOWN = (r"(?:falls?|fell|drops?|dropped|slides?|slid|slumps?|sinks?|tumbles?|plunges?|declines?|dips?|"
        r"lower|weakens?|retreats?|slips?|pulls? back|softens?|struggles?|loses?|extends? losses|"
        r"hits? (?:[\w-]+ ){0,2}lows?)")
DATA = (r"(?:jobs|payrolls?|nfp|nonfarm|employment|labor|labour|data|gdp|retail sales|pmi|ism|"
        r"consumer spending)")

# (regex, น้ำหนัก, เหตุผลภาษาไทย)  น้ำหนัก + = หนุนทอง (ขาขึ้น) / - = กดดันทอง (ขาลง)
RULES = [
    (GOLD + r".{0,45}?\b" + UP + r"\b", 3.0, "ราคาทองปรับขึ้น"),
    (GOLD + r".{0,45}?\b" + DOWN + r"\b", -3.0, "ราคาทองปรับลง"),
    (r"\b" + USD + r"\b.{0,35}?\b" + UP + r"\b", -2.0, "ดอลลาร์แข็งค่า กดดันทอง"),
    (r"\b" + USD + r"\b.{0,35}?\b" + DOWN + r"\b", 2.0, "ดอลลาร์อ่อนค่า หนุนทอง"),
    (r"\byields?\b.{0,30}?\b" + UP + r"\b", -2.0, "ผลตอบแทนพันธบัตรสูงขึ้น กดดันทอง"),
    (r"\byields?\b.{0,30}?\b" + DOWN + r"\b", 2.0, "ผลตอบแทนพันธบัตรลดลง หนุนทอง"),
    # --- ลดดอกเบี้ย / ผ่อนคลาย (ขยายให้จับข่าวการเมืองกดดันเฟดได้) ---
    (r"\b(?:rate cuts?|cuts? (?:interest )?rates?|dovish|easing|stimulus|pivot|lower rates?|rate reduction)\b", 2.2,
     "คาดลดดอกเบี้ย/ผ่อนคลายนโยบาย หนุนทอง"),
    (r"\b(?:push(?:es|ing)? for|demand(?:s|ing)?|call(?:s|ing)? for|pressure(?:s)? (?:for|to)|urge(?:s|ing)?).{0,30}\b(?:rate cut|lower rates?|easing|dovish)\b", 2.0,
     "แรงกดดันให้ลดดอกเบี้ย หนุนทอง"),
    (r"\b(?:trump|white house|administration).{0,40}\b(?:rate cut|lower rates?|fed|interest rate)\b", 1.8,
     "แรงกดดันการเมืองต่อเฟด หนุนทอง"),
    (r"\b(?:hawkish|rate hikes?|rate increases?|raises? (?:interest )?rates?|higher for longer|tightening)\b",
     -2.0, "ท่าทีเข้มงวด/ขึ้นดอกเบี้ย กดดันทอง"),
    (r"\bsafe[- ]haven(?!.{0,25}\b(?:fade|fades|wane|wanes|ease|eases|loses|dip|dips|outflows?)\b)", 2.0,
     "แรงซื้อสินทรัพย์ปลอดภัย (safe haven)"),
    (r"\bsafe[- ]haven.{0,25}\b(?:fade|fades|wane|wanes|ease|eases|loses|dip|dips|outflows?)\b", -2.0,
     "แรงซื้อ safe haven ลดลง"),
    (r"\b(?:risk[- ]off|flight to safety|market turmoil)\b", 1.0, "ตลาดหลีกเลี่ยงความเสี่ยง"),
    # --- ภูมิรัฐศาสตร์ (ขยายคำให้จับ missile / attack / threat ได้ดีขึ้น) ---
    (r"\b(?:war(?! of attrition)|missiles?|airstrikes?|air strikes?|invasion|attacks?|bombed|bomb threats?|"
     r"tensions?|conflict|(?<!de-)escalat\w*|hostilities|strikes? on|hypersonic|military (?:test|might|buildup))\b", 1.8,
     "ความเสี่ยงภูมิรัฐศาสตร์ หนุนทอง"),
    (r"\b(?:houthi|hezbollah|hamas|gaza|red sea|strait of hormuz|taiwan|north korea).{0,40}\b(?:attack|strike|threat|missile|escalat)\b", 1.8,
     "ความเสี่ยงภูมิรัฐศาสตร์ หนุนทอง"),
    (r"\b(?:russia|china|iran|israel).{0,30}\b(?:threat|threatens?|poses? a threat|military|missile|attack)\b", 1.5,
     "ความเสี่ยงภูมิรัฐศาสตร์ หนุนทอง"),
    (r"\b(?:ceasefire|cease-fire|peace (?:deal|talks?)|de-escalat\w*|truce|d[eé]tente)\b", -1.5,
     "ความตึงเครียดผ่อนคลาย ลดแรงซื้อ safe haven"),
    (r"\b(?:tariffs?|trade war|sanctions?)\b", 1.0, "ความไม่แน่นอนด้านการค้า/คว่ำบาตร"),
    (r"\b(?:strong(?:er)?|solid|robust|resilient|better-than-expected|beats?|tops?|upbeat|hot(?:ter)?)\b.{0,20}\b"
     + DATA + r"\b", -2.0, "ข้อมูลเศรษฐกิจแข็งแกร่ง หนุนดอลลาร์/ดอกเบี้ยสูง"),
    (r"\b(?:weak(?:er)?|soft(?:er)?|disappointing|misses?|worse-than-expected|slumps?|slows?|slowing|cools?|"
     r"contracts?|shrinks?)\b.{0,20}\b" + DATA + r"\b", 2.0, "ข้อมูลเศรษฐกิจอ่อนแอ เพิ่มโอกาสลดดอกเบี้ย"),
    (r"\b(?:jobs?|payrolls?|nfp|employment|gdp|retail sales|pmi)\b.{0,40}\b(?:more than expected|better than expected|"
     r"stronger than expected|above expectations?|above forecasts?|beats? (?:estimates|expectations|forecasts))\b|"
     r"\b(?:more|better|stronger)[- ]than[- ]expected\b.{0,20}\b(?:jobs?|payrolls?|employment|gdp|retail sales|pmi)\b",
     -2.0, "ข้อมูลเศรษฐกิจดีกว่าคาด หนุนดอลลาร์/ดอกเบี้ยสูง"),
    (r"\b(?:jobs?|payrolls?|nfp|employment|gdp|retail sales|pmi)\b.{0,40}\b(?:fewer than expected|less than expected|"
     r"worse than expected|weaker than expected|below expectations?|below forecasts?|misses? (?:estimates|expectations|forecasts))\b|"
     r"\b(?:fewer|less|worse|weaker)[- ]than[- ]expected\b.{0,20}\b(?:jobs?|payrolls?|employment|gdp|retail sales|pmi)\b",
     2.0, "ข้อมูลเศรษฐกิจแย่กว่าคาด เพิ่มโอกาสลดดอกเบี้ย"),
    (r"\brecession\b", 1.0, "ความกังวลเศรษฐกิจถดถอย"),
    (r"\binflation\b.{0,25}\b(?:cools?|eases?|slows?|falls?|fades?|softens?|lower|below)\b|"
     r"\b(?:cpi|pce)\b.{0,25}\b(?:cools?|eases?|softer|lower|below|misses?)\b", 1.5,
     "เงินเฟ้อชะลอ เพิ่มโอกาสลดดอกเบี้ย"),
    (r"\binflation\b.{0,25}\b(?:hotter|accelerates?|rises?|jumps?|surges?|higher|above|sticky|persistent)\b|"
     r"\b(?:cpi|pce)\b.{0,25}\b(?:hotter|accelerates?|rises?|jumps?|surges?|higher|above|beats?)\b", -1.0,
     "เงินเฟ้อร้อนแรง หนุนดอกเบี้ยสูง"),
    (r"\bcentral banks?\b.{0,30}\b(?:buy\w*|purchas\w*|accumulat\w*)\b|"
     r"\bgold\b.{0,20}\b(?:imports?|demand|buying|purchases)\b.{0,20}\b(?:record|surge\w*|rise\w*|jump\w*|strong\w*)\b",
     2.0, "ความต้องการทองจากธนาคารกลาง/จีน"),
    (r"\bgold\b.{0,20}\b(?:etf|funds?)\b.{0,20}\boutflows?\b|\boutflows?\b.{0,20}\bgold\b|"
     r"\bgold\b.{0,15}\bsell-?off\b", -2.0, "เงินไหลออกจากทอง"),
    (r"\b(?:bullish|upside|buy)\b.{0,25}\b(?:gold|xau|bullion)\b|"
     r"\b(?:gold|xau|bullion)\b.{0,25}\b(?:bullish|upside|buy)\b", 1.5, "นักวิเคราะห์มองบวกทอง"),
    (r"\b(?:bearish|downside|sell)\b.{0,25}\b(?:gold|xau|bullion)\b|"
     r"\b(?:gold|xau|bullion)\b.{0,25}\b(?:bearish|downside)\b", -1.5, "นักวิเคราะห์มองลบทอง"),
]
_RULES = [(re.compile(p, re.I), w, r) for p, w, r in RULES]


def analyze(title: str, summary: str = ""):
    """ประเมินทิศทางต่อราคาทอง -> (bull|bear|neutral, คะแนน, ความแรง 1-3, เหตุผล[])"""
    summary = TAG_RE.sub(" ", summary or "")
    total, hits = 0.0, []
    for rx, w, reason in _RULES:
        if rx.search(title):
            total += w
            hits.append((abs(w), reason))
        elif rx.search(summary):          # เจอในสรุปข่าว นับครึ่งน้ำหนัก
            total += w * 0.5
            hits.append((abs(w) * 0.5, reason))
    total = max(-6.0, min(6.0, total))
    hits.sort(key=lambda x: -x[0])
    reasons = []
    for _, r in hits:
        if r not in reasons:
            reasons.append(r)
    sent = "bull" if total >= 1.2 else "bear" if total <= -1.2 else "neutral"
    a = abs(total)
    strength = 3 if a >= 3.5 else 2 if a >= 2.0 else 1
    return sent, round(total, 1), strength, reasons[:3]
# ---- SENTIMENT END ----


app = FastAPI(title="XAUUSD News Dashboard")
_cache = {"t": 0.0, "items": [], "status": {}}
_th_cache: dict[str, str] = {}   # พาดหัว EN -> TH
_lock = asyncio.Lock()


def score(text: str) -> int:
    t = " " + text.lower() + " "
    hit = [k for k in KEYWORDS if k in t]
    if not hit:
        return 0
    return len(hit) + 3 * sum(1 for k in HIGH if k in t)


# ---------- แปลไทย ----------
# โหมดคุณภาพสูง: ตั้งตัวแปรสภาพแวดล้อม ANTHROPIC_API_KEY เพื่อให้ Claude แปลพาดหัวข่าวการเงินเป็นไทยแบบเป็นธรรมชาติ
# ถ้าไม่ตั้ง หรือเรียกไม่สำเร็จ จะ fallback ไปใช้ Google Translate (มีตัวช่วยปรับคำศัพท์การเงินก่อนแปล)
ANTHROPIC_KEY = os.getenv("ANTHROPIC_API_KEY", "")
TRANSLATE_MODEL = os.getenv("TRANSLATE_MODEL", "claude-haiku-5-5")

SYSTEM_TH = """You are a Thai financial-news editor translating English headlines for Thai gold (XAUUSD) traders.
Input: a JSON array of English headlines. Output: ONLY a JSON array of Thai strings, same length and same order. No markdown, no commentary.

Style:
- Natural, concise Thai news-headline style, as a Thai business-news editor would write it. NOT word-for-word. Rephrase idioms by meaning.
- Keep numbers, prices and tickers exactly. Keep these in English: CPI, PCE, GDP, NFP, FOMC, ETF, DXY, XAUUSD, PMI, ISM, OPEC.
- Transliterate well-known names (Trump=ทรัมป์, Powell=พาวเวลล์, Putin=ปูติน, Xi=สี จิ้นผิง, Fed=เฟด); keep other names/organisations in English if unsure.
- Keep trailing analyst/bank attributions like "- ING", "- MUFG", "- Commerzbank" as is.
- If a headline is a statement, write a statement; if a question, keep it a question.

Glossary: gold=ทองคำ, bullion=ทองคำแท่ง, safe haven=สินทรัพย์ปลอดภัย, rate cut=ลดอัตราดอกเบี้ย, rate hike=ขึ้นอัตราดอกเบี้ย,
hawkish=ท่าทีเข้มงวด, dovish=ท่าทีผ่อนคลาย, yields=อัตราผลตอบแทนพันธบัตร, nonfarm payrolls=ตัวเลขจ้างงานนอกภาคเกษตร (NFP),
jobs report=รายงานการจ้างงาน, unemployment rate=อัตราว่างงาน, inflation=เงินเฟ้อ, tariffs=ภาษีนำเข้า, sanctions=มาตรการคว่ำบาตร,
ceasefire=หยุดยิง, detente=การผ่อนคลายความตึงเครียด, midterms=การเลือกตั้งกลางเทอม, risk-off=ตลาดเลี่ยงความเสี่ยง,
risk-on=ตลาดกล้าเสี่ยง, rally=พุ่งขึ้น/ปรับตัวขึ้น, slump=ร่วง, "on pace for a weekly drop"=ทิศทางปรับลงรายสัปดาห์,
"hotter than expected"=สูงกว่าที่คาด, "caps upside"=จำกัดการปรับขึ้น, central bank=ธนาคารกลาง, Wall Street=วอลล์สตรีท.
Currency headlines: Australian Dollar=ดอลลาร์ออสเตรเลีย, Canadian Dollar=ดอลลาร์แคนาดา, New Zealand Dollar=ดอลลาร์นิวซีแลนด์,
Euro=ยูโร, Pound/Sterling=ปอนด์, Yen=เยน, Swiss Franc=ฟรังก์สวิส, US Dollar=ดอลลาร์สหรัฐ.

Example: "Oil on pace for sharp weekly drop amid post-midterms hopes for Iran war detente"
-> "น้ำมันมีแนวโน้มดิ่งแรงรายสัปดาห์ หลังตลาดหวังสงครามอิหร่านคลี่คลายหลังเลือกตั้งกลางเทอม"
"""

# ปรับถ้อยคำอังกฤษที่ Google แปลเพี้ยนบ่อย ให้เป็นคำที่แปลได้ตรงขึ้น (ใช้เฉพาะโหมด fallback)
PRE_SUB = [
    (r"\bd[eé]tente\b", "easing of tensions"),
    (r"\bon pace for\b", "set for"),
    (r"\bnon-?farm payrolls?\b", "nonfarm employment (NFP)"),
    (r"\bpayrolls?\b", "employment figures"),
    (r"\bhawkish\b", "tight-policy stance"),
    (r"\bdovish\b", "easing-policy stance"),
    (r"\bsafe[- ]haven\b(?! asset)", "safe-haven asset"),
    (r"\brisk[- ]off\b", "risk aversion"),
    (r"\brisk[- ]on\b", "risk appetite"),
    (r"(?<!bond )(?<!treasury )\byields\b", "bond yields"),
    (r"(?<!bond )(?<!treasury )\byield\b", "bond yield"),
    (r"\bmidterms?\b", "midterm elections"),
]
_PRE_SUB = [(re.compile(p, re.I), r) for p, r in PRE_SUB]
_engine = {"name": "google"}


def _pre(text: str) -> str:
    for rx, rep in _PRE_SUB:
        text = rx.sub(rep, text)
    return text.replace("’", "'").replace("‘", "'")


async def translate_google_one(client: httpx.AsyncClient, sem: asyncio.Semaphore, text: str):
    if text in _th_cache:
        return
    async with sem:
        try:
            r = await client.get(
                "https://translate.googleapis.com/translate_a/single",
                params={"client": "gtx", "sl": "en", "tl": "th", "dt": "t", "q": _pre(text)},
                timeout=10,
            )
            r.raise_for_status()
            th = "".join(seg[0] for seg in r.json()[0] if seg and seg[0])
            if th:
                _th_cache[text] = th
        except Exception:
            pass  # แปลไม่สำเร็จ -> แสดงภาษาอังกฤษอย่างเดียว


async def translate_claude(client: httpx.AsyncClient, sem: asyncio.Semaphore, chunk: list):
    async with sem:
        try:
            r = await client.post(
                "https://api.anthropic.com/v1/messages",
                headers={"x-api-key": ANTHROPIC_KEY, "anthropic-version": "2023-06-01",
                         "content-type": "application/json"},
                json={"model": TRANSLATE_MODEL, "max_tokens": 4000,
                      "system": SYSTEM_TH,
                      "messages": [{"role": "user", "content": json.dumps(chunk, ensure_ascii=False)}]},
                timeout=60,
            )
            r.raise_for_status()
            text = r.json()["content"][0]["text"]
            arr = json.loads(text[text.index("["): text.rindex("]") + 1])
            if isinstance(arr, list) and len(arr) == len(chunk):
                for en, th in zip(chunk, arr):
                    if isinstance(th, str) and th.strip():
                        _th_cache[en] = th.strip()
                        _engine["name"] = "claude"
        except Exception as ex:
            print("[translate] Claude แปลไม่สำเร็จ -> ใช้ Google แทน:", type(ex).__name__, str(ex)[:120])


async def translate_all(titles):
    need = [t for t in dict.fromkeys(titles) if t not in _th_cache]
    if not need:
        return
    async with httpx.AsyncClient(headers={"User-Agent": UA}) as client:
        if ANTHROPIC_KEY:
            sem = asyncio.Semaphore(3)
            chunks = [need[i:i + 25] for i in range(0, len(need), 25)]
            await asyncio.gather(*[translate_claude(client, sem, c) for c in chunks])
            need = [t for t in need if t not in _th_cache]   # ที่เหลือใช้ Google
        if need:
            sem = asyncio.Semaphore(8)
            await asyncio.gather(*[translate_google_one(client, sem, t) for t in need])


async def fetch_one(client: httpx.AsyncClient, name: str, url: str):
    try:
        r = await client.get(url, timeout=12, follow_redirects=True)
        r.raise_for_status()
        feed = feedparser.parse(r.content)
        out = []
        for e in feed.entries[:60]:
            title = (e.get("title") or "").strip()
            summ = e.get("summary") or ""
            s = score(title + " " + summ)
            if not title or (s == 0 and name not in OFFICIAL):
                continue
            if name in OFFICIAL:
                s = max(s, 4)
            ts = e.get("published_parsed") or e.get("updated_parsed")
            epoch = calendar.timegm(ts) if ts else int(time.time())
            if time.time() - epoch > (12 if name in OFFICIAL else MAX_AGE_HOURS) * 3600:   # ตัดข่าวเก่า
                continue
            low = " " + title.lower() + " "
            sent, sscore, sstrength, reasons = analyze(title, summ)
            out.append({
                "sent": sent, "sscore": sscore, "sstrength": sstrength, "reasons": reasons,
                "source": name, "title": title, "link": e.get("link", ""),
                "time": epoch, "score": s,
                "hot": any(k in low for k in HIGH) or name in OFFICIAL, "official": name in OFFICIAL,
                "war": any(k in low for k in WAR),
            })
        return name, out, "ok"
    except Exception as ex:  # noqa
        return name, [], f"{type(ex).__name__}: {str(ex)[:60]}"


async def refresh():
    async with httpx.AsyncClient(headers={"User-Agent": UA}) as client:
        res = await asyncio.gather(*[fetch_one(client, n, u) for n, u in FEEDS.items()])
    items, status, seen = [], {}, set()
    for name, lst, st in res:
        status[name] = {"state": st, "count": len(lst)}
        for it in lst:
            key = it["title"].lower()[:80]
            if key in seen:
                continue
            seen.add(key)
            items.append(it)
    items.sort(key=lambda x: x["time"], reverse=True)
    items = cluster(items)[:MAX_ITEMS]
    if TRANSLATE:
        await translate_all([i["title"] for i in items])
    for i in items:
        i["title_th"] = _th_cache.get(i["title"])
    if not items and _cache["items"] and all(v["state"] != "ok" for v in status.values()):
        items = _cache["items"]          # ดึงไม่ได้ทุกแหล่ง -> คงข่าวเดิมไว้
    _cache.update(t=time.time(), items=items, status=status)


# ---- USD CALENDAR START ----
# ข่าวหลัก USD ที่กระทบ XAUUSD: ตารางเวลา=Forex Factory JSON, ค่าจริง=หน้า FF (ถ้าอ่านได้), ไม่มีข้อมูลตัวอย่าง
from datetime import timedelta
from html import unescape
BKK = timezone(timedelta(hours=7))
FF_JSONS = ["https://nfs.faireconomy.media/ff_calendar_thisweek.json"]   # ฟีดนี้จำกัดความถี่เข้ม: ห้ามยิงถี่
FF_HTML = "https://www.forexfactory.com/calendar?week=this"
FF_NEXT = "https://nfs.faireconomy.media/ff_calendar_nextweek.json"
# แหล่งสำรองเมื่อ FF โดน 429 — PipAtlas รวม actual บางส่วนแล้ว
ALT_CAL = "https://pipatlas.com/api/calendar"
BIQUOTE_CAL = "https://biquote.io/api/calendar?countries=US"  # มี actual/forecast/previous ฟรี ไม่ต้องใช้คีย์
FF_COOKIE = os.getenv("FF_COOKIE", "")     # ถ้า FF บล็อก ให้คัดลอก Cookie จากเบราว์เซอร์มาใส่
CAL_TTL = 900                # ดึงทุก 15 นาที (ลดโอกาสโดน rate limit)
CAL_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "ff_cache.json")
THEMES = {"infl": "เงินเฟ้อ", "labor": "แรงงาน", "fed": "เฟด/นโยบาย", "growth": "เศรษฐกิจ/บริโภค", "rates": "พันธบัตร/ประมูล", "other": "อื่นๆ"}
# (regex, หัวข้อ, น้ำหนัก, usd_sign)  usd_sign +1 = ตัวเลขสูงกว่าคาด -> ดอลลาร์/ดอกเบี้ยหนุน -> ทองลบ ; -1 = กลับด้าน
# น้ำหนัก 0 = ไม่มีตัวเลขให้ประเมิน (คำพูด/ประมูล) แสดงเป็นความเสี่ยงผันผวนเท่านั้น
CAL_RULES = [
    (r"\b(core )?(cpi|ppi|pce)\b|pce price", "infl", 3, 1),
    (r"non-?farm|\bnfp\b", "labor", 3, 1),
    (r"unemployment rate", "labor", 3, -1),
    (r"unemployment claims|jobless", "labor", 2, -1),
    (r"average hourly earnings|employment cost", "labor", 2, 1),
    (r"\badp\b|jolts|job openings", "labor", 1.5, 1),
    (r"federal funds rate|fomc (statement|economic)", "fed", 3, 1),
    (r"fomc|fed chair|powell|minutes|beige book|speaks", "fed", 0, 1),
    (r"retail sales|\bgdp\b|\bism\b|\bpmi\b|durable goods|industrial production", "growth", 2, 1),
    (r"consumer (sentiment|confidence)|home sales|housing starts|building permits", "growth", 1, 1),
    (r"auction", "rates", 0, 1),
]
_CAL_RULES = [(re.compile(p, re.I), t, w, s) for p, t, w, s in CAL_RULES]
_cal = {"t": 0.0, "raw": [], "ok_t": 0, "local_mt": 0, "next_t": 0, "busy": False, "status": {"schedule": "–", "actuals": "–", "stale": False, "partial": False}}


def _num(s):
    s = str(s or "").strip()
    m = None if (not s or "|" in s) else re.match(r"(-?\d+(?:\.\d+)?)\s*([%KMBT]?)", s)
    if not m:
        return None
    mult = {"K": 1e3, "M": 1e6, "B": 1e9, "T": 1e12}.get(m.group(2), 1)
    return float(m.group(1)) * mult, m.group(2) == "%"


def surprise(actual, forecast):
    """ความแปลกใจของตัวเลข -1..+1 (บวก = จริงสูงกว่าคาด) ; None = ประเมินไม่ได้"""
    a, f = _num(actual), _num(forecast)
    if not a or not f:
        return None
    d = a[0] - f[0]
    if d == 0:
        return 0.0
    k = min(1.0, abs(d) / 0.2) if a[1] else min(1.0, abs(d) / max(abs(f[0]), 1e-9) / 0.05)
    return k if d > 0 else -k


def build_events(raw, now):
    out, nxt = [], False
    for e in raw:
        if e["impact"] not in ("High", "Medium"):
            continue                                       # เฉพาะกล่องส้ม/แดง
        th, w, sg = next(((t, w, s) for rx, t, w, s in _CAL_RULES if rx.search(e["title"])), ("other", 0, 1))
        sp = surprise(e["actual"], e["forecast"]) if w else None
        score = round(-sg * sp * w, 2) if sp is not None else 0.0
        released = bool(str(e["actual"] or "").strip())
        status = "released" if released else ("upcoming" if e["ts"] > now else "pending")
        res = "info" if not w else (("flat" if sp == 0 else "bull" if score > 0 else "bear") if sp is not None else ("none" if released else "wait"))
        is_next = False
        if status == "upcoming" and not nxt and e["impact"] in ("High", "Medium"):
            is_next = nxt = True
        out.append({**e, "theme": th, "theme_th": THEMES[th], "weight": w, "score": score,
                    "status": status, "res": res, "next": is_next})
    return out


def _decay(e, now):
    hl = 36 if e["weight"] >= 3 else 24 if e["weight"] >= 2 else 12   # ข่าวสำคัญ (CPI/NFP/เฟด) ค้างนานกว่าข่าวรอง
    return e["score"] * 0.5 ** (max(0, now - e["ts"]) / 3600 / hl)


def combine(events, items, now, mkt_n=None):
    rel = [e for e in events if e["status"] == "released" and now - e["ts"] < 96 * 3600 and e["res"] in ("bull", "bear", "flat")]
    cal_n = max(-1, min(1, sum(_decay(e, now) for e in rel) / 6)) * 100
    b = r = 0.0
    for i in items:
        age = (now - i["time"]) / 3600
        if age > MAX_AGE_HOURS or i["sent"] == "neutral":
            continue
        w = abs(i["sscore"]) * 0.5 ** (age / (MAX_AGE_HOURS / 2)) * (1 + 0.15 * min(3, i.get("dups", 0)))
        if i["sent"] == "bull":
            b += w
        else:
            r += w
    news_n = (b - r) / (b + r) * 100 if b + r else 0.0
    parts = {"news": (news_n, 0.30)}                       # ใช้ส่วนที่มีข้อมูล แล้วปรับน้ำหนักรวมเป็น 100%
    if rel:
        parts["cal"] = (cal_n, 0.40)
    if mkt_n is not None:
        parts["mkt"] = (mkt_n, 0.30)
    tw = sum(w for _, w in parts.values())
    total = sum(v * w for v, w in parts.values()) / tw
    wn = {k: round(w / tw, 2) for k, (v, w) in parts.items()}
    verdict = "bull" if total >= 20 else "bear" if total <= -20 else "neutral"
    strong = [v for v, _ in parts.values() if abs(v) >= 15]
    agree = ("agree" if all(x > 0 for x in strong) or all(x < 0 for x in strong) else "conflict") if len(strong) >= 2 else "mixed"
    conf = "high" if (agree == "agree" and abs(total) >= 40) else "low" if agree == "conflict" or abs(total) < 20 else "mid"
    hi = [e for e in events if e["impact"] == "High"]
    lock = next((e for e in hi if e["ts"] - 1800 <= now <= e["ts"] + 900), None)   # 30 นาทีก่อน – 15 นาทีหลัง
    return {"cal": round(cal_n), "news": round(news_n), "mkt": None if mkt_n is None else round(mkt_n), "w": wn,
            "total": round(total), "verdict": verdict, "agree": agree, "conf": conf, "has_cal": bool(rel),
            "lock": lock["title"] if lock else None, "lock_ts": lock["ts"] if lock else None}


def theme_summary(events, now):
    out = {}
    for k, name in THEMES.items():
        ev = [e for e in events if e["theme"] == k]
        rel = [e for e in ev if e["status"] == "released"]
        sc = sum(_decay(e, now) for e in rel if e["res"] in ("bull", "bear", "flat"))
        out[k] = {"name": name, "score": round(sc, 1), "released": len(rel),
                  "upcoming": sum(1 for e in ev if e["status"] != "released"),
                  "res": "bull" if sc >= 0.75 else "bear" if sc <= -0.75 else "neutral"}
    return out


def _cell(row, cls):
    m = re.search(r'class="[^"]*\b%s\b[^"]*"[^>]*>(.*?)</(?:td|span)>' % cls, row, re.S)
    return re.sub(r"\s+", " ", TAG_RE.sub("", m.group(1))).strip() if m else ""


def parse_ff_html(html):
    rows = []
    for row in re.findall(r"<tr[^>]*calendar__row[^>]*>(.*?)</tr>", html, re.S):
        title = _cell(row, "calendar__event-title")
        if title and _cell(row, "calendar__currency") == "USD":
            rows.append({"title": title, "actual": _cell(row, "calendar__actual"),
                         "forecast": _cell(row, "calendar__forecast"), "previous": _cell(row, "calendar__previous")})
    return rows


def merge_actuals(raw, rows):
    used = set()
    for e in raw:
        for n, rw in enumerate(rows):
            if n not in used and rw["title"].lower() == e["title"].lower():
                used.add(n)
                for k in ("actual", "forecast", "previous"):
                    if rw[k] and not e.get(k):
                        e[k] = rw[k]
                break


def _fmt_cal_num(v, unit=None):
    """แปลงค่าตัวเลขจาก API ให้เป็นข้อความแสดงในตาราง"""
    if v is None or v == "":
        return ""
    if isinstance(v, str):
        return v.strip()
    try:
        x = float(v)
    except (TypeError, ValueError):
        return str(v)
    u = (unit or "").lower()
    if u in ("percent", "percentage", "%"):
        return f"{x:.1f}%"
    if abs(x) >= 1000:
        return f"{x:,.0f}"
    if abs(x - int(x)) < 1e-9:
        return str(int(x))
    return f"{x:.1f}".rstrip("0").rstrip(".")


def _norm_title(s):
    s = re.sub(r"[^a-z0-9]+", " ", (s or "").lower()).strip()
    s = s.replace("mom", "m m").replace("yoy", "y y")
    return s


async def fetch_biquote_actuals(client):
    """ดึงปฏิทินจาก biquote (มี actual) แล้วแปลงเป็นแถวสำหรับ merge"""
    r = await _get(client, BIQUOTE_CAL, timeout=15)
    r.raise_for_status()
    data = r.json()
    if not isinstance(data, list):
        return []
    rows = []
    for e in data:
        name = e.get("name") or e.get("title") or ""
        if not name:
            continue
        unit = e.get("unit")
        rows.append({
            "title": name,
            "actual": _fmt_cal_num(e.get("actual"), unit),
            "forecast": _fmt_cal_num(e.get("forecast"), unit),
            "previous": _fmt_cal_num(e.get("previous"), unit),
            "ts": None,
        })
        # เก็บ ts ถ้ามี
        try:
            if e.get("time"):
                rows[-1]["ts"] = datetime.fromisoformat(e["time"].replace("Z", "+00:00")).timestamp()
        except Exception:
            pass
    return rows


def merge_actuals_fuzzy(raw, rows):
    """จับคู่ชื่อข่าวแบบยืดหยุ่น เพื่อเติม actual จาก biquote"""
    if not rows:
        return 0
    filled = 0
    used = set()
    for e in raw:
        if e.get("actual"):
            continue
        et = _norm_title(e.get("title", ""))
        if not et:
            continue
        best_i, best_score = None, 0
        for i, rw in enumerate(rows):
            if i in used:
                continue
            rt = _norm_title(rw.get("title", ""))
            if not rt:
                continue
            # คะแนนความเหมือนแบบง่าย
            if et == rt:
                score = 100
            elif et in rt or rt in et:
                score = 80
            else:
                ew, rw_ = set(et.split()), set(rt.split())
                if not ew or not rw_:
                    continue
                score = int(100 * len(ew & rw_) / max(len(ew), len(rw_)))
            # ใกล้เวลา ±2 ชม. โบนัส
            if score >= 50 and e.get("ts") and rw.get("ts"):
                if abs(e["ts"] - rw["ts"]) <= 7200:
                    score += 10
            if score > best_score and score >= 60:
                best_score, best_i = score, i
        if best_i is not None:
            used.add(best_i)
            rw = rows[best_i]
            for k in ("actual", "forecast", "previous"):
                if rw.get(k) and not e.get(k):
                    e[k] = rw[k]
            if rw.get("actual"):
                filled += 1
    return filled


def _load_cal():
    try:
        with open(CAL_FILE, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {"raw": []}


_bg = set()


def _save_cal(raw, ok_t):
    try:
        tmp = CAL_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"raw": raw, "ok_t": ok_t}, f, ensure_ascii=False)
        os.replace(tmp, CAL_FILE)           # เขียนแบบอะตอมมิก ไฟล์แคชไม่เสียถ้าดับกลางคัน
    except Exception:
        pass


LOG_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "ff_fetch.log")


def _log(msg):
    """บันทึกสาเหตุที่ดึง FF ไม่ได้ลงไฟล์ ff_fetch.log (ไว้ไล่หาต้นเหตุ)"""
    try:
        if os.path.exists(LOG_FILE) and os.path.getsize(LOG_FILE) > 200_000:
            os.replace(LOG_FILE, LOG_FILE + ".old")
        with open(LOG_FILE, "a", encoding="utf-8") as f:
            f.write(f"{datetime.now(BKK):%Y-%m-%d %H:%M:%S} {msg}\n")
    except Exception:
        pass
    print("[calendar]", msg)


LOCAL_JSON = os.path.join(os.path.dirname(os.path.abspath(__file__)), "ff_calendar_thisweek.json")


def _parse_ff_json(data):
    return [{"title": e["title"], "ts": datetime.fromisoformat(e["date"]).timestamp(),
             "impact": e.get("impact", ""), "forecast": e.get("forecast", ""),
             "previous": e.get("previous", ""), "actual": e.get("actual", "")}
            for e in data if e.get("country") == "USD"]


def _parse_pipatlas(data):
    """แปลง JSON จาก pipatlas.com/api/calendar -> รูปแบบเดียวกับ FF"""
    out = []
    for e in data.get("events") or []:
        if (e.get("currency") or "").upper() != "USD":
            continue
        impact = e.get("impact") or ""
        if impact not in ("High", "Medium", "Low", "Holiday"):
            impact = {"high": "High", "medium": "Medium", "low": "Low", "holiday": "Holiday"}.get(str(impact).lower(), impact)
        try:
            ts = datetime.fromisoformat(e["date"].replace("Z", "+00:00")).timestamp()
        except Exception:
            continue
        out.append({"title": e.get("name") or e.get("title") or "",
                    "ts": ts, "impact": impact,
                    "forecast": e.get("forecast") or "", "previous": e.get("previous") or "",
                    "actual": e.get("actual") or ""})
    out.sort(key=lambda x: x["ts"])
    return out


LOCAL_HTML = os.path.join(os.path.dirname(os.path.abspath(__file__)), "ff_calendar.html")
FF_HTML_TZ = float(os.getenv("FF_HTML_TZ", "7"))   # โซนเวลาที่หน้า FF แสดงให้คุณ (UTC+?) ของคุณคือเวลาไทย = 7
_IMP = {"red": "High", "ora": "Medium", "yel": "Low", "gra": "Holiday"}
_MON = {m: i for i, m in enumerate("Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split(), 1)}


def _td(body, cls):
    m = re.search(r"<td[^>]*\b%s\b[^>]*>(.*?)</td>" % cls, body, re.S)
    return re.sub(r"\s+", " ", unescape(TAG_RE.sub("", m.group(1)))).strip() if m else ""


def _parse_ff_page(html, now=None):
    """อ่านหน้า forexfactory.com/calendar ที่เซฟไว้ -> ข่าว USD พร้อมวัน/เวลา/ผลจริง (เวลาตามโซน FF_HTML_TZ)"""
    now = now or time.time()
    tz = timezone(timedelta(hours=FF_HTML_TZ))
    today = datetime.fromtimestamp(now, tz).date()
    day, last_t, out = None, None, []
    for attrs, body in re.findall(r"<tr([^>]*calendar__row[^>]*)>(.*?)</tr>", html, re.S):
        dtxt = _td(body, "calendar__date") or (re.sub(r"\s+", " ", unescape(TAG_RE.sub(" ", body))) if "day-breaker" in attrs else "")
        m = re.search(r"(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*\.?\s*(\d{1,2})", dtxt)
        if m:
            try:
                cands = [datetime(y, _MON[m.group(1)], int(m.group(2))).date() for y in (today.year - 1, today.year, today.year + 1)]
                day, last_t = min(cands, key=lambda d: abs((d - today).days)), None
            except ValueError:
                pass
        title = _cell(body, "calendar__event-title")
        if not title or day is None or _td(body, "calendar__currency") != "USD":
            continue
        tt = _td(body, "calendar__time")
        if tt:                                          # ช่องเวลาว่าง = เวลาเดียวกับแถวก่อนหน้า
            mt = re.match(r"(\d{1,2}):(\d{2})\s*([ap]m)?", tt, re.I)
            last_t = (int(mt.group(1)), int(mt.group(2)), (mt.group(3) or "").lower()) if mt else "x"
        if last_t in (None, "x"):                       # All Day / Tentative ฯลฯ ไม่มีเวลาแน่นอน -> ข้าม
            continue
        h, mi, ap = last_t
        if ap:
            h = h % 12 + (12 if ap == "pm" else 0)
        im = re.search(r"icon--ff-impact-(\w+)", body)
        out.append({"title": title, "ts": datetime(day.year, day.month, day.day, h, mi, tzinfo=tz).timestamp(),
                    "impact": _IMP.get(im.group(1), "") if im else "", "actual": _td(body, "calendar__actual"),
                    "forecast": _td(body, "calendar__forecast"), "previous": _td(body, "calendar__previous")})
    return out


def _local_mtime():
    ts = [os.path.getmtime(p) for p in (LOCAL_HTML, LOCAL_JSON) if os.path.exists(p)]
    return max(ts) if ts else 0


def _read_local():
    """ทางสำรอง: ไฟล์ที่คุณเซฟเอง (ff_calendar.html หรือ ff_calendar_thisweek.json) ใช้ไฟล์ที่ใหม่กว่าและอ่านได้"""
    for path in sorted((p for p in (LOCAL_HTML, LOCAL_JSON) if os.path.exists(p)), key=os.path.getmtime, reverse=True):
        try:
            mt = os.path.getmtime(path)
            if time.time() - mt > 8 * 86400:
                continue
            with open(path, encoding="utf-8", errors="ignore") as f:
                txt = f.read()
            raw = _parse_ff_page(txt) if path.endswith(".html") else _parse_ff_json(json.loads(txt))
            raw.sort(key=lambda x: x["ts"])
            _log(f"อ่านไฟล์ {os.path.basename(path)}: ข่าว USD {len(raw)} รายการ" +
                 (f" · ข่าวแรก {raw[0]['title']} {datetime.fromtimestamp(raw[0]['ts'], BKK):%a %d %H:%M} (เวลาไทย)" if raw else ""))
            if raw:
                return raw, mt, os.path.basename(path)
        except Exception as ex:
            _log(f"อ่านไฟล์ {path} ไม่ได้: {ex}")
    return [], 0, ""


def load_local_now():
    raw, mt, name = _read_local()
    if not raw:
        return False
    oldmap = {_key(o): o for o in _cal["raw"]}
    for e in raw:
        o = oldmap.get(_key(e))
        if o:
            for k in ("actual", "forecast", "previous"):
                e[k] = e[k] or o.get(k, "")
    st = dict(_cal["status"], local=True, local_t=mt, local_name=name, stale=False, partial=False)
    _save_cal(raw, mt)
    _cal.update(raw=raw, ok_t=mt, status=st)
    return True


class _HTTPErr(Exception):
    def __init__(self, code):
        super().__init__(f"HTTP {code}")
        self.response = type("R", (), {"status_code": code})


class _R:
    def __init__(self, text, code):
        self.text, self.status_code = text, code

    def json(self):
        return json.loads(self.text)

    def raise_for_status(self):
        if self.status_code >= 400:
            raise _HTTPErr(self.status_code)


async def _fallback_get(url, headers):
    """ตัวดึงสำรองที่ TLS เหมือนเบราว์เซอร์/ระบบมากกว่า httpx: curl_cffi (ถ้าติดตั้ง) -> curl ของเครื่อง"""
    h = {k: v for k, v in (headers or {}).items() if k.lower() not in ("host", "accept-encoding", "connection", "content-length")}
    try:
        from curl_cffi import requests as cr          # pip install curl_cffi  (ปลอมลายนิ้วมือ TLS เป็น Chrome)
        hh = {k: v for k, v in h.items() if k.lower() != "user-agent"}
        r = await asyncio.to_thread(lambda: cr.get(url, headers=hh, impersonate="chrome", timeout=20))
        return _R(r.text, r.status_code)
    except ImportError:
        pass
    cmd = ["curl", "-sS", "-L", "--compressed", "--max-time", "20", "-w", "\n%{http_code}"]
    for k, v in h.items():
        cmd += ["-H", f"{k}: {v}"]
    pr = await asyncio.create_subprocess_exec(*cmd, url, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
    out, err = await pr.communicate()
    if pr.returncode != 0:
        raise RuntimeError("curl: " + err.decode("utf-8", "ignore").strip()[:140])
    body, _, code = out.decode("utf-8", "ignore").rstrip().rpartition("\n")
    return _R(body, int(code or 0))


async def _get(c, url, **kw):
    """httpx -> httpx แบบ IPv4 -> curl_cffi/curl  (ลองทีละชั้น ทุกครั้งที่พลาดจะลงใน ff_fetch.log)"""
    try:
        return await c.get(url, **kw)
    except httpx.HTTPError as ex:
        first = ex
        _log(f"{url} httpx พลาด: {_err(ex)} {str(ex)[:140]}")
    if isinstance(first, (httpx.ConnectError, httpx.ConnectTimeout)):
        try:
            async with httpx.AsyncClient(headers=c.headers, transport=httpx.AsyncHTTPTransport(local_address="0.0.0.0")) as c4:
                return await c4.get(url, **kw)
        except httpx.HTTPError as ex:
            _log(f"{url} IPv4 ก็พลาด: {_err(ex)} {str(ex)[:140]}")
    try:
        r = await _fallback_get(url, {**dict(c.headers), **(kw.get("headers") or {})})
        _log(f"{url} ดึงได้ด้วยตัวสำรอง (curl) HTTP {r.status_code}")
        return r
    except Exception as ex2:
        _log(f"{url} ตัวสำรองก็พลาด: {str(ex2)[:140]}")
    raise first


def _err(ex):
    code = getattr(getattr(ex, "response", None), "status_code", None)
    return f"HTTP {code}" if code else type(ex).__name__


def _key(e):
    return (e["title"], e["ts"])


async def refresh_cal():
    if _cal["busy"]:
        return
    _cal["busy"] = True
    try:
        st = {"schedule": "ok", "actuals": "ok", "stale": False, "partial": False, "detail": ""}
        raw = []
        hit_429 = False
        async with httpx.AsyncClient(headers={"User-Agent": UA, "Accept": "application/json,text/html,*/*", "Accept-Language": "en-US,en;q=0.9"}) as c:
            for url in FF_JSONS:                           # ลอง FF ก่อน
                try:
                    r = await _get(c, url, timeout=15)
                    r.raise_for_status()
                    raw = _parse_ff_json(r.json())
                    raw.sort(key=lambda x: x["ts"])
                    st["schedule"] = "ok"
                    st["source"] = "ForexFactory"
                    break
                except Exception as ex:
                    st["schedule"] = _err(ex)
                    st["detail"] = str(ex)[:120]
                    hit_429 = hit_429 or "429" in st["schedule"]
                    _log(f"ตาราง {url} -> {_err(ex)} {str(ex)[:160]}")
                    raw = []
                    await asyncio.sleep(2)
            # FF ล้ม → ลอง PipAtlas (มี actual บางส่วน + ไม่โดน rate limit เดียวกับ FF)
            if not raw:
                try:
                    r = await _get(c, ALT_CAL, timeout=15)
                    r.raise_for_status()
                    raw = _parse_pipatlas(r.json())
                    if raw:
                        st["schedule"] = "ok"
                        st["source"] = "PipAtlas"
                        st["actuals"] = "ok"   # pipatlas รวมค่าจริงบางส่วนมาแล้ว
                        _log(f"ใช้ PipAtlas สำรอง: ข่าว USD {len(raw)} รายการ")
                except Exception as ex:
                    st["detail"] = (st.get("detail") or "") + " | PipAtlas: " + _err(ex)
                    _log(f"PipAtlas สำรอง -> {_err(ex)} {str(ex)[:140]}")
            if raw and st.get("source") == "ForexFactory" and time.time() - _cal["next_t"] > 6 * 3600:
                try:
                    r = await _get(c, FF_NEXT, timeout=15)
                    r.raise_for_status()
                    have = {_key(e) for e in raw}
                    raw += [e for e in _parse_ff_json(r.json()) if _key(e) not in have]
                    raw.sort(key=lambda x: x["ts"])
                    _cal["next_t"] = time.time()
                except Exception as ex:
                    _cal["next_t"] = time.time() - 6 * 3600 + 1800
                    _log(f"ตารางสัปดาห์หน้า -> {_err(ex)} {str(ex)[:140]}")
            if not raw:
                raw, mt, name = _read_local()
                if raw:
                    st["local"], st["local_t"], st["local_name"] = True, mt, name
                    _log(f"ออนไลน์ดึงไม่ได้ -> ใช้ไฟล์ {name} ที่เซฟเอง")
            # เติมค่าจริง (actual): ลอง FF HTML ก่อน แล้วตามด้วย biquote (มี actual ชัดเจน)
            if raw:
                got_act = 0
                if not hit_429:
                    try:
                        r = await _get(c, FF_HTML, headers={"Cookie": FF_COOKIE} if FF_COOKIE else {}, timeout=15, follow_redirects=True)
                        r.raise_for_status()
                        rows = parse_ff_html(r.text)
                        merge_actuals(raw, rows)
                        got_act = sum(1 for e in raw if e.get("actual"))
                    except Exception as ex:
                        _log(f"ค่าจริง (หน้า FF) -> {_err(ex)} {str(ex)[:160]}")
                # biquote: แหล่งหลักสำหรับ actual เมื่อ FF โดนบล็อก/ไม่มีค่า
                try:
                    bq = await fetch_biquote_actuals(c)
                    n = merge_actuals_fuzzy(raw, bq)
                    got_act = sum(1 for e in raw if e.get("actual"))
                    if n or got_act:
                        st["actuals"] = "ok"
                        st["actuals_src"] = "biquote" if n else st.get("actuals_src", "FF")
                        _log(f"biquote เติม actual {n} รายการ (รวมมีค่าจริง {got_act})")
                    elif got_act:
                        st["actuals"] = "ok"
                    else:
                        st["actuals"] = "ยังไม่มีค่าจริงจากแหล่งใด"
                except Exception as ex:
                    if got_act:
                        st["actuals"] = "ok"
                    else:
                        st["actuals"] = _err(ex)
                    _log(f"biquote actuals -> {_err(ex)} {str(ex)[:160]}")
        disk = _load_cal()
        old = _cal["raw"] or disk.get("raw", [])
        now = time.time()
        if raw:
            oldmap = {_key(o): o for o in old}
            for e in raw:
                o = oldmap.get(_key(e))
                if o:
                    for k in ("actual", "forecast", "previous"):
                        e[k] = e[k] or o.get(k, "")
            win = lambda e: now - 3 * 86400 <= e["ts"] <= now + 4 * 86400
            n_old, n_new = sum(map(win, old)), sum(map(win, raw))
            if n_old and n_new < 0.6 * n_old:
                have = {_key(e) for e in raw}
                raw += [o for o in old if win(o) and _key(o) not in have]
                raw.sort(key=lambda x: x["ts"])
                st["partial"] = True
            last = max(e["ts"] for e in raw)
            have = {_key(e) for e in raw}
            raw += [o for o in old if o["ts"] > last and _key(o) not in have]
            raw = sorted((e for e in raw if e["ts"] > now - 10 * 86400), key=lambda x: x["ts"])
            okt = st.get("local_t") or now
            _save_cal(raw, okt)
            _cal.update(raw=raw, ok_t=okt)
        else:
            _log("ดึงตารางไม่ได้ทุกแหล่ง -> ใช้แคชเก่า")
            st["stale"] = True
            _cal.update(raw=old, ok_t=disk.get("ok_t", _cal["ok_t"]))
        bad = st["stale"] or st["partial"] or st["actuals"] != "ok" or st.get("local")
        # โดน 429 → พักนานขึ้น (40 นาที) ไม่ยิงซ้ำ
        retry = 2400 if hit_429 else (180 if bad else CAL_TTL)
        st["retry_in"] = retry
        st["hit_429"] = hit_429
        _cal.update(t=now - CAL_TTL + retry, status=st)
    finally:
        _cal["busy"] = False


# ---- MARKET DRIVERS START ----
# ตัวขับทอง (ดอลลาร์/ดอกเบี้ย) จาก Yahoo Finance (ไม่เป็นทางการ อาจเปลี่ยน/บล็อกได้) + real yield (FRED, ต้องมีคีย์) + ภาพใหญ่ (CFTC COT, GDELT)
# ไม่มีข้อมูลตัวอย่าง: ดึงไม่ได้ = ขึ้นสถานะ ✗ และข้อมูลเก่าถูกติดป้าย ไม่นำมาคิดคะแนนถ้าเก่าเกิน 8 ชม.
from urllib.parse import quote
MKT_TTL = 180
XAU_TTL = 30                 # ราคาทองดึงแยกถี่กว่าตัวขับอื่น (วินาที)
FRED_KEY = os.getenv("FRED_API_KEY", "")
# key: (สัญลักษณ์ Yahoo, ชื่อ, หน่วย, ทิศต่อทอง [+1 ขึ้น=ทองขึ้น, -1 ขึ้น=ทองลง, 0 แสดงเฉยๆ], น้ำหนัก, ขนาดการเปลี่ยนแปลงที่ถือว่าแรงเต็ม)
MKT = {
    "DXY":    ("DX-Y.NYB", "ดัชนีดอลลาร์ (DXY)", "pct", -1, 1.0, 0.5),
    "US10Y":  ("^TNX", "ผลตอบแทนพันธบัตร 10 ปี", "bp", -1, 1.0, 8),
    "US2Y":   ("2YY=F", "ผลตอบแทนพันธบัตร 2 ปี", "bp", -1, 0.7, 8),
    "EURUSD": ("EURUSD=X", "EUR/USD", "pct", 1, 0.6, 0.5),
    "USDJPY": ("JPY=X", "USD/JPY", "pct", -1, 0.4, 0.6),
    # XAU ดึงแยกด้วย _xau_spot (Yahoo ไม่มี XAUUSD=X)
    "XAG":    ("SI=F", "เงิน (Futures)", "pct", 0, 0, 1),
}
_mkt = {"t": 0.0, "xau_t": 0.0, "busy": False, "xau_busy": False, "drivers": {}, "big": {}, "err": {}, "next": {}}
_SLOW = {"REAL10": 10800, "COT": 21600, "GDELT": 900}      # ตัวที่ไม่ต้องดึงถี่ (วินาที)


def _drv_record(key, px, prev, t, closes=()):
    sym, name, unit, sign, w, full = MKT.get(key, ("", key, "bp", -1, 1.0, 8))
    if px is None or not prev:
        raise ValueError("ไม่มีราคา/ราคาปิดก่อนหน้า")
    if unit == "bp" and px > 20:                       # ^TNX บางช่วงอ้างเป็น x10
        px, prev, closes = px / 10, prev / 10, [x / 10 for x in closes]
    if unit == "bp" and not (0 < px < 10):
        raise ValueError("ค่าไม่ใช่ yield")
    f = (lambda a, b: (a - b) * 100) if unit == "bp" else (lambda a, b: (a / b - 1) * 100)
    chg = f(px, prev)
    chg1 = f(closes[-1], closes[-13]) if len(closes) > 13 else None
    score = max(-1.0, min(1.0, sign * chg / full)) if sign else 0.0
    return {"key": key, "name": name, "unit": unit, "px": px, "chg": chg, "chg1h": chg1, "score": score, "w": w, "asof": t}


async def _yahoo(c, key):
    r = await _get(c, f"https://query1.finance.yahoo.com/v8/finance/chart/{quote(MKT[key][0], safe='')}?interval=5m&range=1d", timeout=12)
    r.raise_for_status()
    res = r.json()["chart"]["result"][0]
    m = res["meta"]
    closes = [x for x in ((res.get("indicators", {}).get("quote") or [{}])[0].get("close") or []) if x is not None]
    return _drv_record(key, m.get("regularMarketPrice"), m.get("chartPreviousClose") or m.get("previousClose"), m.get("regularMarketTime"), closes)


def _xau_rec(px, prev, t, name="ทอง XAUUSD (Spot)"):
    """สร้าง record ราคาทองโดยตรง (ไม่ผ่าน MKT ที่ default unit=bp)"""
    if px is None or not prev:
        raise ValueError("ไม่มีราคาทอง")
    chg = (float(px) / float(prev) - 1) * 100
    return {"key": "XAU", "name": name, "unit": "pct", "px": float(px), "chg": chg,
            "chg1h": None, "score": 0.0, "w": 0, "asof": t}


async def _xau_spot(c):
    """ราคา XAUUSD จาก TradingView CFD (ใกล้โบรก) → fallback Yahoo GC=F"""
    # 1) TradingView scanner (CFD)
    try:
        body = {
            "filter": [{"left": "name", "operation": "match", "right": "XAUUSD"}],
            "columns": ["name", "close", "change", "description", "exchange"],
            "range": [0, 15],
        }
        r = await c.post(
            "https://scanner.tradingview.com/cfd/scan",
            json=body,
            headers={"User-Agent": UA, "Accept": "application/json",
                     "Origin": "https://www.tradingview.com",
                     "Referer": "https://www.tradingview.com/"},
            timeout=12,
        )
        r.raise_for_status()
        rows = r.json().get("data") or []
        best = None
        for row in rows:
            d = row.get("d") or []
            if len(d) < 3:
                continue
            try:
                px = float(d[1]); chg = float(d[2])
            except (TypeError, ValueError):
                continue
            if 1000 < px < 10000:
                best = (px, chg)
                ex = str(d[4] if len(d) > 4 else "").upper()
                if any(x in ex for x in ("OANDA", "FOREXCOM", "EIGHTCAP", "ICMARKETS", "PEPPERSTONE", "STONE", "SAXOS")):
                    break
        if best:
            px, chg_pct = best
            prev = px / (1 + chg_pct / 100) if chg_pct != -100 else px
            return _xau_rec(px, prev, time.time(), "ทอง XAUUSD")
        raise ValueError("TradingView ไม่มีแถว XAUUSD")
    except Exception as ex:
        _log(f"XAU TradingView -> {_err(ex)} {str(ex)[:120]}")
    # 2) fallback: Yahoo GC=F
    r = await _get(c, "https://query1.finance.yahoo.com/v8/finance/chart/GC=F?interval=1m&range=1d", timeout=12)
    r.raise_for_status()
    res = r.json()["chart"]["result"][0]
    m = res["meta"]
    px = m.get("regularMarketPrice")
    prev = m.get("chartPreviousClose") or m.get("previousClose") or px
    return _xau_rec(px, prev, m.get("regularMarketTime") or time.time(), "ทอง (Futures)")


async def _fred(c):
    r = await _get(c, "https://api.stlouisfed.org/fred/series/observations?series_id=DFII10&file_type=json&sort_order=desc&limit=6&api_key=" + FRED_KEY, timeout=12)
    r.raise_for_status()
    obs = [(o["date"], float(o["value"])) for o in r.json()["observations"] if o.get("value") not in (None, ".")]
    rec = _drv_record("US10Y", obs[0][1], obs[1][1], None)
    rec.update(key="REAL10", name="Real yield 10 ปี (FRED)", asof=obs[0][0], daily=True)
    return rec


async def _cot(c):
    """CFTC COT ทองคำ (COMEX 088691) กลุ่ม Managed Money — รายสัปดาห์ ข้อมูล ณ วันอังคาร ประกาศวันศุกร์"""
    r = await _get(c, "https://publicreporting.cftc.gov/resource/72hh-3qpy.json?cftc_contract_market_code=088691&$order=report_date_as_yyyy_mm_dd%20DESC&$limit=2", timeout=15)
    r.raise_for_status()
    rows = r.json()
    g = lambda row, k: float(row[k]) if k in row else None
    nets = []
    for row in rows[:2]:
        lo, sh = g(row, "m_money_positions_long_all"), g(row, "m_money_positions_short_all")
        if lo is None or sh is None:
            raise ValueError("ไม่พบฟิลด์ m_money_positions_* ในข้อมูล CFTC")
        nets.append((lo, sh, lo - sh, str(row.get("report_date_as_yyyy_mm_dd", ""))[:10]))
    return {"long": nets[0][0], "short": nets[0][1], "net": nets[0][2], "prev_net": nets[1][2] if len(nets) > 1 else None, "date": nets[0][3]}


async def _gdelt(c):
    """ความร้อนข่าวสงคราม/ภูมิรัฐศาสตร์: ปริมาณข่าว 3 ชม.ล่าสุด เทียบค่าเฉลี่ย 24 ชม. (GDELT DOC 2.0)"""
    q = quote("(war OR missile OR airstrike OR ceasefire OR sanctions OR invasion) sourcelang:english")
    r = await _get(c, f"https://api.gdeltproject.org/api/v2/doc/doc?query={q}&mode=timelinevol&format=json&timespan=1d", timeout=20)
    r.raise_for_status()
    vals = [float(p["value"]) for p in r.json()["timeline"][0]["data"]]
    if len(vals) < 24:
        raise ValueError("ข้อมูล GDELT น้อยเกินไป")
    k = max(6, len(vals) // 8)                         # ~3 ชม.สุดท้ายของ 24 ชม.
    base = sum(vals) / len(vals)
    return {"ratio": (sum(vals[-k:]) / k) / base if base else None}


async def refresh_market():
    if _mkt["busy"]:
        return
    _mkt["busy"] = True
    now = time.time()
    try:
        async with httpx.AsyncClient(headers={"User-Agent": UA, "Accept": "application/json,*/*"}) as c:
            jobs = {k: _yahoo(c, k) for k in MKT}
            jobs["XAU"] = _xau_spot(c)   # Spot XAUUSD (ไม่ผ่าน Yahoo XAUUSD=X ที่ 404)
            for k, fn in (("REAL10", _fred if FRED_KEY else None), ("COT", _cot), ("GDELT", _gdelt)):
                if fn and now - _mkt["next"].get(k, 0) >= _SLOW[k]:
                    jobs[k] = fn(c)
            res = await asyncio.gather(*jobs.values(), return_exceptions=True)
        fails = 0
        for k, r in zip(jobs, res):
            if isinstance(r, Exception):
                msg = f"{_err(r)} {str(r)[:80]}".strip()
                _log(f"ตลาด {k}: {msg}")
                _mkt["err"][k] = msg
                fails += k in MKT
                if k in _SLOW:
                    _mkt["next"][k] = now - _SLOW[k] + 1800        # พลาด -> ลองใหม่ใน 30 นาที
            else:
                _mkt["err"].pop(k, None)
                (_mkt["big"] if k in ("COT", "GDELT") else _mkt["drivers"])[k] = {**r, "ok_t": now}
                if k in _SLOW:
                    _mkt["next"][k] = now
        _mkt["t"] = now + (600 - MKT_TTL if fails >= 4 else 0)      # Yahoo พลาดเกือบหมด -> พัก 10 นาที ไม่ยิงซ้ำ
        if "XAU" in _mkt["drivers"]:
            _mkt["xau_t"] = now
    finally:
        _mkt["busy"] = False


async def refresh_xau_only():
    """ดึงเฉพาะราคาทอง (ถี่กว่าตัวขับอื่น) ไม่รอรอบตลาดเต็ม"""
    if _mkt["xau_busy"] or _mkt["busy"]:
        return
    _mkt["xau_busy"] = True
    try:
        async with httpx.AsyncClient(headers={"User-Agent": UA, "Accept": "application/json,*/*"}) as c:
            r = await _xau_spot(c)
        _mkt["drivers"]["XAU"] = {**r, "ok_t": time.time()}
        _mkt["err"].pop("XAU", None)
        _mkt["xau_t"] = time.time()
    except Exception as ex:
        _mkt["err"]["XAU"] = f"{_err(ex)} {str(ex)[:80]}".strip()
        _log(f"ตลาด XAU (only): {_mkt['err']['XAU']}")
    finally:
        _mkt["xau_busy"] = False


def market_view(now):
    drv, num, den = [], 0.0, 0.0
    for k, d in _mkt["drivers"].items():
        fresh = (now - d["asof"] < 8 * 3600) if isinstance(d["asof"], (int, float)) else (now - d["ok_t"] < 6 * 3600)
        drv.append({**d, "fresh": fresh})
        if fresh and d["w"] > 0:
            num += d["w"] * d["score"]
            den += d["w"]
    px = {d["key"]: d["px"] for d in drv if d["fresh"]}
    # ราคาทอง + % เปลี่ยนวันนี้ (XAUUSD Spot)
    xau = next((d for d in drv if d["key"] == "XAU"), None)
    gold = None
    if xau and xau.get("px") is not None:
        gold = {"px": xau["px"], "chg": xau.get("chg"), "fresh": xau.get("fresh", False),
                "asof": xau.get("asof")}
    def _snap(key):
        d = next((x for x in drv if x["key"] == key), None)
        if not d or d.get("px") is None:
            return None
        return {"px": d["px"], "chg": d.get("chg"), "fresh": d.get("fresh", False), "unit": d.get("unit")}
    return {"drivers": drv, "n": round(num / den * 100) if den else None, "big": _mkt["big"], "errors": _mkt["err"],
            "t": _mkt["t"], "fred_hint": not FRED_KEY, "gold": gold,
            "dxy": _snap("DXY"), "us10y": _snap("US10Y"),
            "ratio": round(px["XAU"] / px["XAG"], 1) if px.get("XAU") and px.get("XAG") else None}


# ---- ตลาดปิดสุดสัปดาห์ (ตามเวลา forex มาตรฐาน: ศุกร์ 17:00 – อาทิตย์ 17:00 เวลานิวยอร์ก; โบรกเกอร์อาจต่างเล็กน้อย) ----
MARKET_HOURS = os.getenv("MARKET_HOURS", "1") != "0"


def _nth_sunday(y, m, n):
    d = datetime(y, m, 1, tzinfo=timezone.utc)
    return d + timedelta(days=(6 - d.weekday()) % 7 + 7 * (n - 1))


def _ny_off(ts):
    d = datetime.fromtimestamp(ts, timezone.utc)
    s, e = _nth_sunday(d.year, 3, 2).replace(hour=7), _nth_sunday(d.year, 11, 1).replace(hour=6)
    return -4 if s <= d < e else -5


def market_closures(t0, t1):
    out, d = [], datetime.fromtimestamp(t0, timezone.utc).date() - timedelta(days=7)
    while d <= datetime.fromtimestamp(t1, timezone.utc).date() + timedelta(days=1):
        if d.weekday() == 4:
            at = lambda day: datetime(day.year, day.month, day.day, 17, tzinfo=timezone.utc).timestamp() - _ny_off(datetime(day.year, day.month, day.day, 12, tzinfo=timezone.utc).timestamp()) * 3600
            a, b = at(d), at(d + timedelta(days=2))
            if b > t0 and a < t1:
                out.append((a, b))
        d += timedelta(days=1)
    return out


_STOP = set("a an the of to in on for and or as at by with from is are be after amid over into new says say its it this that".split())


def cluster(items):
    """ข่าวเรื่องเดียวกันจากหลายแหล่ง นับเป็นหนึ่ง (คล้ายกัน ≥60% ของคำสำคัญ) เก็บจำนวนแหล่งที่ยืนยันไว้ใน dups/also"""
    reps = []
    for it in items:
        tk = {w for w in re.findall(r"[a-z0-9.]+", it["title"].lower()) if w not in _STOP and len(w) > 2}
        hit = next((r for rtk, r in reps if tk and rtk and len(tk & rtk) / len(tk | rtk) >= 0.6), None)
        if hit is not None:
            if it["source"] != hit["source"] and it["source"] not in hit["also"]:
                hit["also"].append(it["source"])
                hit["dups"] += 1
        else:
            it["dups"], it["also"] = 0, []
            reps.append((tk, it))
    return [r for _, r in reps]
# ---- MARKET DRIVERS END ----


def _fade_hours(c):
    """ถ้าไม่มีข่าวใหม่เข้า แรงส่งรวมจะต่ำกว่า ±20 ในกี่ชม. (ตัวเลข USD ครึ่งชีวิต ~24 ชม. ข่าวตามอายุข่าว ส่วนตลาดถือว่าคงที่)"""
    w = c["w"]
    for h in range(0, 73):
        t = (w.get("news", 0) * c["news"] * 0.5 ** (h / (MAX_AGE_HOURS / 2))
             + (w.get("cal", 0) * c["cal"] * 0.5 ** (h / 24) if c["has_cal"] else 0)
             + w.get("mkt", 0) * (c["mkt"] or 0))
        if abs(t) < 20:
            return h
    return None


def build_outlook(events, c, now, horizon_h=24):
    """คาดการณ์สภาวะ Sideway/Trend + ช่วงเวลา จากคะแนนรวมและตารางข่าว (ไม่ได้ใช้กราฟราคา)"""
    tot = c["total"]
    regime = "sideway" if (c["agree"] == "conflict" or abs(tot) < 20) else "trend" if abs(tot) >= 40 else "bias"
    direction = "bull" if tot > 0 else "bear" if tot < 0 else "flat"
    t_end = now + horizon_h * 3600
    wins = []
    for e in events:
        if not (now - 3600 <= e["ts"] <= t_end + 7200):
            continue
        if e["impact"] == "High":     # ก่อนข่าวแดง: นิ่งแคบ -> งดเปิดออเดอร์ 30 นาทีก่อน/15 นาทีหลัง -> ผันผวนต่อ 1 ชม.
            wins += [(e["ts"] - 7200, e["ts"] - 1800, "pre", e["title"]), (e["ts"] - 1800, e["ts"] + 900, "lock", e["title"]),
                     (e["ts"] + 900, e["ts"] + 3600, "caution", e["title"])]
        else:                         # ข่าวส้ม: ระวังช่วงสั้นๆ
            wins.append((e["ts"] - 600, e["ts"] + 1800, "caution", e["title"]))
    closed = market_closures(now, t_end) if MARKET_HOURS else []
    wins += [(a, b, "closed", "ตลาดปิดสุดสัปดาห์") for a, b in closed]
    closed_now = next(((a, b) for a, b in closed if a <= now < b), None)
    reopen = next((b for a, b in closed if b > now), None)
    close_at = next((a for a, b in closed if a > now), None)
    up = [e for e in events if e["ts"] > now]
    nxt = up[0] if up else None
    rebase = nxt["ts"] + 3600 if nxt else None          # หลังข่าวถัดไป ต้องประเมินทิศทางใหม่
    pr = {"base": 0, "rebase": 0, "pre": 1, "caution": 2, "lock": 3, "closed": 4}
    cut = lambda x: min(max(x, now), t_end)
    pts = sorted({now, t_end} | {cut(x) for w in wins for x in w[:2]} | ({cut(rebase)} if rebase else set()))
    segs = []
    for a, b in zip(pts, pts[1:]):
        if b - a < 60:
            continue
        hit = [w for w in wins if w[0] <= (a + b) / 2 < w[1]]
        w = max(hit, key=lambda w: pr[w[2]]) if hit else None
        k, l = (w[2], w[3]) if w else ("rebase" if (rebase and a >= rebase) or (reopen and a >= reopen) else "base", "")
        if segs and segs[-1]["k"] == k and segs[-1]["l"] == l:
            segs[-1]["e"] = b
        else:
            segs.append({"s": a, "e": b, "k": k, "l": l})
    fade_h = _fade_hours(c) if regime != "sideway" else None
    ev_valid = (nxt["ts"] - (1800 if nxt["impact"] == "High" else 600)) if nxt else None
    ends = [x for x in (ev_valid, close_at, now + fade_h * 3600 if fade_h is not None else None) if x and x > now]
    reassess = reopen if closed_now else (rebase if (nxt and ev_valid and ev_valid <= now) else None)
    return {"now": now, "t_end": t_end, "regime": regime, "dir": direction, "conf": c["conf"], "fade_h": fade_h,
            "horizon_end": min(ends) if ends else None, "reassess_at": reassess, "closed_now": bool(closed_now),
            "close_at": close_at, "reopen_at": reopen, "now_kind": segs[0]["k"] if segs else "base", "segments": segs,
            "next": {"title": nxt["title"], "ts": nxt["ts"], "impact": nxt["impact"]} if nxt else None}


@app.get("/api/calendar")
async def calendar_api():
    if _cal["t"] == 0 and not _cal["raw"]:                 # เปิดแอปครั้งแรก: โหลดแคชจากไฟล์ก่อน
        d = _load_cal()
        _cal.update(raw=d.get("raw", []), ok_t=d.get("ok_t", 0))
    lm = _local_mtime()                                    # เซฟไฟล์ใหม่ -> โหลดทันที ไม่ต้องรอรอบดึงออนไลน์
    if lm and lm != _cal["local_mt"]:
        _cal["local_mt"] = lm
        if lm > _cal["ok_t"]:
            load_local_now()
    if time.time() - _cal["t"] > CAL_TTL:
        if _cal["raw"]:                                    # มีแคช -> แสดงทันที ดึงใหม่เบื้องหลัง
            tk = asyncio.create_task(refresh_cal())
            _bg.add(tk)
            tk.add_done_callback(_bg.discard)
        else:                                              # ยังไม่เคยมีข้อมูลเลย -> รอดึง
            await refresh_cal()
    if time.time() - _mkt["t"] > MKT_TTL:                  # ตลาด: แสดงข้อมูลที่มีทันที ดึงใหม่เบื้องหลัง (ครั้งแรกรอไม่เกิน 6 วินาที)
        tk = asyncio.create_task(refresh_market())
        _bg.add(tk)
        tk.add_done_callback(_bg.discard)
        if not _mkt["drivers"]:
            await asyncio.wait({tk}, timeout=6)
    elif time.time() - _mkt.get("xau_t", 0) > XAU_TTL:     # ราคาทองอย่างเดียว ทุก ~30 วิ
        tk = asyncio.create_task(refresh_xau_only())
        _bg.add(tk)
        tk.add_done_callback(_bg.discard)
        if "XAU" not in _mkt["drivers"]:
            await asyncio.wait({tk}, timeout=5)
    async with _lock:
        if time.time() - _cache["t"] > CACHE_SECONDS:
            await refresh()
    now = time.time()
    ev = build_events(_cal["raw"], now)
    st = dict(_cal["status"], ok_t=_cal["ok_t"])
    mv = market_view(now)
    comb = combine(ev, _cache["items"], now, mv["n"])
    return JSONResponse({"now": now, "status": st, "events": ev, "themes": theme_summary(ev, now),
                         "combined": comb, "outlook": build_outlook(ev, comb, now), "market": mv})

# ---- USD CALENDAR END ----


@app.get("/api/news")
async def news(q: str = "", source: str = ""):
    async with _lock:
        if time.time() - _cache["t"] > CACHE_SECONDS:
            await refresh()
    items = _cache["items"]
    if source:
        items = [i for i in items if i["source"] == source]
    if q:
        ql = q.lower()
        items = [i for i in items if ql in i["title"].lower() or ql in (i.get("title_th") or "")]
    return JSONResponse({
        "updated": datetime.fromtimestamp(_cache["t"], timezone.utc).isoformat(),
        "refresh_seconds": CACHE_SECONDS,
        "max_age_hours": MAX_AGE_HOURS,
        "engine": _engine["name"],
        "status": _cache["status"],
        "items": items,
    })


PAGE = r"""<!doctype html><html lang="th"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>XAUUSD News Dashboard</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link href="https://fonts.googleapis.com/css2?family=Noto+Sans+Thai:wght@400;500;600;700&family=Inter:wght@400;500;600;700&display=swap" rel="stylesheet">
<style>
:root{
  --bg:#0b0d12;--card:#151922;--card2:#1b2030;--bd:#262c3a;
  --tx:#eceff5;--mut:#8b93a7;--gold:#f5c04a;--gold2:#c99a2e;
  --red:#ff5c6c;--green:#2fd98c;--blue:#6ea8ff;--amber:#ff9a3d;--shadow:0 8px 30px rgba(0,0,0,.35);
}
@media(prefers-color-scheme:light){:root{
  --bg:#f4f5f8;--card:#fff;--card2:#f1f2f6;--bd:#e2e5ec;
  --tx:#171a22;--mut:#6b7385;--gold:#b7810a;--gold2:#946806;
  --red:#d63b4b;--green:#12a36a;--blue:#2f6fe0;--amber:#d9731a;--shadow:0 6px 24px rgba(20,30,60,.08)}}
*{box-sizing:border-box}
body{margin:0;background:radial-gradient(1200px 500px at 10% -10%,rgba(245,192,74,.08),transparent),var(--bg);
  color:var(--tx);font:15px/1.55 Inter,"Noto Sans Thai",system-ui,sans-serif;min-height:100vh}
.wrap{max-width:1180px;margin:0 auto;padding:0 20px}
header{position:sticky;top:0;z-index:20;backdrop-filter:blur(14px);
  background:color-mix(in srgb,var(--bg) 82%,transparent);border-bottom:1px solid var(--bd)}
.hrow{display:flex;align-items:center;justify-content:space-between;gap:16px;padding:14px 0}
.brand{display:flex;align-items:center;gap:12px}
.logo{width:38px;height:38px;border-radius:11px;display:grid;place-items:center;font-size:20px;
  background:linear-gradient(135deg,var(--gold),var(--gold2));box-shadow:0 4px 14px rgba(245,192,74,.3)}
h1{margin:0;font-size:18px;font-weight:700}
.sub{color:var(--mut);font-size:12.5px}
.live{display:flex;align-items:center;gap:8px;font-size:12.5px;color:var(--mut)}
.dot{width:8px;height:8px;border-radius:50%;background:var(--green);animation:pulse 2s infinite}
@keyframes pulse{70%{box-shadow:0 0 0 8px rgba(47,217,140,0)}0%{box-shadow:0 0 0 0 rgba(47,217,140,.6)}}
.btn{background:var(--card);border:1px solid var(--bd);color:var(--tx);border-radius:10px;padding:8px 14px;
  font:inherit;font-size:13.5px;cursor:pointer;transition:.15s}
.btn:hover{border-color:var(--gold);color:var(--gold)}

/* ภาพรวมทิศทาง */
.bias{margin:20px 0 14px;background:var(--card);border:1px solid var(--bd);border-radius:18px;padding:18px 22px;
  box-shadow:var(--shadow);display:grid;grid-template-columns:auto 1fr;gap:22px;align-items:center}
.bias .big{display:flex;align-items:center;gap:14px}
.bias .sym{width:64px;height:64px;border-radius:18px;display:grid;place-items:center;font-size:30px;font-weight:700}
.bias .lbl small{display:block;color:var(--mut);font-size:12.5px}
.bias .lbl b{font-size:24px;line-height:1.2}
.bias.bull .sym{background:rgba(47,217,140,.15);color:var(--green)}.bias.bull .lbl b{color:var(--green)}
.bias.bear .sym{background:rgba(255,92,108,.15);color:var(--red)}.bias.bear .lbl b{color:var(--red)}
.bias.neu .sym{background:rgba(139,147,167,.15);color:var(--mut)}
.meter{height:12px;border-radius:99px;background:var(--card2);overflow:hidden;display:flex}
.meter i{display:block;height:100%;transition:width .5s}
.meter .g{background:linear-gradient(90deg,#1fbf78,var(--green))}.meter .r{background:linear-gradient(90deg,var(--red),#d9404f)}
.mlab{display:flex;justify-content:space-between;font-size:12.5px;color:var(--mut);margin-top:8px}
.mlab .g{color:var(--green);font-weight:600}.mlab .r{color:var(--red);font-weight:600}

.stats{display:grid;grid-template-columns:repeat(5,1fr);gap:12px;margin-bottom:14px}
.stat{background:var(--card);border:1px solid var(--bd);border-radius:14px;padding:12px 16px}
.stat b{display:block;font-size:24px;line-height:1.15;font-weight:700}
.stat span{color:var(--mut);font-size:12.5px}
.stat.g b{color:var(--gold)}.stat.up b{color:var(--green)}.stat.dn b{color:var(--red)}.stat.w b{color:var(--amber)}.stat.ok b{color:var(--blue)}
.tools{display:flex;flex-wrap:wrap;gap:10px;align-items:center;margin-bottom:12px}
.search{flex:1;min-width:220px;position:relative}
.search input{width:100%;background:var(--card);border:1px solid var(--bd);color:var(--tx);border-radius:11px;
  padding:10px 14px 10px 38px;font:inherit;outline:none}
.search input:focus{border-color:var(--gold)}
.search:before{content:"🔎";position:absolute;left:12px;top:9px;font-size:14px;opacity:.7}
select{background:var(--card);border:1px solid var(--bd);color:var(--tx);border-radius:11px;padding:10px 12px;font:inherit}
.chips{display:flex;gap:8px;flex-wrap:wrap}
.chip{background:var(--card);border:1px solid var(--bd);color:var(--mut);border-radius:999px;padding:7px 14px;
  font:inherit;font-size:13.5px;cursor:pointer;transition:.15s}
.chip:hover{color:var(--tx)}
.chip.on{background:linear-gradient(135deg,var(--gold),var(--gold2));color:#1a1305;border-color:transparent;font-weight:600}
.seg{display:inline-flex;background:var(--card);border:1px solid var(--bd);border-radius:11px;padding:3px}
.seg button{background:none;border:0;color:var(--mut);padding:7px 12px;border-radius:8px;font:inherit;font-size:13px;cursor:pointer}
.seg button.on{background:var(--card2);color:var(--tx);font-weight:600}
.src-status{display:flex;flex-wrap:wrap;gap:6px;margin:4px 0 18px}
.pill{font-size:11.5px;padding:3px 9px;border-radius:999px;background:var(--card);border:1px solid var(--bd);color:var(--mut)}
.pill.ok:before{content:"● ";color:var(--green)}.pill.bad:before{content:"● ";color:var(--red)}

.grid{display:grid;grid-template-columns:repeat(2,1fr);gap:14px;padding-bottom:20px}
.card{background:var(--card);border:1px solid var(--bd);border-radius:16px;padding:16px 18px 16px 20px;
  display:flex;flex-direction:column;gap:9px;transition:.18s;box-shadow:var(--shadow);position:relative;overflow:hidden}
.card:hover{transform:translateY(-2px);border-color:color-mix(in srgb,var(--gold) 55%,var(--bd))}
.card:before{content:"";position:absolute;left:0;top:0;bottom:0;width:4px;background:var(--bd)}
.card.s-bull:before{background:var(--green)}.card.s-bear:before{background:var(--red)}
.top{display:flex;align-items:flex-start;justify-content:space-between;gap:10px}
.meta{display:flex;align-items:center;gap:8px;flex-wrap:wrap;font-size:12px;color:var(--mut);padding-top:3px}
.src{color:var(--gold);font-weight:600}
.badge{font-size:11px;font-weight:600;padding:2px 8px;border-radius:999px}
.badge.hot{background:rgba(255,92,108,.14);color:var(--red)}
.badge.war{background:rgba(255,154,61,.14);color:var(--amber)}
.sent{display:flex;align-items:center;gap:8px;padding:5px 11px 5px 6px;border-radius:12px;white-space:nowrap}
.sent .ic{width:28px;height:28px;border-radius:9px;display:grid;place-items:center;font-size:14px;font-weight:700}
.sent b{display:block;font-size:13px;line-height:1.15}.sent small{font-size:11px;color:var(--mut)}
.sent.bull{background:rgba(47,217,140,.1)}.sent.bull .ic{background:var(--green);color:#06281a}.sent.bull b{color:var(--green)}
.sent.bear{background:rgba(255,92,108,.1)}.sent.bear .ic{background:var(--red);color:#fff}.sent.bear b{color:var(--red)}
.sent.neu{background:var(--card2)}.sent.neu .ic{background:var(--bd);color:var(--mut)}.sent.neu b{color:var(--mut)}
.th{font-size:16.5px;font-weight:600;line-height:1.5;margin:0}
.en{font-size:13.5px;color:var(--mut);margin:0;line-height:1.5}
.why{display:flex;flex-wrap:wrap;gap:6px}
.why span{font-size:11.5px;padding:2px 9px;border-radius:8px;background:var(--card2);color:var(--mut)}
.read{margin-top:auto;align-self:flex-start;display:inline-flex;gap:6px;align-items:center;text-decoration:none;
  font-size:13px;font-weight:600;color:var(--blue);padding:7px 12px;border-radius:9px;
  background:color-mix(in srgb,var(--blue) 12%,transparent);transition:.15s}
.read:hover{background:var(--blue);color:#fff}
.empty{grid-column:1/-1;text-align:center;color:var(--mut);padding:60px 0}
.skel{height:140px;border-radius:16px;background:linear-gradient(90deg,var(--card),var(--card2),var(--card));
  background-size:200% 100%;animation:sh 1.2s infinite}
@keyframes sh{to{background-position:-200% 0}}
footer{color:var(--mut);font-size:12px;text-align:center;padding:10px 0 50px;border-top:1px solid var(--bd)}
@media(max-width:860px){.grid{grid-template-columns:1fr}.stats{grid-template-columns:repeat(2,1fr)}
  .hrow{flex-wrap:wrap}.bias{grid-template-columns:1fr}}

/* ปฏิทิน USD */
.cal{background:var(--card);border:1px solid var(--bd);border-radius:18px;padding:18px 20px;margin-bottom:14px;box-shadow:var(--shadow)}
.cal h2{margin:0;font-size:16px}.chead{display:flex;align-items:center;justify-content:space-between;gap:10px;flex-wrap:wrap;margin-bottom:14px}
.combo{display:grid;grid-template-columns:1.1fr 1fr 1fr 1fr;gap:12px;margin-bottom:14px}
.cbox{background:var(--card2);border-radius:14px;padding:12px 14px}.cbox small{color:var(--mut);font-size:12px;display:block}
.cbox b{font-size:20px}.cbox.bull b{color:var(--green)}.cbox.bear b{color:var(--red)}.cbox.neu b{color:var(--mut)}
.gz{position:relative;height:8px;border-radius:9px;background:var(--bd);margin-top:8px}.gz i{position:absolute;top:0;height:100%;border-radius:9px}
.gz:after{content:"";position:absolute;left:50%;top:-3px;bottom:-3px;width:2px;background:var(--mut);opacity:.6}
.lock{background:rgba(255,92,108,.14);color:var(--red);border:1px solid var(--red);border-radius:12px;padding:8px 14px;margin-bottom:12px;font-weight:600;font-size:13.5px}
.tw{overflow-x:auto}table.ct{width:100%;border-collapse:collapse;font-size:13.5px;min-width:720px}
.ct th{color:var(--mut);font-weight:500;text-align:left;font-size:12px;padding:6px 8px;border-bottom:1px solid var(--bd)}
.ct td{padding:8px;border-bottom:1px solid var(--bd);vertical-align:middle}.ct tr.nx td{background:color-mix(in srgb,var(--gold) 10%,transparent)}
.ct tr.nowline td{padding:0;border-bottom:2px solid var(--gold);font-size:11px;color:var(--gold);text-align:center}
.ct .num{font-variant-numeric:tabular-nums}.ct td.act{font-weight:700}
.imp{display:inline-block;width:10px;height:10px;border-radius:3px}.imp.High{background:#ff3b4e}.imp.Medium{background:#ff9a3d}.imp.Low{background:#f2d94a}
.tag{font-size:11px;padding:2px 8px;border-radius:8px;background:var(--card2);color:var(--mut);margin-left:6px}
.chipr{font-size:12px;font-weight:600;padding:3px 10px;border-radius:999px;white-space:nowrap}
.chipr.bull{background:rgba(47,217,140,.14);color:var(--green)}.chipr.bear{background:rgba(255,92,108,.14);color:var(--red)}.chipr.neu{background:var(--card2);color:var(--mut)}
.tgrid{display:grid;grid-template-columns:repeat(auto-fill,minmax(250px,1fr));gap:12px}
.tcard{background:var(--card2);border-radius:14px;padding:12px 14px;border-left:4px solid var(--bd)}
.tcard.bull{border-color:var(--green)}.tcard.bear{border-color:var(--red)}
.tcard h4{margin:0 0 6px;display:flex;justify-content:space-between;font-size:14px}.tcard p{margin:3px 0;font-size:12.5px;color:var(--mut)}
@media(max-width:860px){.combo{grid-template-columns:1fr 1fr}}
.tw{position:relative;max-height:480px;overflow:auto}.ct thead th{position:sticky;top:0;background:var(--card);z-index:1}
.ct tr.past td{opacity:.55}.ct tr.past td:last-child{opacity:1}
.cd{font-size:20px;font-weight:700;font-variant-numeric:tabular-nums}.cbox .btn{margin-top:8px;padding:5px 10px;font-size:12px}
.rg{display:grid;grid-template-columns:minmax(240px,.8fr) 2fr;gap:14px}
.rgl{background:var(--card2);border-radius:14px;padding:14px 16px;border-left:5px solid var(--bd)}.rgl.bull{border-color:var(--green)}.rgl.bear{border-color:var(--red)}.rgl.side{border-color:#6c8cff}
.rgl small{color:var(--mut);font-size:12px;display:block}.rgl b.big{font-size:22px;display:block;margin:4px 0}.rgl.bull b.big{color:var(--green)}.rgl.bear b.big{color:var(--red)}.rgl.side b.big{color:#6c8cff}
.rgh{margin-top:10px;font-size:13px}.rgh b{font-size:14px}
.rgbar{display:flex;height:36px;border-radius:10px;overflow:hidden;background:var(--bd)}
.sg{height:100%;min-width:2px;color:#fff;font-size:11px;line-height:36px;padding:0 6px;overflow:hidden;white-space:nowrap;text-overflow:ellipsis}
.sg.base.bull{background:var(--green)}.sg.base.bear{background:var(--red)}.sg.base.side{background:#6c8cff}.sg.base.bias{opacity:.6}
.sg.rebase{background:repeating-linear-gradient(45deg,var(--bd) 0 6px,transparent 6px 12px);color:var(--mut)}
.sg.pre{background:#9aa3b2}.sg.caution{background:#ffb020}.sg.lock{background:#e5384f}
.rgt{display:flex;justify-content:space-between;color:var(--mut);font-size:11px;margin:4px 2px 8px;font-variant-numeric:tabular-nums}
.rgk{display:flex;flex-wrap:wrap;gap:6px 14px;font-size:12px;color:var(--mut);margin-bottom:8px}.rgk i{display:inline-block;width:10px;height:10px;border-radius:3px;margin-right:5px;vertical-align:-1px}
.rgw{margin:0;padding-left:18px;color:var(--mut);font-size:12.5px;line-height:1.7}
@media(max-width:860px){.rg{grid-template-columns:1fr}}
.combo{grid-template-columns:1.25fr 1fr 1fr 1fr 1.1fr}
@media(max-width:1000px){.combo{grid-template-columns:1fr 1fr}}
.sg.closed{background:repeating-linear-gradient(135deg,#4a4f5c 0 6px,#6b7180 6px 12px);color:#e8eaf0}
.mkf{color:var(--mut);font-size:12px;line-height:1.7;margin:10px 2px 0}
.ticks{display:flex;align-items:center;gap:10px;flex-wrap:wrap;font-variant-numeric:tabular-nums}
.ticks .t{font-weight:700;font-size:13.5px;color:var(--tx)}
.ticks .t small{font-weight:600;font-size:12px;margin-left:2px}
.ticks .sep{width:1px;height:16px;background:var(--bd)}
.summary{margin:12px 0 0;padding:12px 16px;border-radius:14px;background:var(--card);border:1px solid var(--bd);
  font-size:14px;line-height:1.55;color:var(--tx);display:flex;gap:10px;align-items:flex-start;flex-wrap:wrap}
.summary b{color:var(--gold)}
.summary .pill{margin-left:auto}
.ct td.act.has{color:var(--tx);font-weight:700}
.ct td.act.has::after{content:"";display:inline-block;width:6px;height:6px;border-radius:50%;background:var(--green);margin-left:6px;vertical-align:middle}
.ct tr.got-act{background:rgba(34,197,94,.06)}
</style></head><body>
<header><div class="wrap hrow">
  <div class="brand"><div class="logo">🥇</div>
    <div><h1>XAUUSD News Dashboard</h1><div class="sub">ข่าว + ปฏิทิน USD ที่กระทบทองคำ · ประเมินรวม · แปลไทยอัตโนมัติ</div></div></div>
  <div class="live" style="display:flex;align-items:center;gap:12px;flex-wrap:wrap">
    <div class="ticks" id="ticks">
      <div class="t" id="gold-px">ทอง –</div>
      <div class="sep"></div>
      <div class="t" id="dxy-px">DXY –</div>
      <div class="sep"></div>
      <div class="t" id="us10y-px">US10Y –</div>
    </div>
    <span class="dot"></span><span id="upd">กำลังโหลด…</span>
    <button class="btn" id="refresh">↻ รีเฟรช</button></div>
</div></header>

<main class="wrap">
  <div class="summary" id="summary"><span>กำลังโหลดสรุป…</span></div>
  <section class="bias neu" id="bias">
    <div class="big"><div class="sym" id="b-sym">◆</div>
      <div class="lbl"><small>ภาพรวมทิศทางทองจากข่าวล่าสุด (<span id="b-win">3</span> ชม.)</small><b id="b-txt">กำลังคำนวณ…</b></div></div>
    <div><div class="meter"><i class="g" id="m-g" style="width:50%"></i><i class="r" id="m-r" style="width:50%"></i></div>
      <div class="mlab"><span class="g" id="l-g">▲ ขาขึ้น –</span><span class="r" id="l-r">▼ ขาลง –</span></div></div>
  </section>

  <section class="cal" id="advice" style="margin-bottom:14px">
    <div class="chead"><h2>🎯 คำแนะนำการตัดสินใจ (ใช้ร่วมกับกราฟ)</h2><span class="pill" id="adv-pill">รอข้อมูล…</span></div>
    <div id="adv-body" style="font-size:14.5px;line-height:1.7;color:var(--tx)"></div>
  </section>

  <section class="cal" id="regime">
    <div class="chead"><h2>🧭 คาดการณ์สภาวะตลาด · Sideway / Trend และช่วงเวลา</h2><span class="pill" id="rg-pill">รอข้อมูล…</span></div>
    <div class="rg" id="rg-body"></div>
  </section>
  <section class="cal">
    <div class="chead"><h2>📅 ข่าวหลัก USD ที่กระทบ XAUUSD · ประเมินร่วมกับข่าวพาดหัว</h2>
      <div style="display:flex;gap:8px;align-items:center"><span class="pill" id="cal-st">กำลังโหลด…</span>
      <div class="seg" id="cal-view"><button data-v="now" class="on">ปัจจุบัน</button><button data-v="week">ทั้งสัปดาห์</button><button data-v="theme">หัวข้อ</button></div></div></div>
    <div id="cal-lock"></div><div class="combo" id="combo"></div><div id="cal-body"></div>
  </section>
  <section class="cal" id="market">
    <div class="chead"><h2>📊 ตัวขับทอง: ดอลลาร์ · ดอกเบี้ย · ภาพใหญ่</h2><span class="pill" id="mk-pill">กำลังโหลด…</span></div>
    <div id="mk-body"></div>
  </section>
  <section class="stats">
    <div class="stat g"><b id="s-total">–</b><span>ข่าวทั้งหมด</span></div>
    <div class="stat up"><b id="s-bull">–</b><span>▲ ข่าวหนุนทอง</span></div>
    <div class="stat dn"><b id="s-bear">–</b><span>▼ ข่าวกดดันทอง</span></div>
    <div class="stat w"><b id="s-war">–</b><span>⚔ สงคราม/ภูมิรัฐศาสตร์</span></div>
    <div class="stat ok"><b id="s-src">–</b><span>แหล่งข่าวที่ใช้งานได้</span></div>
  </section>

  <section class="tools">
    <div class="search"><input id="q" placeholder="ค้นหา เช่น fed, cpi, gold, ทอง, สงคราม"></div>
    <select id="src"><option value="">ทุกแหล่งข่าว</option></select>
    <div class="seg" id="lang">
      <button data-l="both" class="on">ไทย + EN</button><button data-l="th">ไทย</button><button data-l="en">EN</button>
    </div>
  </section>
  <section class="tools"><div class="chips" id="chips">
    <button class="chip on" data-c="all">ทั้งหมด</button>
    <button class="chip" data-c="bull">▲ ขาขึ้น</button>
    <button class="chip" data-c="bear">▼ ขาลง</button>
    <button class="chip" data-c="hot">● สำคัญ</button>
    <button class="chip" data-c="war">⚔ สงคราม</button>
  </div></section>
  <div class="src-status" id="status"></div>

  <section class="grid" id="list"><div class="skel"></div><div class="skel"></div><div class="skel"></div><div class="skel"></div></section>
</main>
<footer class="wrap">การวิเคราะห์ทิศทางเป็นการประเมินอัตโนมัติจากคำในพาดหัว/สรุปข่าว (rule-based) ใช้ประกอบการตัดสินใจเท่านั้น ไม่ใช่คำแนะนำการลงทุน · แปลไทยโดย <span id="eng">–</span></footer>

<script>
const $=id=>document.getElementById(id);
let ALL=[], cat="all", lang="both", left=120, total=120, MAXH=3;
const S={bull:{sym:"▲",txt:"ขาขึ้น",cls:"bull"},bear:{sym:"▼",txt:"ขาลง",cls:"bear"},neutral:{sym:"◆",txt:"ไม่ชัดเจน",cls:"neu"}};
const STR=["","อ่อน","ปานกลาง","แรง"];
const esc=s=>(s||"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
function ago(t){const s=Math.max(0,Date.now()/1000-t);
  if(s<3600)return Math.max(1,Math.floor(s/60))+" นาทีที่แล้ว";
  if(s<86400)return Math.floor(s/3600)+" ชม.ที่แล้ว";
  return Math.floor(s/86400)+" วันที่แล้ว"}

function bias(){
  const now=Date.now()/1000; let b=0,r=0;
  ALL.forEach(i=>{const age=(now-i.time)/3600; if(age>MAXH||i.sent==="neutral")return;
    const w=Math.abs(i.sscore)*Math.pow(0.5,age/(MAXH/2)); i.sent==="bull"?b+=w:r+=w;});
  const sum=b+r, bp=sum?Math.round(b/sum*100):50, rp=100-bp;
  $("m-g").style.width=bp+"%"; $("m-r").style.width=rp+"%";
  $("l-g").textContent="▲ ขาขึ้น "+(sum?bp+"%":"–"); $("l-r").textContent="▼ ขาลง "+(sum?rp+"%":"–");
  let k="neu",sym="◆",txt="เป็นกลาง / ยังไม่ชัดเจน";
  if(sum&&bp>=58){k="bull";sym="▲";txt="เอนเอียงขาขึ้น (Bullish)"}
  else if(sum&&rp>=58){k="bear";sym="▼";txt="เอนเอียงขาลง (Bearish)"}
  $("bias").className="bias "+k; $("b-sym").textContent=sym; $("b-txt").textContent=txt;
}

function render(){
  const q=$("q").value.trim().toLowerCase();
  const rows=ALL.filter(i=>{
    if(q && !(i.title.toLowerCase().includes(q) || (i.title_th||"").includes(q))) return false;
    if(cat==="bull") return i.sent==="bull";
    if(cat==="bear") return i.sent==="bear";
    if(cat==="hot") return i.hot;
    if(cat==="war") return i.war;
    return true;
  });
  $("list").innerHTML = rows.map(i=>{
    const th=i.title_th, main=(lang==="en"||!th)?i.title:th, m=S[i.sent]||S.neutral;
    const sub=(lang==="both"&&th)?`<p class="en">${esc(i.title)}</p>`:"";
    const why=(i.reasons&&i.reasons.length)?`<div class="why">${i.reasons.map(x=>`<span>${esc(x)}</span>`).join("")}</div>`:"";
    const sc=i.sent==="neutral"?"":`${STR[i.sstrength]} · ${i.sscore>0?"+":""}${i.sscore}`;
    return `<article class="card s-${i.sent}">
      <div class="top">
        <div class="meta"><span class="src">${esc(i.source)}</span><span>· ${ago(i.time)}</span>
          ${i.official?'<span class="badge" style="background:rgba(110,168,255,.16);color:var(--blue)">🏛 ทางการ</span>':""}${i.dups?`<span class="badge" style="background:var(--card2);color:var(--mut)" title="${esc((i.also||[]).join(", "))}">+${i.dups} แหล่ง</span>`:""}${i.war?'<span class="badge war">⚔ สงคราม</span>':""}${i.hot?'<span class="badge hot">● สำคัญ</span>':""}</div>
        <div class="sent ${m.cls}"><span class="ic">${m.sym}</span><span><b>${m.txt}</b>${sc?`<small>${sc}</small>`:""}</span></div>
      </div>
      <h3 class="th">${esc(main)}</h3>${sub}${why}
      <a class="read" href="${esc(i.link)}" target="_blank" rel="noopener noreferrer">อ่านข่าวต้นฉบับ ↗</a>
    </article>`}).join("") || '<div class="empty">ไม่พบข่าวตามเงื่อนไขที่เลือก</div>';
}

async function load(){
  try{
    const s=$("src").value;
    const r=await fetch("/api/news"+(s?"?source="+encodeURIComponent(s):""));
    const d=await r.json();
    ALL=d.items; total=left=d.refresh_seconds||120; MAXH=d.max_age_hours||3; $("eng").textContent=d.engine==="claude"?"Claude":"Google Translate (ยังไม่ได้ตั้ง API key)";
    $("s-total").textContent=ALL.length;
    $("s-bull").textContent=ALL.filter(i=>i.sent==="bull").length;
    $("s-bear").textContent=ALL.filter(i=>i.sent==="bear").length;
    $("s-war").textContent=ALL.filter(i=>i.war).length;
    const ent=Object.entries(d.status), ok=ent.filter(([,v])=>v.state==="ok").length;
    $("s-src").textContent=ok+"/"+ent.length;
    $("status").innerHTML=ent.map(([k,v])=>`<span class="pill ${v.state==="ok"?"ok":"bad"}" title="${esc(v.state)}">${esc(k)} ${v.state==="ok"?v.count:"✗"}</span>`).join("");
    if($("src").options.length===1) ent.forEach(([k])=>$("src").add(new Option(k,k)));
    bias(); renderMaster(); render();
  }catch(e){ $("list").innerHTML='<div class="empty">โหลดข่าวไม่สำเร็จ ลองรีเฟรชอีกครั้ง</div>'; }
}
setInterval(()=>{left--; $("upd").textContent=left>0?`รีเฟรชใน ${left} วิ`:"กำลังอัปเดต…"; if(left<=0){left=total;load()}},1000);
$("refresh").onclick=load; $("src").onchange=load; $("q").oninput=render;
$("chips").onclick=e=>{const b=e.target.closest(".chip"); if(!b)return; cat=b.dataset.c;
  document.querySelectorAll(".chip").forEach(x=>x.classList.toggle("on",x===b)); render()};
$("lang").onclick=e=>{const b=e.target.closest("button"); if(!b)return; lang=b.dataset.l;
  document.querySelectorAll("#lang button").forEach(x=>x.classList.toggle("on",x===b)); render()};
load();

let CAL=null, calView="now", needScroll=true, alertOn=false, notified={};
const RES={info:["🎤 ไม่มีตัวเลข","neu"],bull:["▲ หนุนทอง","bull"],bear:["▼ กดดันทอง","bear"],flat:["◆ ตรงตามคาด","neu"],none:["– ไม่มีค่าคาด","neu"],wait:["⏳ รอประกาศ","neu"]};
const VD={bull:"เอนเอียงขาขึ้น",bear:"เอนเอียงขาลง",neutral:"เป็นกลาง"};
const AG={agree:"ตัวเลขกับข่าวไปทางเดียวกัน",conflict:"ตัวเลขกับข่าวขัดแย้ง — ระวัง/รอยืนยัน",mixed:"สัญญาณยังไม่ชัด"};
const CF={high:"ความเชื่อมั่นสูง",mid:"ปานกลาง",low:"ต่ำ"};
const tm=(t,d)=>new Date(t*1000).toLocaleString("th-TH",Object.assign({timeZone:"Asia/Bangkok",hour:"2-digit",minute:"2-digit",hour12:false},d?{weekday:"short",day:"numeric",month:"short"}:{}));
const imp={High:"แดง",Medium:"ส้ม"};
const tmw=t=>new Date(t*1000).toLocaleString("th-TH",{timeZone:"Asia/Bangkok",weekday:"short",hour:"2-digit",minute:"2-digit",hour12:false});
const gz=v=>`<div class="gz"><i style="left:${v>=0?50:50+v/2}%;width:${Math.abs(v)/2}%;background:${v>=0?"var(--green)":"var(--red)"}"></i></div>`;
const cls=v=>v>=20?"bull":v<=-20?"bear":"neu";
const sgn=v=>(v>0?"+":"")+v;
function calRow(e,showDay,now){let r=RES[e.res]||RES.wait;
  if(e.res==="info")r=[e.ts>now?"🎤 ระวังผันผวน":"🎤 ผ่านไปแล้ว · ไม่มีตัวเลข","neu"];
  const hasAct=!!(e.actual&&String(e.actual).trim());
  // ผลต่อทอง: ถ้ามีผลจริงแล้วโชว์ทิศชัด + คะแนน
  let impactChip=`<span class="chipr ${r[1]}">${r[0]}</span>`;
  if(hasAct&&e.res!=="info"&&e.res!=="wait"&&e.res!=="none"){
    const sc=(e.score!=null&&e.score!==0)?` ${e.score>0?"+":""}${Number(e.score).toFixed(1)}`:"";
    const lab=e.res==="bull"?"▲ หนุนทอง"+sc:e.res==="bear"?"▼ กดดันทอง"+sc:e.res==="flat"?"◆ ตามคาด":r[0];
    impactChip=`<span class="chipr ${r[1]}">${lab}</span>`;
  }else if(hasAct&&(e.res==="none"||e.res==="wait")){
    impactChip=`<span class="chipr neu">มีผลจริง · ประเมินไม่ได้</span>`;
  }
  return `<tr class="${e.next?"nx":""}${e.ts<now?" past":""}${hasAct?" got-act":""}"><td class="num">${tm(e.ts,showDay)}</td><td><span class="imp ${esc(e.impact)}" title="${imp[e.impact]||""}"></span></td>
  <td>${esc(e.title)}<span class="tag">${esc(e.theme_th)}</span>${e.next?'<span class="tag" style="color:var(--gold)">ถัดไป</span>':""}${hasAct?'<span class="tag" style="color:var(--green)">มีผลจริง</span>':""}</td>
  <td class="num act${hasAct?" has":""}">${hasAct?esc(e.actual):"–"}</td><td class="num">${esc(e.forecast)||"–"}</td><td class="num">${esc(e.previous)||"–"}</td>
  <td>${impactChip}</td></tr>`}
function calTable(rows,showDay,now){let h="",marked=false;
  rows.forEach(e=>{if(!marked&&e.ts>now){h+='<tr class="nowline" id="nowrow"><td colspan="7">▼ ตอนนี้ '+tm(now)+' ▼</td></tr>';marked=true}h+=calRow(e,showDay,now)});
  if(!marked&&rows.length)h+='<tr class="nowline" id="nowrow"><td colspan="7">▲ ตอนนี้ '+tm(now)+' — ไม่มีข่าวถัดไปในช่วงนี้</td></tr>';
  return `<div class="tw"><table class="ct"><thead><tr><th>วัน · เวลา (ไทย)</th><th></th><th>ข่าว / หัวข้อ</th><th>ผลจริง</th><th>คาด</th><th>ก่อนหน้า</th><th>ผลต่อทอง</th></tr></thead><tbody>${h}</tbody></table></div>`}
function renderCal(){ if(!CAL)return; const c=CAL.combined, now=CAL.now, st=CAL.status;
  const bad=st.schedule!=="ok"||st.actuals!=="ok"||st.stale;
  $("cal-st").className="pill "+(bad?"bad":"ok");
  const ag=st.ok_t?Math.max(0,Math.round((now-st.ok_t)/60)):0,okt=st.ok_t?tm(st.ok_t,true)+" (เก่า "+(ag>=60?Math.floor(ag/60)+" ชม. "+ag%60+" นาที":ag+" นาที")+")":"";
  $("cal-st").title=st.detail||"";
  const src=st.source||"FF";
  $("cal-st").textContent=st.local?"ใช้ไฟล์ "+st.local_name+" ที่เซฟเอง (ออนไลน์: "+st.schedule+") · ไฟล์เมื่อ "+okt:st.hit_429&&st.schedule==="ok"?src+" (FF โดน 429 ใช้สำรอง) · "+okt:st.schedule==="HTTP 429"?"FF จำกัดความถี่ (429) — พักดึง ~40 นาที · "+(okt?"ข้อมูลเมื่อ "+okt:"ยังไม่มีแคช"):st.stale?"ดึงใหม่ไม่ได้ ("+st.schedule+") · "+(okt?"ข้อมูลเมื่อ "+okt:"ยังไม่มีแคช")+" · ลองใหม่ทุก 3 นาที":st.partial?"ดึงได้ไม่ครบ เติมจากแคช · "+okt:st.schedule!=="ok"?"ดึงตารางไม่ได้":st.actuals!=="ok"&&st.actuals!=="ข้าม (โดน 429)"?"ไม่มีค่าจริง ("+st.actuals+") · "+okt:src+" อัปเดต "+okt;
  $("cal-lock").innerHTML=c.lock?`<div class="lock">⛔ ช่วงข่าวแรง: ${esc(c.lock)} (${tm(c.lock_ts)}) — งดเปิดออเดอร์ใหม่ ก่อน 30 นาที / หลัง 15 นาที และรอ M15 ยืนยัน</div>`:"";
  const o=CAL.outlook,mk=c.mkt,ML=mlabel(c,o),W=c.w||{},wt=[["cal","ตัวเลข"],["news","ข่าว"],["mkt","ตลาด"]].filter(x=>W[x[0]]).map(x=>x[1]+" "+Math.round(W[x[0]]*100)+"%").join(" + ");
  $("combo").innerHTML=`<div class="cbox ${ML.cls}"><small>คำตัดสินรวม (${wt})</small><b>${ML.txt} ${sgn(c.total)}</b>${gz(c.total)}
    <small style="margin-top:6px">${why(c)} · เชื่อมั่น${CF[c.conf]}</small></div>
    <div class="cbox ${cls(c.cal)}"><small>ตัวเลข USD ที่ออกแล้ว</small><b>${c.has_cal?sgn(c.cal):"–"}</b>${gz(c.has_cal?c.cal:0)}<small style="margin-top:6px">${c.has_cal?"จริง vs คาด · CPI/NFP/เฟด ค้างนาน 36 ชม. ข่าวรองจางเร็วกว่า":"ยังไม่มีค่าจริงใน 4 วัน"}</small></div>
    <div class="cbox ${cls(c.news)}"><small>ข่าวพาดหัวล่าสุด</small><b>${sgn(c.news)}</b>${gz(c.news)}<small style="margin-top:6px">จากการ์ดข่าวด้านล่าง</small></div>
    <div class="cbox ${mk==null?"":cls(mk)}"><small>ตลาด: ดอลลาร์/ดอกเบี้ย</small><b>${mk==null?"–":sgn(mk)}</b>${gz(mk==null?0:mk)}<small style="margin-top:6px">${mk==null?"ยังไม่มีข้อมูลตลาดสด (ตลาดปิด/ดึงไม่ได้)":"DXY · yield · EUR/USD · USD/JPY เทียบราคาปิดก่อนหน้า"}</small></div>
    <div class="cbox"><small>ข่าวส้ม/แดงถัดไป</small><div class="cd" id="cd">–</div><small id="cdname"></small>
      <button class="btn" id="alert-btn">${alertOn?"🔔 แจ้งเตือน: เปิด":"🔕 แจ้งเตือน: ปิด"}</button>
      <small style="margin-top:6px">แจ้งก่อนข่าวแดง 30 นาที (เปิดแท็บค้างไว้) · + หนุนทอง − กดดัน · ±20 = มีทิศ</small></div></div>`;
  if(calView==="now"||calView==="week"){const rows=calView==="week"?CAL.events:CAL.events.filter(e=>e.ts>now-172800&&e.ts<now+259200);
    $("cal-body").innerHTML=rows.length?calTable(rows,true,now):'<div class="empty">'+(st.schedule!=="ok"?"ยังไม่มีข้อมูลปฏิทิน — ดึงจาก Forex Factory ไม่ได้ ("+esc(st.schedule)+")":"ไม่มีข่าว USD กล่องส้ม/แดงในช่วงนี้ (ย้อนหลัง 2 วัน – ล่วงหน้า 3 วัน)")+'</div>'}
  else{$("cal-body").innerHTML='<div class="tgrid">'+Object.entries(CAL.themes).filter(([k,t])=>t.released+t.upcoming>0).map(([k,t])=>{
    const ev=CAL.events.filter(e=>e.theme===k).slice(-4);
    return `<div class="tcard ${t.res==="neutral"?"":t.res}"><h4><span>${esc(t.name)}</span><span class="chipr ${t.res==="bull"?"bull":t.res==="bear"?"bear":"neu"}">${t.res==="bull"?"▲":t.res==="bear"?"▼":"◆"} ${sgn(t.score)}</span></h4>
      <p>ออกแล้ว ${t.released} · รอประกาศ ${t.upcoming}</p>`+ev.map(e=>`<p>${tm(e.ts,true)} · ${esc(e.title)} · <b style="color:var(--tx)">${esc(e.actual)||"รอ"}</b> / คาด ${esc(e.forecast)||"–"}</p>`).join("")+`</div>`}).join("")+"</div>"}
  scrollNow();updateNext();renderRegime();renderMarket();renderMaster()}
async function loadCal(){try{CAL=await (await fetch("/api/calendar")).json();renderCal()}catch(e){$("cal-st").className="pill bad";$("cal-st").textContent="โหลดปฏิทินไม่สำเร็จ"}}
$("cal-view").onclick=e=>{const b=e.target.closest("button");if(!b)return;calView=b.dataset.v;needScroll=true;
  document.querySelectorAll("#cal-view button").forEach(x=>x.classList.toggle("on",x===b));renderCal()};
const lv=(v,a,b,c)=>v>=20?a:v<=-20?b:c;
function why_(c){return why(c)}
function why(c){if(!c.has_cal&&c.mkt==null)return "ใช้ข่าวพาดหัวอย่างเดียว (ยังไม่มีค่าจริงจากปฏิทินและข้อมูลตลาด)";
  if(c.agree==="agree")return "ทุกองค์ประกอบไปทางเดียวกัน";if(c.agree==="conflict")return "องค์ประกอบขัดแย้งกัน — รอยืนยัน";
  const p=[];if(c.has_cal)p.push("ตัวเลข USD "+lv(c.cal,"หนุนทอง","กดดันทอง","เป็นกลาง"));p.push("ข่าว"+lv(c.news,"หนุนทอง","กดดันทอง","เป็นกลาง"));
  if(c.mkt!=null)p.push("ตลาด"+lv(c.mkt,"หนุนทอง","กดดันทอง","เป็นกลาง"));return p.join(" · ")}
function mlabel(c,o){const t=c.total,side=!o||o.regime==="sideway",d=t>0?"ขึ้น":"ลง";
  if(side)return{txt:"Sideway"+(Math.abs(t)>=10?" · เอนไป"+d:""),cls:"neu"};
  return{txt:(o.regime==="trend"?"Trend ขา"+d:"เอนเอียงขา"+d+" (Trend อ่อน)"),cls:t>0?"bull":"bear"}}
function renderAdvice(){
  if(!CAL||!CAL.combined)return;
  const c=CAL.combined,o=CAL.outlook,t=c.total,side=o&&o.regime==="sideway";
  const nowKind=o?o.now_kind:"base";
  let pill="ok",title="",lines=[];
  if(nowKind==="lock"){
    pill="bad"; title="⛔ งดเปิดออเดอร์ใหม่";
    lines=["อยู่ในช่วงข่าวแรง (30 นาทีก่อน – 15 นาทีหลัง)","รอให้ข่าวผ่านและดูปฏิกิริยาบน M15 ก่อนตัดสินใจ"];
  }else if(nowKind==="closed"){
    pill="bad"; title="ตลาดปิดสุดสัปดาห์";
    lines=["รอเปิดตลาดแล้วประเมินใหม่","ใช้เวลานี้ดูโครงสร้างกราฟและโซนสำคัญ"];
  }else if(nowKind==="caution"){
    pill="bad"; title="ช่วงผันผวนหลังข่าว — ระวัง";
    lines=["ราคาอาจเหวี่ยงแรงใน 30–60 นาทีนี้","ถ้าจะเข้า ใช้ขนาดเล็กและตั้ง SL ชัด"];
  }else if(nowKind==="pre"){
    title="รอข่าวสำคัญ — ตลาดมักนิ่งแคบ";
    lines=["หลีกเลี่ยงการเปิดออเดอร์ใหญ่ก่อนข่าวแดง","รอผลแล้วค่อยตามทิศทาง"];
  }else if(side||Math.abs(t)<20){
    title="Sideway / ทิศทางยังไม่ชัด";
    lines=["ไม่ chase ราคา","รอ breakout ชัดหรือข่าวใหม่ที่มีทิศ","เน้น trade ช่วงสั้น ๆ หรือรอดู"];
  }else if(t>=40){
    title="Trend ขาขึ้นค่อนข้างชัด — เน้น Long";
    lines=["Prefer Long บน pullback / โซน지지","หลีกเลี่ยงการไล่ Short ทวนเทรนด์","ยืนยันด้วยโครงสร้างกราฟ + EMA ก่อนเข้า"];
  }else if(t>=20){
    title="เอนเอียงขาขึ้น — หาจังหวะ Long";
    lines=["Long บนการย่อตัวมีโอกาสดีกว่า","ถ้าจะ Short ต้องมีเหตุผลจากกราฟชัดเจน","ระวังข่าวแดงที่อาจพลิกทิศ"];
  }else if(t<=-40){
    title="Trend ขาลงค่อนข้างชัด — เน้น Short";
    lines=["Prefer Short บน pullback / โซนต้าน","หลีกเลี่ยงการไล่ Long ทวนเทรนด์","ยืนยันด้วยโครงสร้างกราฟ + EMA ก่อนเข้า"];
  }else{
    title="เอนเอียงขาลง — หาจังหวะ Short";
    lines=["Short บนการดีดขึ้นมีโอกาสดีกว่า","ถ้าจะ Long ต้องมีเหตุผลจากกราฟชัดเจน","ระวังข่าวที่หนุนทองฉับพลัน"];
  }
  if(o&&o.next&&o.next.impact==="High"){
    const mins=Math.round((o.next.ts-CAL.now)/60);
    if(mins>0&&mins<=180) lines.push("ข่าวแดงถัดไปใน ~"+mins+" นาที ("+esc(o.next.title)+") — ระวังการเปิดออเดอร์ใหญ่");
  }
  lines.push("⚠ ใช้ประกอบการตัดสินใจเท่านั้น ไม่ใช่สัญญาณเข้าออเดอร์โดยตรง — ต้องดูกราฟร่วมด้วย");
  $("adv-pill").className="pill "+pill;
  $("adv-pill").textContent=nowKind==="lock"||nowKind==="caution"?"ระวัง":(side?"Sideway":t>0?"Bullish":"Bearish");
  $("adv-body").innerHTML=`<b style="font-size:16px">${title}</b><ul style="margin:10px 0 0;padding-left:20px">${lines.map(x=>"<li>"+x+"</li>").join("")}</ul>`;
}
function tickHtml(label, d, kind){
  if(!d||d.px==null) return `${label} <span style="color:var(--mut)">–</span>`;
  const chg=d.chg, col=chg==null?"var(--tx)":(chg>=0?"var(--green)":"var(--red)");
  const arrow=chg==null?"":(chg>=0?" ▲":" ▼");
  let pxTxt;
  if(kind==="gold") pxTxt="$"+d.px.toFixed(1);
  else if(kind==="yield") pxTxt=d.px.toFixed(3)+"%";
  else pxTxt=d.px.toFixed(2);
  const chgTxt=chg==null?"":((chg>=0?"+":"")+Number(chg).toFixed(kind==="yield"?1:2)+(kind==="yield"?"bp":"%"));
  return `${label} <span style="color:${col}">${pxTxt}${arrow} <small>${chgTxt}</small></span>`;
}
function renderGold(){
  const m=CAL&&CAL.market;
  const gEl=$("gold-px"), dEl=$("dxy-px"), yEl=$("us10y-px");
  if(gEl){gEl.innerHTML=tickHtml("ทอง", m&&m.gold, "gold"); gEl.title=(m&&m.gold&&m.gold.fresh)?"XAUUSD live":"ข้อมูลทองอาจเก่า"}
  if(dEl){dEl.innerHTML=tickHtml("DXY", m&&m.dxy, "dxy"); dEl.title="ดัชนีดอลลาร์"}
  if(yEl){yEl.innerHTML=tickHtml("US10Y", m&&m.us10y, "yield"); yEl.title="ผลตอบแทนพันธบัตร 10 ปี"}
}
function adviceOneLiner(c,o){
  const t=c.total, side=o&&o.regime==="sideway", nowKind=o?o.now_kind:"base";
  if(nowKind==="lock") return "งดเปิดออเดอร์ — ช่วงข่าวแรง";
  if(nowKind==="closed") return "ตลาดปิดสุดสัปดาห์ — รอเปิดแล้วประเมินใหม่";
  if(nowKind==="caution") return "ช่วงผันผวนหลังข่าว — ระวังขนาดไม้";
  if(nowKind==="pre") return "รอข่าวสำคัญ — เลี่ยงเปิดออเดอร์ใหญ่";
  if(side||Math.abs(t)<20) return "Sideway — รอย่อ/breakout ชัด";
  if(t>=40) return "Trend ขาขึ้น — เน้น Long บนย่อ";
  if(t>=20) return "เอนเอียงขาขึ้น — หาจังหวะ Long บนย่อ";
  if(t<=-40) return "Trend ขาลง — เน้น Short บนดีด";
  return "เอนเอียงขาลง — หาจังหวะ Short บนดีด";
}
function renderSummary(){
  const el=$("summary"); if(!el||!CAL||!CAL.combined)return;
  const c=CAL.combined,o=CAL.outlook,L=mlabel(c,o),m=CAL.market||{};
  const g=m.gold, goldTxt=(g&&g.px!=null)?("$"+g.px.toFixed(1)): "–";
  let nextTxt="ไม่มีข่าวแดงใกล้ ๆ";
  if(o&&o.next){
    const mins=Math.max(0,Math.round((o.next.ts-CAL.now)/60));
    const tstr=mins>=60?Math.floor(mins/60)+" ชม. "+(mins%60)+" น.":mins+" น.";
    nextTxt="ข่าว"+((o.next.impact==="High")?"แดง":"ส้ม")+"ถัดไป "+tstr+" ("+o.next.title+")";
  }
  // สรุปผลจริงล่าสุดที่ออกแล้ว
  const released=(CAL.events||[]).filter(e=>e.actual&&String(e.actual).trim()&&e.ts<=CAL.now)
    .sort((a,b)=>b.ts-a.ts).slice(0,2);
  let actTxt="";
  if(released.length){
    actTxt=released.map(e=>{
      const dir=e.res==="bull"?"หนุนทอง":e.res==="bear"?"กดดันทอง":e.res==="flat"?"ตามคาด":"–";
      return e.title+" "+e.actual+" → "+dir;
    }).join(" · ");
  }else actTxt="ยังไม่มีผลจริงใหม่";
  const tip=adviceOneLiner(c,o);
  const pillCls=L.cls==="bull"?"ok":L.cls==="bear"?"bad":"ok";
  el.innerHTML=`<span><b>${L.txt}</b> · ทอง ${goldTxt} · ${esc(nextTxt)} · <b>${esc(tip)}</b></span>
    <span class="pill ${pillCls}">${c.has_cal?"ตัวเลข "+sgn(c.cal):"รอตัวเลข"} · ข่าว ${sgn(c.news)}</span>
    <span style="width:100%;color:var(--mut);font-size:12.5px">ผลจริงล่าสุด: ${esc(actTxt)}</span>`;
}
function renderMaster(){if(!CAL||!CAL.combined)return;const c=CAL.combined,L=mlabel(c,CAL.outlook),bp=Math.round((c.total+100)/2);
  $("bias").className="bias "+L.cls;$("b-sym").textContent=L.cls==="bull"?"▲":L.cls==="bear"?"▼":"◆";$("b-txt").textContent=L.txt;
  document.querySelector("#bias .lbl small").textContent="คำตัดสินรวม · ข่าว "+sgn(c.news)+" · ตัวเลข "+(c.has_cal?sgn(c.cal):"–")+" · ตลาด "+(c.mkt==null?"–":sgn(c.mkt))+" → รวม "+sgn(c.total);
  $("m-g").style.width=bp+"%";$("m-r").style.width=(100-bp)+"%";$("l-g").textContent="▲ แรงส่งขึ้น "+bp+"%";$("l-r").textContent="▼ แรงส่งลง "+(100-bp)+"%";
  renderAdvice();renderGold();renderSummary()}
const f1=(v,u)=>v==null?"–":(v>0?"+":"")+v.toFixed(u==="bp"?1:2)+(u==="bp"?" bp":"%");
const fpx=d=>d.px==null?"–":d.unit==="bp"?d.px.toFixed(3)+"%":d.key==="EURUSD"?d.px.toFixed(4):d.px.toFixed(2);
const fas=d=>d.asof==null?"–":typeof d.asof==="string"?d.asof:tm(d.asof,true);
const mcard=(t,v,sub,k)=>`<div class="tcard ${k||""}"><h4><span>${t}</span></h4><p style="color:var(--tx);font-size:14px">${v}</p><p>${sub}</p></div>`;
function renderMarket(){const m=CAL&&CAL.market;if(!m)return;const n=m.n,er=Object.entries(m.errors||{}),B=m.big||{};
  $("mk-pill").className="pill "+(n==null||er.length?"bad":"ok");
  $("mk-pill").textContent=n==null?"ยังไม่มีข้อมูลตลาดสดสำหรับคำนวณ (ตลาดปิด/ดึงไม่ได้)":"คะแนนตลาด "+sgn(n)+(er.length?" · ดึงไม่ได้ "+er.length+" รายการ":"");
  const eff=d=>!d.w?["neu","แสดงอย่างเดียว"]:d.score>0.15?["bull","▲ หนุนทอง"]:d.score<-0.15?["bear","▼ กดดันทอง"]:["neu","◆ เป็นกลาง"];
  const rows=m.drivers.map(d=>{const e=eff(d);return `<tr class="${d.fresh?"":"past"}"><td>${esc(d.name)}${d.fresh?"":'<span class="tag">ข้อมูลเก่า</span>'}</td><td class="num">${fpx(d)}</td><td class="num">${f1(d.chg,d.unit)}</td><td class="num">${f1(d.chg1h,d.unit)}</td><td><span class="chipr ${e[0]}">${e[1]}</span></td><td class="num">${fas(d)}</td></tr>`}).join("");
  const cards=[];
  if(B.COT){const x=B.COT,ch=x.prev_net==null?null:x.net-x.prev_net;
    cards.push(mcard("COT ทองคำ (Managed Money)","ถือสุทธิ "+Math.round(x.net).toLocaleString()+" สัญญา"+(ch==null?"":" ("+(ch>=0?"+":"")+Math.round(ch).toLocaleString()+" จากสัปดาห์ก่อน)"),"ข้อมูล ณ "+esc(x.date)+" · ประกาศทุกศุกร์ ล่าช้า ~3 วัน",ch==null?"":ch>0?"bull":"bear"))}
  else cards.push(mcard("COT ทองคำ","ยังไม่มีข้อมูล",esc((m.errors||{}).COT||"รอดึงข้อมูล")));
  if(B.GDELT&&B.GDELT.ratio!=null){const r=B.GDELT.ratio;
    cards.push(mcard("ความร้อนข่าวสงคราม (GDELT)","×"+r.toFixed(2)+" "+(r>=1.5?"ร้อนขึ้นมาก":r>=1.15?"ร้อนขึ้น":r<=0.85?"เบาลง":"ปกติ"),"ปริมาณข่าวสงคราม/คว่ำบาตร 3 ชม.ล่าสุด เทียบเฉลี่ย 24 ชม."))}
  else cards.push(mcard("ความร้อนข่าวสงคราม (GDELT)","ยังไม่มีข้อมูล",esc((m.errors||{}).GDELT||"รอดึงข้อมูล")));
  if(m.ratio!=null)cards.push(mcard("อัตราส่วนทอง/เงิน",m.ratio,"ราคาทอง ÷ ราคาเงิน (Futures) — แสดงเพื่อดูภาพรวม ไม่ถูกนำไปคิดคะแนน"));
  if(m.fred_hint)cards.push(mcard("Real yield 10 ปี","ยังไม่เปิดใช้","ตั้งตัวแปร FRED_API_KEY (ขอฟรีที่ fred.stlouisfed.org) แล้วรีสตาร์ทแอป"));
  $("mk-body").innerHTML=(rows?`<div class="tw"><table class="ct"><thead><tr><th>ตัวขับ</th><th>ล่าสุด</th><th>เปลี่ยนวันนี้</th><th>1 ชม.</th><th>ผลต่อทอง</th><th>ณ เวลา</th></tr></thead><tbody>${rows}</tbody></table></div>`:'<div class="empty">ยังไม่มีข้อมูลตัวขับตลาด</div>')
   +`<div class="tgrid" style="margin-top:12px">${cards.join("")}</div>`
   +(er.length?`<p class="mkf">✗ ${er.map(([k,v])=>esc(k)+": "+esc(v)).join(" · ")}</p>`:"")
   +'<p class="mkf">แหล่ง: Yahoo Finance (ไม่เป็นทางการ อาจช้า/ถูกจำกัด), FRED, CFTC, GDELT · คะแนนตลาดคิดจาก DXY, yield, EUR/USD, USD/JPY เทียบราคาปิดก่อนหน้า (ข้อมูลเก่ากว่า 8 ชม.ไม่นำมาคิด) · COT/GDELT/อัตราส่วนทอง-เงินแสดงเป็นภาพใหญ่ ไม่ถูกนำไปคิดคะแนน · ยังไม่มีข้อมูลการถือครอง GLD</p>'}
const KN={closed:"ตลาดปิดสุดสัปดาห์",base:"สภาวะหลักที่คาด",rebase:"รอประเมินใหม่หลังข่าว",pre:"รอข่าว (ตลาดมักนิ่งแคบ)",caution:"ผันผวน/ปรับตัวหลังข่าว",lock:"งดเปิดออเดอร์"};
const fh=s=>{const m=Math.round(s/60);return m>=60?Math.floor(m/60)+" ชม."+(m%60?" "+m%60+" น.":""):m+" น."};
function renderRegime(){const o=CAL&&CAL.outlook,c=CAL&&CAL.combined;if(!o||!c)return;
  const side=o.regime==="sideway",rc=side?"side":o.dir==="bull"?"bull":"bear",arrow=o.dir==="bull"?"ขาขึ้น ▲":"ขาลง ▼";
  const title=mlabel(c,o).txt;
  const why=side?(c.agree==="conflict"?"ตัวเลขกับข่าวขัดแย้งกัน":"แรงส่งรวมต่ำกว่า ±20 ยังไม่มีทิศชัด"):"คะแนนรวม "+sgn(c.total)+" · "+why_(c);
  let hz;if(o.closed_now)hz="ตลาดปิด — เปิด "+tm(o.reopen_at,true)+" แล้วประเมินใหม่";else if(o.horizon_end)hz=tm(o.now)+" → "+tm(o.horizon_end,true)+" (≈ "+fh(o.horizon_end-o.now)+")";
  else if(o.reassess_at)hz="อยู่ในช่วงข่าว — ประเมินใหม่หลัง "+tm(o.reassess_at,true);
  else hz="ไม่มีข่าวส้ม/แดงข้างหน้า — ใช้ได้จนกว่าจะมีข่าวใหม่";
  $("rg-pill").className="pill "+(o.now_kind==="lock"?"bad":"ok");
  $("rg-pill").textContent="ตอนนี้: "+(o.now_kind==="closed"?"ตลาดปิด":o.now_kind==="lock"?"ช่วงข่าวแรง งดเปิดออเดอร์":o.now_kind==="caution"?"ผันผวน/ปรับตัว":o.now_kind==="pre"?"รอข่าว นิ่งแคบ":"ปกติ")+" · เชื่อมั่น"+CF[o.conf];
  const span=o.t_end-o.now;
  const bar=o.segments.map(g=>{const w=(g.e-g.s)/span*100,t=KN[g.k]+(g.l?" · "+g.l:"")+" ("+tm(g.s)+"–"+tm(g.e)+")";
    const cl=g.k==="base"?"sg base "+rc+" "+o.regime:"sg "+g.k,txt=g.k==="base"?(side?"Sideway":o.dir==="bull"?"ขาขึ้น":"ขาลง"):(w>11?esc(g.l||""):"");
    return `<div class="${cl}" style="width:${w}%" title="${esc(t)}">${txt}</div>`}).join("");
  const ticks=[0,.25,.5,.75,1].map(f=>`<span>${tmw(o.now+span*f)}</span>`).join("");
  const li=[];
  if(o.fade_h!=null)li.push("ถ้าไม่มีข่าวใหม่เข้า แรงส่งจะต่ำกว่าเกณฑ์ ±20 ใน ~"+o.fade_h+" ชม. (ข่าวพาดหัวจางเร็ว ตัวเลข USD ค้างนานกว่า)");
  if(o.next)li.push("ข่าวถัดไป: "+esc(o.next.title)+" · "+tm(o.next.ts,true)+" — หลังข่าวออกให้ประเมินทิศทางใหม่");
  li.push("หลักทั่วไป: ก่อนข่าวแดง ~2 ชม. ราคามักนิ่งแคบ · 30 น.ก่อน–15 น.หลัง งดเปิดออเดอร์ · หลังข่าวผันผวนต่อได้ ~1 ชม.");
  if(o.closed_now||o.close_at)li.push(o.closed_now?"ตลาดทองปิดสุดสัปดาห์ · เปิดอีกครั้ง "+tm(o.reopen_at,true):"ตลาดทองปิดสุดสัปดาห์ "+tm(o.close_at,true)+" → เปิด "+tm(o.reopen_at,true)+" (ตามเวลา forex มาตรฐาน โบรกเกอร์อาจต่างเล็กน้อย)");
  li.push("⚠ ประเมินจากข่าว ตัวเลข และตัวขับตลาดเท่านั้น ไม่ได้ดูกราฟราคาทอง — ใช้ยืนยันร่วมกับกราฟ/EMA ก่อนตัดสินใจ");
  $("rg-body").innerHTML=`<div class="rgl ${rc}"><small>สภาวะที่คาด</small><b class="big">${title}</b><small>${esc(why)}</small>
    <div class="rgh">ช่วงเวลาคาดการณ์<br><b>${hz}</b></div></div>
    <div><div class="rgbar">${bar}</div><div class="rgt">${ticks}</div>
    <div class="rgk"><span><i style="background:var(--green)"></i>Trend ขึ้น</span><span><i style="background:var(--red)"></i>Trend ลง</span><span><i style="background:#6c8cff"></i>Sideway</span><span><i style="background:#9aa3b2"></i>รอข่าว</span><span><i style="background:#ffb020"></i>ผันผวน</span><span><i style="background:#e5384f"></i>งดเปิดออเดอร์</span><span><i style="background:repeating-linear-gradient(135deg,#4a4f5c 0 3px,#8a90a0 3px 6px)"></i>ตลาดปิด</span><span><i style="background:repeating-linear-gradient(45deg,var(--bd) 0 3px,#fff 3px 6px)"></i>ประเมินใหม่หลังข่าว</span></div>
    <ul class="rgw">${li.map(x=>"<li>"+x+"</li>").join("")}</ul></div>`}
function scrollNow(){if(!needScroll)return;const tw=document.querySelector("#cal-body .tw"),nl=$("nowrow");
  if(tw&&nl){tw.scrollTop=Math.max(0,nl.offsetTop-tw.clientHeight/3);needScroll=false}}
function fmtCd(s){s=Math.max(0,Math.floor(s));const h=Math.floor(s/3600),m=Math.floor(s%3600/60);return (h?h+" ชม. ":"")+m+" น. "+String(s%60).padStart(2,"0")+" วิ"}
function updateNext(){if(!CAL||!$("cd"))return;const now=Date.now()/1000,n=CAL.events.find(e=>e.ts>now);
  if(!n){$("cd").textContent="–";$("cdname").textContent="ไม่มีข่าวส้ม/แดงข้างหน้าในสัปดาห์นี้";return}
  const left=n.ts-now;$("cd").textContent="อีก "+fmtCd(left);$("cd").style.color=left<1800?(n.impact==="High"?"var(--red)":"var(--amber)"):"";
  $("cdname").innerHTML=`<span class="imp ${n.impact}"></span> ${esc(n.title)} · ${tm(n.ts,true)}`}
function beep(){try{const a=new (window.AudioContext||window.webkitAudioContext)(),o=a.createOscillator(),g=a.createGain();
  o.connect(g);g.connect(a.destination);o.frequency.value=880;g.gain.value=.15;o.start();o.stop(a.currentTime+.4)}catch(e){}}
function checkAlert(){if(!alertOn||!CAL)return;const now=Date.now()/1000;
  CAL.events.forEach(e=>{if(e.impact!=="High")return;const d=e.ts-now;
    [[1800,"อีก 30 นาที"],[0,"ถึงเวลาประกาศ"]].forEach(([t,txt])=>{const k=e.title+e.ts+t;
      if(!notified[k]&&d<=t&&d>t-120){notified[k]=1;beep();
        if("Notification" in window&&Notification.permission==="granted")new Notification("📢 ข่าวแดง USD "+txt,{body:e.title+" · "+tm(e.ts)})}})})}
$("combo").onclick=e=>{if(e.target.id!=="alert-btn")return;alertOn=!alertOn;
  if(alertOn){beep();if("Notification" in window&&Notification.permission==="default")Notification.requestPermission()}
  e.target.textContent=alertOn?"🔔 แจ้งเตือน: เปิด":"🔕 แจ้งเตือน: ปิด"};
setInterval(()=>{updateNext();checkAlert()},1000);
setInterval(loadCal,30000);loadCal();  // ดึงปฏิทิน+ราคาทองทุก 30 วิ
</script></body></html>"""


@app.get("/", response_class=HTMLResponse)
async def index():
    return PAGE


if __name__ == "__main__":
    print("แปลไทยด้วย:", f"Claude ({TRANSLATE_MODEL})" if ANTHROPIC_KEY else "Google Translate (ตั้ง ANTHROPIC_API_KEY เพื่อได้คำแปลที่เป็นธรรมชาติกว่า)")
    uvicorn.run(app, host="0.0.0.0", port=PORT)
