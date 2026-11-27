#!/usr/bin/env python3
"""
myTCAS ViewTracker - Data Pipeline
==================================

Stage 1  Discovery   : ดึง Master Catalog ของทุกหลักสูตรทั่วประเทศจาก endpoint เดียวกับที่
                       หน้า https://course.mytcas.com/universities ใช้ (universities.json + courses.json)
                       => ไม่มีการ hardcode รายชื่อสาขา ปีหน้ามีสาขาใหม่ก็เจออัตโนมัติ
Stage 2  Batch Scrape: ดึง (ก) ยอดวิวจาก View API และ (ข) จำนวนรับรายรอบจาก rounds/{program_id}.json
                       แบบ async (aiohttp) + Token-bucket rate limiter + AIMD (ปรับความเร็วอัตโนมัติ)
                       + exponential backoff + circuit breaker + retry pass
Stage 3  Compile     : รวมข้อมูล จัดอันดับตามยอดวิว คำนวณ Δ (เทียบรอบก่อน/24 ชม.) แล้วเขียน
                       data/data.json (ไฟล์หลักแบบคีย์สั้น), data/universities/{id}.json (รายละเอียด + กราฟแนวโน้ม)
                       และ data/history/YYYY-MM-DD.json (snapshot รายวัน)

หมายเหตุสำคัญเรื่องยอดวิว:
  หน้าเว็บ myTCAS เรียก POST {previewBaseUrl}/programs/views เพื่อ "นับ + อ่าน" ยอดวิว
  และเว็บเองจะส่ง is_counting=false เมื่อผู้ใช้เปิดซ้ำภายใน 2 นาที (อ่านอย่างเดียว ไม่บวกวิว)
  สคริปต์นี้ส่ง is_counting=false "ทุกครั้ง" เพื่อไม่ให้การเก็บข้อมูลไปเพิ่มยอดวิวปลอม
  และตรวจ field `incremented` ใน response ทุกครั้ง
"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import random
import re
import sys
import time
from collections import deque
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import aiohttp

# --------------------------------------------------------------------------- config
S3_BASE = "https://my-tcas.s3.ap-southeast-1.amazonaws.com/mytcas"   # apiBaseUrl ใน bundle ของเว็บ
VIEW_API = "https://tcas65.as.r.appspot.com/programs/views"          # previewBaseUrl + /programs/views
SITE = "https://course.mytcas.com"
TH_TZ = timezone(timedelta(hours=7))

UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36")
BASE_HEADERS = {
    "User-Agent": UA,
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "th-TH,th;q=0.9,en;q=0.8",
    "Origin": SITE,
    "Referer": SITE + "/",
}

log = logging.getLogger("viewtracker")


# --------------------------------------------------------------------------- rate limiting
class AdaptiveRateLimiter:
    """Token bucket + AIMD.

    * Token bucket คุมจำนวน request/วินาที (ไม่ใช่แค่จำนวน connection) ทำให้ traffic เรียบ ไม่เป็น burst
    * AIMD (Additive-Increase / Multiplicative-Decrease) แบบเดียวกับ TCP congestion control:
        - สำเร็จติดกัน N ครั้ง  -> rate += step   (ค่อยๆ เร่ง จนถึง max_rate)
        - เจอ 429 / 5xx / timeout -> rate *= 0.5   (ถอยทันที) + พักทั้งระบบตาม Retry-After
    """

    def __init__(self, rate: float, min_rate: float = 1.0, max_rate: float | None = None):
        self.rate = rate
        self.min_rate = min_rate
        self.max_rate = max_rate or rate
        self.tokens = 1.0
        self.updated = time.monotonic()
        self.pause_until = 0.0
        self.ok_streak = 0
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        while True:
            async with self._lock:
                now = time.monotonic()
                if now < self.pause_until:
                    wait = self.pause_until - now
                else:
                    self.tokens = min(self.rate, self.tokens + (now - self.updated) * self.rate)
                    self.updated = now
                    if self.tokens >= 1:
                        self.tokens -= 1
                        return
                    wait = (1 - self.tokens) / self.rate
            await asyncio.sleep(wait + random.uniform(0, 0.02))  # jitter เล็กน้อย กันการยิงพร้อมกันเป๊ะ

    def success(self) -> None:
        self.ok_streak += 1
        if self.ok_streak >= 50 and self.rate < self.max_rate:
            self.rate = min(self.max_rate, self.rate + 1)
            self.ok_streak = 0

    def throttle(self, retry_after: float | None = None) -> None:
        self.ok_streak = 0
        old = self.rate
        self.rate = max(self.min_rate, self.rate * 0.5)
        pause = retry_after if retry_after else 5.0
        self.pause_until = max(self.pause_until, time.monotonic() + pause)
        log.warning("throttled: rate %.1f -> %.1f req/s, pause %.0fs", old, self.rate, pause)


class CircuitBreaker:
    """ถ้า error rate ใน 100 request ล่าสุด > threshold ให้หยุดพักทั้งระบบ (cool-down)
    เพื่อไม่ทุบเซิร์ฟเวอร์ต่อเมื่อปลายทางมีปัญหา / เริ่มบล็อก"""

    def __init__(self, limiter: AdaptiveRateLimiter, window: int = 100, threshold: float = 0.5,
                 cooldown: float = 60.0, max_trips: int = 5):
        self.limiter, self.window, self.threshold = limiter, window, threshold
        self.cooldown, self.max_trips = cooldown, max_trips
        self.results: deque[bool] = deque(maxlen=window)
        self.trips = 0

    def record(self, ok: bool) -> None:
        self.results.append(ok)
        if len(self.results) == self.window:
            err = self.results.count(False) / self.window
            if err > self.threshold:
                self.trips += 1
                log.error("circuit OPEN (error rate %.0f%%) trip %d/%d -> cool down %.0fs",
                          err * 100, self.trips, self.max_trips, self.cooldown)
                self.limiter.pause_until = time.monotonic() + self.cooldown
                self.results.clear()

    @property
    def dead(self) -> bool:
        return self.trips >= self.max_trips


class RetryableError(Exception):
    def __init__(self, msg: str, retry_after: float | None = None):
        super().__init__(msg)
        self.retry_after = retry_after


# --------------------------------------------------------------------------- http helpers
async def request_json(session: aiohttp.ClientSession, method: str, url: str, *,
                       limiter: AdaptiveRateLimiter, breaker: CircuitBreaker | None = None,
                       retries: int = 4, **kw) -> Any:
    """HTTP + retry + exponential backoff (full jitter)."""
    last_exc: Exception | None = None
    for attempt in range(retries + 1):
        if breaker and breaker.dead:
            raise RuntimeError("circuit breaker exhausted")
        await limiter.acquire()
        try:
            async with session.request(method, url, **kw) as r:
                if r.status == 429 or r.status >= 500:
                    ra = r.headers.get("Retry-After")
                    raise RetryableError(f"HTTP {r.status}", float(ra) if ra and ra.isdigit() else None)
                if r.status in (403, 404):
                    if breaker:
                        breaker.record(r.status == 404)   # 403 = น่าจะโดนบล็อก นับเป็น error
                    raise LookupError(f"HTTP {r.status} {url}")
                r.raise_for_status()
                data = await r.json(content_type=None)
                limiter.success()
                if breaker:
                    breaker.record(True)
                return data
        except LookupError:
            raise
        except (RetryableError, aiohttp.ClientError, asyncio.TimeoutError, json.JSONDecodeError) as e:
            last_exc = e
            if breaker:
                breaker.record(False)
            if isinstance(e, RetryableError) or isinstance(e, asyncio.TimeoutError):
                limiter.throttle(getattr(e, "retry_after", None))
            if attempt < retries:
                await asyncio.sleep(random.uniform(0, min(30, 1.5 * 2 ** attempt)))
    raise RuntimeError(f"failed after {retries + 1} attempts: {url} ({last_exc!r})")


def ts_bust() -> str:
    return format(int(time.time() * 1000), "x")   # เหมือนที่เว็บใช้: ?ts=<hex epoch ms>


# --------------------------------------------------------------------------- categories
# จัดกลุ่มคณะ/สาขาแบบ multi-tag (เช่น วิศวกรรมคอมพิวเตอร์ = eng + comp)
CATEGORY_RULES: list[tuple[str, re.Pattern]] = [
    ("med",    re.compile(r"แพทยศาสตร์(?!.*แผนไทย)|^medicine|doctor of medicine", re.I)),
    ("dent",   re.compile(r"ทันต|dentist", re.I)),
    ("pharm",  re.compile(r"เภสัช|pharm", re.I)),
    ("vet",    re.compile(r"สัตวแพทย|veterinary", re.I)),
    ("health", re.compile(r"พยาบาล|สหเวช|สาธารณสุข|เทคนิคการแพทย์|กายภาพบำบัด|รังสี|แพทย์แผน|"
                          r"วิทยาศาสตร์การกีฬา|โภชนา|การแพทย์|nursing|public health|medical tech", re.I)),
    ("comp",   re.compile(r"คอมพิวเตอร์|ซอฟต์แวร์|ดิจิทัล|ดิจิตอล|วิทยาการข้อมูล|ข้อมูล|ปัญญาประดิษฐ์|ไซเบอร์|"
                          r"(?<!ภูมิ)สารสนเทศ(?!ศึกษา)|เกม|มัลติมีเดีย|computer|software|digital|data science|"
                          r"artificial intelligence|cyber|information tech", re.I)),
    ("eng",    re.compile(r"วิศวกรรม|engineering", re.I)),
    ("arch",   re.compile(r"สถาปัตย|architect", re.I)),
    ("bus",    re.compile(r"บริหารธุรกิจ|บัญชี|การตลาด|การเงิน|พาณิชย|โลจิสติกส์|ธุรกิจ|การจัดการ|"
                          r"business|accounting|marketing|finance|management", re.I)),
    ("econ",   re.compile(r"เศรษฐศาสตร์|economic", re.I)),
    ("law",    re.compile(r"นิติศาสตร์|กฎหมาย|\blaws?\b", re.I)),
    ("pol",    re.compile(r"รัฐศาสตร์|รัฐประศาสน|ความสัมพันธ์ระหว่างประเทศ|การปกครอง|political|public admin", re.I)),
    ("comm",   re.compile(r"นิเทศ|วารสาร|สื่อสารมวลชน|ภาพยนตร์|โฆษณา|ประชาสัมพันธ์|communication arts|journalism", re.I)),
    ("edu",    re.compile(r"ครุศาสตร์|ศึกษาศาสตร์|education", re.I)),
    ("sci",    re.compile(r"(^|\| )(คณะ)?วิทยาศาสตร์|คณิตศาสตร์|ฟิสิกส์|เคมี|ชีววิทยา|จุลชีว|สถิติ|"
                          r"faculty of science|physics|chemistry|biology|mathematics|statistics", re.I)),
    ("agri",   re.compile(r"เกษตร|ประมง|วนศาสตร์|agricultur", re.I)),
    ("arts",   re.compile(r"ศิลปกรรม|วิจิตรศิลป์|ดุริยางค|ดนตรี|นาฏ|การออกแบบ|fine arts|music|design", re.I)),
    ("tour",   re.compile(r"ท่องเที่ยว|โรงแรม|tourism|hospitality", re.I)),
    ("hum",    re.compile(r"อักษรศาสตร์|มนุษยศาสตร์|ศิลปศาสตร์|ภาษา|สังคมวิทยา|จิตวิทยา|humanities|liberal arts", re.I)),
]
GROUP_FALLBACK = {  # group_field_id -> category เมื่อ regex ไม่ match
    "แพทยศาสตร์": "med", "ทันตแพทยศาสตร์": "dent", "เภสัชศาสตร์": "pharm", "สัตวแพทยศาสตร์": "vet",
    "วิศวกรรมศาสตร์": "eng", "เทคโนโลยีสารสนเทศ": "comp", "สถาปัตยกรรมศาสตร์": "arch",
}


def classify(c: dict) -> list[str]:
    group = c.get("group_field_th") or ""
    # ใช้เฉพาะ คณะ/สาขา/วิชาเอก — ไม่ใช้ชื่อปริญญา (เช่น "วิทยาศาสตรบัณฑิต", "Bachelor of Science") ที่ทำให้ติด tag ผิด
    text = " | ".join(str(c.get(k) or "") for k in (
        "faculty_name_th", "field_name_th", "major_name_th",
        "faculty_name_en", "field_name_en", "major_name_en"))
    tags = [code for code, rx in CATEGORY_RULES if rx.search(text)]
    if group in GROUP_FALLBACK and GROUP_FALLBACK[group] not in tags:
        tags.insert(0, GROUP_FALLBACK[group])
    # เติม tag จาก group_field ของ myTCAS เผื่อชื่อหลักสูตรไม่มี keyword
    if group.startswith("วิทยาศาสตร์") and "sci" not in tags:
        tags.append("sci")
    if group.startswith("ครุศาสตร์") and "edu" not in tags:
        tags.append("edu")
    if group.startswith("เกษตร") and "agri" not in tags:
        tags.append("agri")
    if group.startswith("วิจิตรศิลป์") and "arts" not in tags:
        tags.append("arts")
    if group.startswith("การท่องเที่ยว") and "tour" not in tags:
        tags.append("tour")
    if group.startswith("สหเวช") and "health" not in tags:
        tags.append("health")
    if group.startswith("บริหารธุรกิจ") and not ({"bus", "econ"} & set(tags)):
        tags.append("bus")
    return tags or ["other"]


# --------------------------------------------------------------------------- stage 1
async def discover(session: aiohttp.ClientSession, limiter: AdaptiveRateLimiter):
    """Stage 1: Master Catalog — แหล่งเดียวกับที่หน้า /universities, /faculties, /programs ของเว็บใช้"""
    log.info("[Stage 1] discovery: universities.json + courses.json")
    unis, courses = await asyncio.gather(
        request_json(session, "GET", f"{S3_BASE}/universities.json?ts={ts_bust()}", limiter=limiter),
        request_json(session, "GET", f"{S3_BASE}/courses.json?ts={ts_bust()}", limiter=limiter),
    )
    if not isinstance(courses, list) or len(courses) < 100:
        raise RuntimeError(f"courses.json looks wrong ({type(courses).__name__}, {len(courses) if hasattr(courses, '__len__') else '?'})")

    # 1 แถว = 1 (program_id, major_id) ; major_id "" = หน้าหลักของหลักสูตร (View API ใช้ "0")
    catalog: dict[str, dict] = {}
    for c in courses:
        pid = c.get("program_id")
        if not pid:
            continue
        major = (c.get("major_id") or "").strip()
        key = f"{pid}:{major}" if major else pid
        catalog.setdefault(key, c)
    uni_map = {u["university_id"]: u for u in unis}
    for c in catalog.values():  # มหาวิทยาลัยที่อยู่ใน courses แต่ไม่อยู่ใน universities.json
        uni_map.setdefault(c["university_id"], {"university_id": c["university_id"],
                                                 "university_name": c.get("university_name_th"),
                                                 "university_name_en": c.get("university_name_en")})
    n_prog = len({c["program_id"] for c in catalog.values()})
    log.info("[Stage 1] %d universities, %d programs, %d program/major entries",
             len({c['university_id'] for c in catalog.values()}), n_prog, len(catalog))
    return uni_map, catalog


# --------------------------------------------------------------------------- stage 2
async def fetch_views(session, catalog: dict[str, dict], prev_views: dict[str, int], *,
                      rate: float, max_rate: float, concurrency: int) -> tuple[dict[str, int], set[str]]:
    limiter = AdaptiveRateLimiter(rate, min_rate=1, max_rate=max_rate)
    breaker = CircuitBreaker(limiter)
    sem = asyncio.Semaphore(concurrency)
    views: dict[str, int] = {}
    failed: set[str] = set()
    notfound: set[str] = set()   # 404 "Program not found" = ระบบนับวิวไม่มีหลักสูตรนี้ (ไม่ใช่ error)
    done = 0
    incremented_warned = False
    t0 = time.monotonic()

    async def one(key: str) -> None:
        nonlocal done, incremented_warned
        c = catalog[key]
        major = (c.get("major_id") or "").strip() or "0"
        payload = {"program_id": c["program_id"], "major_id": major, "is_counting": False}
        async with sem:
            try:
                data = await request_json(session, "POST", VIEW_API, limiter=limiter, breaker=breaker,
                                          json=payload, headers={"Content-Type": "application/json"})
                vc = data.get("view_count") if isinstance(data, dict) else None
                if not isinstance(vc, int) or vc < 0:
                    raise ValueError(f"bad payload {data!r}")
                if data.get("incremented") and not incremented_warned:
                    incremented_warned = True
                    log.warning("API reported incremented=true — check is_counting behaviour!")
                # ป้องกันค่าหลุดเป็น 0/1: ยอดวิวเป็นค่าสะสม ไม่ควรลดลงมาก ถ้าลดผิดปกติให้ถือว่าค่าเสีย
                pv = prev_views.get(key)
                if pv and pv > 10 and vc < pv * 0.5:
                    raise ValueError(f"suspicious drop {pv} -> {vc}")
                views[key] = vc
                failed.discard(key)
            except LookupError as e:
                if "404" in str(e):
                    notfound.add(key)
                else:
                    failed.add(key)
                log.debug("view %s: %s", key, e)
            except Exception as e:  # noqa: BLE001
                failed.add(key)
                log.debug("view fail %s: %s", key, e)
            finally:
                done += 1
                if done % 500 == 0:
                    el = time.monotonic() - t0
                    log.info("  views %d/%d  (%.1f req/s, rate=%.1f, fail=%d)",
                             done, len(keys), done / el, limiter.rate, len(failed))

    keys = list(catalog)
    random.shuffle(keys)  # กระจายโหลด ไม่ยิงเรียงตามมหาวิทยาลัย
    log.info("[Stage 2a] views: %d entries, concurrency=%d, rate=%.0f->%.0f req/s",
             len(keys), concurrency, rate, max_rate)
    await asyncio.gather(*(one(k) for k in keys))

    # retry pass: ช้าลง ทีละน้อย
    for rnd in (1, 2):
        if not failed or breaker.dead:
            break
        log.info("[Stage 2a] retry pass %d for %d entries", rnd, len(failed))
        await asyncio.sleep(10 * rnd)
        limiter.rate = max(1.0, limiter.rate / 2)
        sem = asyncio.Semaphore(max(1, concurrency // 2))
        keys = list(failed)
        done = 0
        await asyncio.gather(*(one(k) for k in keys))
    log.info("[Stage 2a] views done in %.0fs: ok=%d failed=%d not-tracked(404)=%d",
             time.monotonic() - t0, len(views), len(failed), len(notfound))
    return views, failed, notfound


def summarize_rounds(items: list[dict]) -> dict:
    """rounds/{pid}.json -> seats per round (รวม + แยก major) + project list ย่อ"""
    seats: dict[str, list[int]] = {}
    projects = []
    for it in items or []:
        typ = str(it.get("type") or "")
        m = re.match(r"(\d)", typ)
        if not m:
            continue
        rnd = int(m.group(1))
        if not 1 <= rnd <= 4:
            continue
        n = it.get("receive_student_number") or 0
        try:
            n = int(n)
        except (TypeError, ValueError):
            n = 0
        major = (it.get("major_id") or "").strip()
        for k in {"", major}:
            arr = seats.setdefault(k, [0, 0, 0, 0])
            arr[rnd - 1] += n
        projects.append([rnd, (it.get("project_name_th") or "").strip(), n, major])
    projects.sort(key=lambda p: (p[0], -p[2]))
    return {"seats": seats, "projects": projects}


async def fetch_rounds(session, program_ids: list[str], *, rate: float, concurrency: int) -> dict[str, dict]:
    limiter = AdaptiveRateLimiter(rate, min_rate=2, max_rate=rate)
    sem = asyncio.Semaphore(concurrency)
    out: dict[str, dict] = {}
    t0 = time.monotonic()

    async def one(pid: str) -> None:
        async with sem:
            try:
                items = await request_json(session, "GET", f"{S3_BASE}/rounds/{pid}.json?ts={ts_bust()}",
                                           limiter=limiter, retries=3)
                out[pid] = summarize_rounds(items if isinstance(items, list) else [])
            except LookupError:
                out[pid] = summarize_rounds([])   # ยังไม่ประกาศรอบ
            except Exception as e:  # noqa: BLE001
                log.debug("rounds fail %s: %s", pid, e)

    log.info("[Stage 2b] rounds: %d programs, concurrency=%d", len(program_ids), concurrency)
    await asyncio.gather(*(one(p) for p in program_ids))
    log.info("[Stage 2b] rounds done in %.0fs: %d/%d", time.monotonic() - t0, len(out), len(program_ids))
    return out


# --------------------------------------------------------------------------- persistence helpers
def read_json(path: Path, default=None):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (FileNotFoundError, json.JSONDecodeError):
        return default


def write_json(path: Path, obj, pretty: bool = False) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8", newline="\n") as f:
        if pretty:
            json.dump(obj, f, ensure_ascii=False, indent=1)
        else:
            json.dump(obj, f, ensure_ascii=False, separators=(",", ":"))
    os.replace(tmp, path)   # atomic: ไม่มีไฟล์ครึ่งๆ กลางๆ ถ้าโดน kill ระหว่างเขียน


def load_history(hist_dir: Path, days: int) -> list[dict]:
    """คืน list ของ run เรียงตามเวลา: [{"ts":..., "v":{key:views}}]"""
    runs = []
    for p in sorted(hist_dir.glob("*.json"))[-days:]:
        d = read_json(p, {})
        runs.extend(d.get("runs", []))
    runs.sort(key=lambda r: r["ts"])
    return runs


def nearest_run(runs: list[dict], target_ts: int, tolerance: int) -> dict | None:
    best = min(runs, key=lambda r: abs(r["ts"] - target_ts), default=None)
    return best if best and abs(best["ts"] - target_ts) <= tolerance else None


# --------------------------------------------------------------------------- stage 3
def compile_output(out_dir: Path, uni_map: dict, catalog: dict, views: dict[str, int], failed: set[str],
                   notfound: set[str], prev_rows: dict[str, dict], rounds: dict[str, dict],
                   history_days: int, series_points: int) -> dict:
    now = datetime.now(TH_TZ)
    now_ts = int(now.timestamp())
    hist_dir = out_dir / "history"
    runs = load_history(hist_dir, history_days + 2)
    prev_run = runs[-1] if runs else None
    run_24h = nearest_run(runs, now_ts - 86400, 4 * 3600)

    rows = []
    stale = 0
    for key, c in catalog.items():
        pid = c["program_id"]
        major = (c.get("major_id") or "").strip()
        v = views.get(key)
        st = 0
        if v is None and key in notfound:  # ไม่มีในระบบนับวิว -> แสดง "–"
            pass
        elif v is None:                    # ดึงไม่สำเร็จ -> ใช้ค่าเดิม (carry-forward) แทน 0
            v = (prev_rows.get(key) or {}).get("v")
            if v is None and prev_run:
                v = prev_run["v"].get(key)
            st = 1
            stale += 1
        rinfo = rounds.get(pid, {})
        r = rinfo.get("seats", {}).get(major) or rinfo.get("seats", {}).get("") if rinfo else None
        if r is None:
            r = (prev_rows.get(key) or {}).get("r") or [0, 0, 0, 0]
        seats = c.get("major_acceptance_number") if major else c.get("number_acceptance_mko2")
        row = {
            "id": pid, "m": major,
            "u": c["university_id"],
            "cp": c.get("campus_name_th") if c.get("campus_id") not in (None, "", "01") else "",
            "cpe": c.get("campus_name_en") if c.get("campus_id") not in (None, "", "01") else "",
            "f": c.get("faculty_name_th") or "", "fe": c.get("faculty_name_en") or "",
            "fd": c.get("field_name_th") or "", "fde": c.get("field_name_en") or "",
            "p": c.get("program_name_th") or "", "pe": c.get("program_name_en") or "",
            "mn": c.get("major_name_th") or "", "mne": c.get("major_name_en") or "",
            "t": c.get("program_type_name_th") or "",
            "g": c.get("group_field_id") or "",
            "c": classify(c),
            "v": v if isinstance(v, int) else None,
            "s": int(seats or 0) if str(seats or 0).isdigit() else 0,
            "r": r,
        }
        if prev_run and row["v"] is not None and key in prev_run["v"]:
            row["d"] = row["v"] - prev_run["v"][key]
        if run_24h and row["v"] is not None and key in run_24h["v"]:
            row["d24"] = row["v"] - run_24h["v"][key]
        if st:
            row["st"] = 1
        row["_key"] = key
        rows.append(row)

    rows.sort(key=lambda r: (-(r["v"] or -1), r["id"], r["m"]))
    for i, r in enumerate(rows, 1):
        r["k"] = i

    # ---- history snapshot (เก็บเฉพาะค่าที่ดึงสำเร็จจริงในรอบนี้)
    day_file = hist_dir / f"{now.strftime('%Y-%m-%d')}.json"
    day = read_json(day_file, {"date": now.strftime("%Y-%m-%d"), "runs": []})
    this_run = {"at": now.isoformat(timespec="seconds"), "ts": now_ts,
                "v": {k: views[k] for k in sorted(views)}}
    day["runs"].append(this_run)
    write_json(day_file, day)
    runs.append(this_run)

    # ---- per-university detail files (rounds projects + trend series)
    recent = [r for r in runs if r["ts"] >= now_ts - history_days * 86400][-series_points:]
    groups = {}
    by_uni: dict[str, dict] = {}
    for key, c in catalog.items():
        groups[c.get("group_field_id") or ""] = c.get("group_field_th") or ""
        u = by_uni.setdefault(c["university_id"], {})
        pid = c["program_id"]
        major = (c.get("major_id") or "").strip()
        series = [[r["ts"], r["v"][key]] for r in recent if key in r["v"]]
        rinfo = rounds.get(pid) or {}
        projects = [p for p in rinfo.get("projects", []) if not major or p[3] in ("", major)]
        u[key] = {
            "h": series,
            "pj": projects,
            "cost": (c.get("cost") or "").strip(),
            "gr": c.get("graduate_rate") if c.get("graduate_rate") not in (None, "0") else "",
            "er": c.get("employment_rate") if c.get("employment_rate") not in (None, "0") else "",
            "ms": c.get("median_salary") if c.get("median_salary") not in (None, "0") else "",
        }
    for uid, progs in by_uni.items():
        write_json(out_dir / "universities" / f"{uid}.json",
                   {"u": uid, "updated_at": now.isoformat(timespec="seconds"), "programs": progs})

    unis_out = {}
    for uid in sorted(by_uni):
        u = uni_map.get(uid, {})
        unis_out[uid] = [u.get("university_name") or u.get("university_name_th") or uid,
                         u.get("university_name_en") or ""]
    for r in rows:
        r.pop("_key", None)
        for k in [k for k, val in r.items() if val == "" and k != "id"]:   # ตัดคีย์ว่างเพื่อลดขนาดไฟล์
            del r[k]

    ok_views = [r["v"] for r in rows if r["v"] is not None]
    data = {
        "v": 2,
        "updated_at": now.isoformat(timespec="seconds"),
        "updated_ts": now_ts,
        "prev_ts": prev_run["ts"] if prev_run else None,
        "ts_24h": run_24h["ts"] if run_24h else None,
        "count": len(rows),
        "programs": len({r["id"] for r in rows}),
        "total_views": sum(ok_views),
        "stale": stale,
        "failed": len(failed),
        "unis": unis_out,
        "groups": groups,
        "rows": rows,
    }
    write_json(out_dir / "data.json", data)
    return data


# --------------------------------------------------------------------------- main
async def run(args) -> int:
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)
    prev = read_json(out_dir / "data.json", {}) or {}
    prev_rows = {(f"{r['id']}:{r['m']}" if r.get("m") else r["id"]): r for r in prev.get("rows", [])}
    prev_views = {k: r["v"] for k, r in prev_rows.items() if isinstance(r.get("v"), int)}

    timeout = aiohttp.ClientTimeout(total=30, connect=10)
    connector = aiohttp.TCPConnector(limit=max(args.concurrency, args.rounds_concurrency) + 4,
                                     ttl_dns_cache=600, keepalive_timeout=30)
    async with aiohttp.ClientSession(headers=BASE_HEADERS, timeout=timeout, connector=connector) as session:
        meta_limiter = AdaptiveRateLimiter(5)
        uni_map, catalog = await discover(session, meta_limiter)
        if args.limit:
            catalog = dict(list(catalog.items())[: args.limit])
            log.warning("--limit %d: test mode", args.limit)

        # rounds เปลี่ยนไม่บ่อย -> cache, refresh ตาม --rounds-max-age (default 20 ชม. = วันละครั้ง)
        cache_file = out_dir / "cache" / "rounds.json"
        cache = read_json(cache_file, {}) or {}
        age_h = (time.time() - cache.get("ts", 0)) / 3600
        pids = sorted({c["program_id"] for c in catalog.values()})
        need_refresh = args.rounds == "always" or (args.rounds == "auto" and age_h >= args.rounds_max_age)
        rounds_task = None
        if need_refresh:
            rounds_task = asyncio.create_task(
                fetch_rounds(session, pids, rate=args.rounds_rate, concurrency=args.rounds_concurrency))
        else:
            missing = [p for p in pids if p not in cache.get("data", {})]
            if missing and args.rounds != "never":
                rounds_task = asyncio.create_task(
                    fetch_rounds(session, missing, rate=args.rounds_rate, concurrency=args.rounds_concurrency))
            log.info("[Stage 2b] rounds cache age %.1fh, fetching %d missing", age_h, len(missing))

        # Stage 2a & 2b วิ่งพร้อมกัน (คนละโฮสต์ คนละ rate limiter)
        views, failed, notfound = await fetch_views(session, catalog, prev_views, rate=args.rate,
                                          max_rate=args.max_rate, concurrency=args.concurrency)
        rounds = dict(cache.get("data", {}))
        if rounds_task:
            fresh = await rounds_task
            rounds.update(fresh)
            if need_refresh and len(fresh) >= len(pids) * 0.9:
                write_json(cache_file, {"ts": time.time(), "data": rounds})
            elif not need_refresh and fresh:
                write_json(cache_file, {"ts": cache.get("ts", time.time()), "data": rounds})

    ratio = len(views) / max(1, len(catalog) - len(notfound))
    if ratio < args.min_success:
        log.error("success ratio %.1f%% < %.0f%% -> NOT writing data (keep previous dataset). "
                  "If running on GitHub-hosted runner the IP may be blocked: use a self-hosted runner in TH.",
                  ratio * 100, args.min_success * 100)
        return 2

    log.info("[Stage 3] compiling ...")
    data = compile_output(out_dir, uni_map, catalog, views, failed, notfound, prev_rows, rounds,
                          args.history_days, args.series_points)
    top = data["rows"][:5]
    log.info("[Stage 3] wrote data.json: %d entries, total views %s, stale %d",
             data["count"], f"{data['total_views']:,}", data["stale"])
    for r in top:
        log.info("   #%d %s  %s  %s", r["k"], f"{r['v']:,}", data["unis"][r["u"]][0], r["fd"] or r["p"])
    return 0


def main() -> None:
    ap = argparse.ArgumentParser(description="myTCAS ViewTracker scraper")
    ap.add_argument("--out", default=os.getenv("VT_OUT", "data"), help="output directory")
    ap.add_argument("--rate", type=float, default=float(os.getenv("VT_RATE", 10)), help="initial view req/s")
    ap.add_argument("--max-rate", type=float, default=float(os.getenv("VT_MAX_RATE", 20)), help="max view req/s")
    ap.add_argument("--concurrency", type=int, default=int(os.getenv("VT_CONCURRENCY", 12)))
    ap.add_argument("--rounds", choices=["auto", "always", "never"], default=os.getenv("VT_ROUNDS", "auto"))
    ap.add_argument("--rounds-max-age", type=float, default=20.0, help="hours before rounds cache refresh")
    ap.add_argument("--rounds-rate", type=float, default=40.0)
    ap.add_argument("--rounds-concurrency", type=int, default=24)
    ap.add_argument("--min-success", type=float, default=float(os.getenv("VT_MIN_SUCCESS", 0.8)))
    ap.add_argument("--history-days", type=int, default=60, help="days of trend kept in detail files")
    ap.add_argument("--series-points", type=int, default=120)
    ap.add_argument("--limit", type=int, default=int(os.getenv("VT_LIMIT", 0)), help="test: only N entries")
    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args()
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)-7s %(message)s", datefmt="%H:%M:%S")
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    sys.exit(asyncio.run(run(args)))


if __name__ == "__main__":
    main()
