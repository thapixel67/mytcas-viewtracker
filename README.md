# myTCAS ViewTracker

ระบบเก็บ จัดอันดับ และเปรียบเทียบ **ยอดผู้เข้าชม (View Count) ของทุกหลักสูตร/วิชาเอกใน myTCAS** ทั่วประเทศ
อัปเดตอัตโนมัติวันละ 2 รอบ (06:00 / 18:00 น. เวลาไทย) ผ่าน GitHub Actions แสดงผลบน GitHub Pages

```
mytcas-viewtracker/
├── scraper.py                    # Data pipeline 3 stages (async)
├── requirements.txt              # aiohttp
├── index.html                    # Dashboard ไฟล์เดียว (Tailwind + Chart.js + Vanilla JS)
├── .nojekyll                     # ให้ GitHub Pages เสิร์ฟไฟล์ตรงๆ
├── .github/workflows/update.yml  # Cron 06:00 / 18:00 ICT + workflow_dispatch
└── data/                         # ← สร้างโดย scraper (commit อัตโนมัติ)
    ├── data.json                 # ไฟล์หลักที่หน้าเว็บโหลด (คีย์สั้น, เรียงตามยอดวิว)
    ├── universities/{id}.json    # รายละเอียดรายมหาวิทยาลัย: โครงการรายรอบ + กราฟแนวโน้ม 60 วัน
    ├── history/YYYY-MM-DD.json   # snapshot ยอดวิวทุกรอบ (ใช้คำนวณ Δ และกราฟ)
    └── cache/rounds.json         # cache จำนวนรับรายรอบ (refresh วันละครั้ง)
```

---

## 1. Architecture

```mermaid
flowchart LR
  subgraph GH["GitHub Actions (cron 23:00 & 11:00 UTC)"]
    S1["Stage 1 Discovery<br/>universities.json + courses.json"] --> S2a["Stage 2a Views<br/>POST /programs/views<br/>is_counting=false"]
    S1 --> S2b["Stage 2b Rounds<br/>rounds/{program_id}.json<br/>(cache 20 ชม.)"]
    S2a --> S3["Stage 3 Compile<br/>rank · Δ · history · split files"]
    S2b --> S3
  end
  S3 -->|git commit & push| Repo[("repo /data")]
  Repo --> Pages["GitHub Pages<br/>index.html"]
```

### สิ่งที่ค้นพบจากการสำรวจเว็บจริง (reverse-engineer จาก JS bundle)
course.mytcas.com เป็น React SPA (Create-React-App ไม่ใช่ Next.js) ที่โหลดข้อมูลจาก endpoint สาธารณะ:

| ข้อมูล | Endpoint | หมายเหตุ |
|---|---|---|
| รายชื่อสถาบัน | `GET https://my-tcas.s3.ap-southeast-1.amazonaws.com/mytcas/universities.json` | หน้า /universities ใช้ |
| **Master catalog ทุกหลักสูตร** | `GET .../mytcas/courses.json` | ~400 KB, 4,836 แถว (4,344 หลักสูตร + วิชาเอก) |
| จำนวนรับรายรอบ | `GET .../mytcas/rounds/{program_id}.json` | `type` = `"1_2570"` … `"4_2570"` |
| **ยอดวิว** | `POST https://tcas65.as.r.appspot.com/programs/views` body `{"program_id","major_id","is_counting"}` | คืน `{"view_count":103405,"incremented":false}` |

> **ทำไมค่าไม่เป็น 0 / ไม่หลุดเป็น 1:** ยอดวิวไม่ได้อยู่ใน HTML (render ฝั่ง client) การ scrape HTML จึงได้ 0
> และถ้ายิงแบบที่เบราว์เซอร์ทำครั้งแรก (`is_counting` ไม่ระบุ) จะ **เพิ่มวิว +1** ทุกครั้ง
> scraper จึงส่ง `is_counting:false` (โหมดเดียวกับที่เว็บใช้เมื่อเปิดหน้าซ้ำใน 2 นาที) = อ่านอย่างเดียว
> และตรวจ `incremented` ทุก response — ระบบนี้ **ไม่ปั่นยอดวิว** ให้หลักสูตรใด

### การแบ่งหน้าที่ของ `scraper.py`
| Stage | ฟังก์ชัน | หน้าที่ |
|---|---|---|
| 1 Discovery | `discover()` | ดึง catalog ทั้งประเทศ → key = `program_id` หรือ `program_id:major_id` (ไม่ hardcode ปีหน้ามีสาขาใหม่ก็เจอเอง) |
| 2a Views | `fetch_views()` | async ยิง View API ทุก key, shuffle ลำดับ, retry pass 2 รอบ, validate ค่า |
| 2b Rounds | `fetch_rounds()` | รันขนานกับ 2a (คนละโฮสต์ คนละ limiter) รวมจำนวนรับรอบ 1–4 ต่อหลักสูตร/วิชาเอก |
| 3 Compile | `compile_output()` | จัดอันดับ, จัดกลุ่มคณะ (`classify()` multi-tag), คำนวณ Δ รอบก่อน/24 ชม., เขียนไฟล์แบบ atomic |

ผลทดสอบจริง: ทั้งประเทศ 4,836 รายการ ใช้เวลาราว **5 นาที** (views ~17 req/s, rounds 4,344 ไฟล์ ~2 นาที แบบขนาน) — ห่างจากลิมิต 6 ชม. ของ Actions มาก

---

## 2. เทคนิครับมือ Rate limit อย่างสุภาพและเสถียร

เป้าหมายคือ **ไม่ไปถึงจุดโดนบล็อก** แทนที่จะพยายามหลบการบล็อก (ไม่ใช้ proxy rotation / ไม่ปลอมตัวหลบระบบกันบอท)

1. **Token bucket** — คุม request/วินาทีจริง (ค่าเริ่ม 10 → สูงสุด 20 req/s) traffic เรียบไม่เป็น burst + jitter เล็กน้อย
2. **AIMD (แบบ TCP congestion control)** — สำเร็จ 50 ครั้งติด → +1 req/s ; เจอ 429/5xx/timeout → ลดครึ่ง + พักทั้งระบบตาม `Retry-After`
3. **Bounded concurrency** — `asyncio.Semaphore(12)` + connection pool keep-alive (ไม่เปิด TCP ใหม่ทุก request)
4. **Exponential backoff + full jitter** — retry สูงสุด 4 ครั้ง/รายการ, รอ `rand(0, 1.5·2^n)` วินาที
5. **Circuit breaker** — error > 50% ใน 100 request ล่าสุด → cool-down 60 วินาที, ครบ 5 ครั้งหยุด (ไม่ทุบเซิร์ฟเวอร์ที่มีปัญหา)
6. **Retry pass** — รายการที่พลาด รอแล้วดึงซ้ำด้วยความเร็วครึ่งหนึ่ง 2 รอบ
7. **ลดจำนวน request** — catalog = 1 request ; rounds cache 20 ชม. (refresh เฉพาะรอบ 06:00) ; รอบ 18:00 จึงยิงแค่ ~4.8k request
8. **Header เหมือนเบราว์เซอร์จริง** — `Origin/Referer: https://course.mytcas.com`, `User-Agent`, `Accept-Language: th`
9. **Data-quality guard** — ค่าไม่ใช่ int / ลดลง > 50% จากรอบก่อน = ถือว่าเสีย → ดึงใหม่ ; ถ้ายังพลาดใช้ค่าล่าสุด (flag `st`) แทน 0
10. **Fail-safe** — ถ้าสำเร็จ < 80% (`--min-success`) จะ **ไม่เขียนทับ** ข้อมูลเดิมและ exit 2 → workflow แดงให้รู้ตัว

ปรับได้ผ่าน Repository variables: `VT_RATE`, `VT_MAX_RATE`, `VT_CONCURRENCY`

---

## 3. ติดตั้ง & Deploy

```bash
# 1) สร้าง repo ใหม่บน GitHub แล้ว push โฟลเดอร์นี้
git init && git add . && git commit -m "init" && git branch -M main
git remote add origin https://github.com/<you>/mytcas-viewtracker.git && git push -u origin main

# 2) ทดสอบในเครื่อง (Python 3.10+)
pip install -r requirements.txt
python scraper.py --limit 200      # ทดสอบเร็ว
python scraper.py                  # ทั้งประเทศ (~5 นาที)
python -m http.server 8000         # เปิด http://localhost:8000
```

3. **Settings → Actions → General → Workflow permissions** = *Read and write permissions*
4. **Settings → Pages** → Source: *Deploy from a branch* → `main` / `(root)`
5. **Actions → Update myTCAS view data → Run workflow** เพื่อทดสอบรอบแรก

ตัวเลือก CLI: `--rate --max-rate --concurrency --rounds auto|always|never --min-success --history-days --limit -v`

> [!NOTE]
> GitHub cron อาจดีเลย์ 5–30 นาทีช่วงคนใช้เยอะ และ repo สาธารณะที่ไม่มี activity 60 วันจะถูกปิด schedule อัตโนมัติ
> (commit ข้อมูลของ bot มักนับเป็น activity แต่ถ้าโดนปิดให้กด *Enable workflow* ใหม่)

---

## 4. แผนสำรอง: Self-hosted runner ในไทย

GitHub-hosted runner ใช้ IP ต่างประเทศ (Azure US) ถ้า myTCAS เริ่มบล็อก (workflow จะ fail ด้วย exit 2 / 403)
ให้ย้ายไปรันบนเครื่องในไทย — **ไม่ต้องแก้โค้ด** แค่เปลี่ยน runner:

1. เตรียมเครื่อง Linux/Windows/macOS ในไทย (VPS ไทย, Raspberry Pi, PC ที่บ้าน) ติดตั้ง Python 3.10+ และ git
2. Repo → **Settings → Actions → Runners → New self-hosted runner** ทำตามคำสั่งที่ GitHub ให้ เช่น
   ```bash
   mkdir actions-runner && cd actions-runner
   curl -o runner.tar.gz -L https://github.com/actions/runner/releases/download/v<ver>/actions-runner-linux-x64-<ver>.tar.gz
   tar xzf runner.tar.gz
   ./config.sh --url https://github.com/<you>/mytcas-viewtracker --token <TOKEN> --labels self-hosted
   sudo ./svc.sh install && sudo ./svc.sh start      # รันเป็น service ตลอด
   ```
3. Repo → **Settings → Secrets and variables → Actions → Variables** → เพิ่ม `SCRAPER_RUNNER` = `self-hosted`
4. ถ้า `actions/setup-python` บน self-hosted มีปัญหา ให้ติดตั้ง Python ไว้ในเครื่องแล้วลบ step นั้นออกได้

ลบตัวแปร `SCRAPER_RUNNER` เมื่อต้องการกลับไปใช้ GitHub-hosted

---

## 5. Dashboard (`index.html`)
- โหลด `data/data.json` ไฟล์เดียว (~2 MB, GitHub Pages ส่งแบบ gzip ~300 KB) แล้วกรองทั้งหมดฝั่ง client
- **Pagination 50/100 รายการ** — render เฉพาะหน้าปัจจุบัน ลื่นแม้มีข้อมูลหลายพันรายการ
- Debounce search (250 ms, ค้นหาหลายคำแบบ AND) : รหัสหลักสูตร / สาขา / คณะ / มหาวิทยาลัย / วิชาเอก (ไทย+อังกฤษ)
- Dropdown มหาวิทยาลัย + ประเภทหลักสูตร (สร้างจากข้อมูลอัตโนมัติ), ชิปกลุ่มคณะ 20 กลุ่ม
- Table view / Card view (มือถือเลือก card ให้อัตโนมัติ)
- Chart Top 10 / Top 50 / รายมหาวิทยาลัย × ยอดวิว / ยอดเพิ่ม 24 ชม. — เปลี่ยนตามตัวกรอง คลิกแท่งเพื่อดูรายละเอียด
- Modal รายละเอียด: กราฟแนวโน้มยอดวิว, โครงการแต่ละรอบ + จำนวนรับ, ค่าเทอม, ลิงก์ไป myTCAS
- นับถอยหลังรอบ 06:00 / 18:00 (คำนวณจากเวลาไทยเสมอ ไม่ขึ้นกับ timezone เครื่อง) + เตือนถ้าข้อมูลเก่าเกิน 13.5 ชม.
- Export CSV (UTF-8 with BOM → Excel แสดงไทยถูก) ตามผลกรองปัจจุบันทั้งหมด
- สลับภาษา TH / EN, ตัวกรองถูกเก็บใน URL (แชร์ลิงก์ได้)

### โครงสร้าง `data.json` (คีย์สั้น)
| key | ความหมาย | key | ความหมาย |
|---|---|---|---|
| `id` | program_id | `v` | ยอดวิว |
| `m` | major_id (`""` = หน้าหลัก) | `d` / `d24` | Δ จากรอบก่อน / 24 ชม. |
| `u` | university_id → `unis[u]=[th,en]` | `k` | อันดับทั้งประเทศ |
| `f/fe` `fd/fde` `p/pe` `mn/mne` | คณะ / สาขา / ชื่อหลักสูตร / วิชาเอก (th/en) | `s` | จำนวนรับรวม |
| `t` | ประเภท (ภาษาไทย ปกติ, นานาชาติ…) | `r` | `[R1,R2,R3,R4]` จำนวนรับรายรอบ |
| `c` | กลุ่มคณะ (multi-tag) | `st` | 1 = รอบนี้ดึงไม่สำเร็จ ใช้ค่าเดิม |

---

## ข้อควรทราบ
- ยอดวิวคือจำนวนการเปิดหน้าเว็บ ไม่ใช่จำนวนผู้สมัคร; วิชาเอก (`?major=X`) มีตัวนับแยกจากหน้าหลักของหลักสูตร
- โครงการนี้ไม่ใช่บริการทางการของ ทปอ. ใช้ข้อมูลสาธารณะด้วยอัตราที่สุภาพ หาก ทปอ. ขอให้หยุด/ลดความถี่ ควรปฏิบัติตาม
- endpoint ภายในอาจเปลี่ยนทุกปี TCAS (เช่น `tcas65.as.r.appspot.com`) — ถ้าเปลี่ยน ให้เปิด JS bundle ของ course.mytcas.com
  ค้นหา `apiBaseUrl` / `previewBaseUrl` แล้วแก้ค่าคงที่ `S3_BASE`, `VIEW_API` ด้านบน `scraper.py`
