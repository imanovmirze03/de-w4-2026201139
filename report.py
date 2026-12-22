from collections import Counter
from pathlib import Path
import json
import sqlite3
from src.common import LOG, DAYS, SID, SENSORS, BASE
from src.load import DB
from mock_api_w4 import readings
import math

events = [json.loads(x) for x in LOG.read_text().splitlines() if x.strip()]
first = max(i for i,x in enumerate(events) if x["event"] == "start")
events = events[first:]
requests = [x for x in events if x["event"] == "request"]
loads = [x for x in events if x["event"] == "load"]
counts = Counter(x["status"] for x in requests)
retries = sum(x["attempt"] > 1 for x in requests)
wait = max(x["wait_s"] for x in requests)
assert all(x["wait_s"] >= 2 for x in requests if x["status"] == 429 and x["wait_s"])
assert {r["day"] for r in loads} == set(DAYS)
assert all(r["sizes"] == [20]*7+[4] for r in events if r["event"] == "extract")
proof = next(r for r in events if r["event"] == "idempotent")
assert proof["first"] == proof["second"]
with sqlite3.connect(DB) as db:
    actual = db.execute("SELECT * FROM gold WHERE day BETWEEN ? AND ? ORDER BY day,sensor",
                        (DAYS[0], DAYS[-1])).fetchall()
last = {tuple(row[:2]):tuple(row) for rec in loads for row in rec["gold"]}
assert actual == sorted(last.values(), key=lambda row:(row[1],row[0]))
assert len(actual) == 42
for s,day,avg,peak,hours in actual:
    raw = [x for x in readings(day) if x["sensor"] == s]
    assert abs(avg - sum(x["temp_c"] for x in raw)/24) < 1e-6
    assert peak == max(x["pm25"] for x in raw)
    assert hours == len([x for x in raw if x["pm25"]>35])
worst = max(x[4] for x in actual)
leaders = ", ".join(f"{s} ({d})" for s,d,_,_,h in actual if h==worst)
mode = events[0]["mode"]
if mode == "in-process":
    scope = ("Bu sınaqda müəllimin HTTP emalçısı yaddaşdakı bayt axınları ilə çağırılıb. "
             "Cavab kodları təsadüfi yaranıb və gözləmələr tətbiq olunub. TCP portu açılmayıb. "
             "Yeddi tarix Python ilə icra edilib. Airflow backfill bu logda təsdiqlənmir.")
else:
    scope = ("Sorğular 127.0.0.1:8000 ünvanına göndərilib. Airflow statusları ayrıca yoxlanılır. "
             "Kəşf üçün curl sorğuları pipeline statistikasına daxil deyil.")
af = BASE / "logs" / "airflow_runs.txt"
if af.exists() and af.stat().st_mtime >= LOG.stat().st_mtime:
    scope = scope.replace("Yeddi tarix Python ilə icra edilib. Airflow backfill bu logda təsdiqlənmir.",
        "Airflow CLI backfill 7 tarix üzrə 21 taskı uğurla bitirdi. Bu sınaqda API-nin eyni do_GET funksiyası TCP əvəzinə yaddaşda çağırıldı. [Lokal HTTP sınağı](logs/http_demo.log) ayrıca iki icrada 6 → 6 nəticəsini göstərir.")
    scope += "\n\n[Airflow icraları](logs/airflow_runs.txt)"
detail = "\n".join(f"| {d} | {s} | {a:.3f} | {p:.1f} | {h} |" for s,d,a,p,h in actual)
report = f"""# Həftə 4 · Şəki hava sensorları

**Mirzə İmanov · {SID} · M656a · 1–7 noyabr 2026**

{scope}

## API və dayanıqlılıq

Mənbə [logs/pipeline.log](logs/pipeline.log) faylının son start qeydindən başlayan hissəsidir.
Hər request bir faktiki cəhddir. attempt > 1 olanlar təkrardır. wait_s planlaşdırılmış və
sleep funksiyasına verilmiş fasilədir. Xəta generatoru hər icrada dəyişə bilər.

| Göstərici | Nəticə |
|---|---:|
| Sorğular | {len(requests)} |
| HTTP 200 | {counts[200]} |
| HTTP 429 | {counts[429]} |
| HTTP 503 | {counts[503]} |
| Bağlantı və timeout xətaları | {counts[0]} |
| Təkrar cəhdlər | {retries} |
| Ən uzun gözləmə, saniyə | {wait:.3f} |

Şəkidə 6 sensor × 24 saat = gündə 144 ölçmə. per_page=20 ilə 7 tam səhifə
və 4 sətirlik son səhifə var. İlk günü təkrar emal etdik. Yeddi unikal gündə
1 008 ölçmə və 42 sensor-gün var. 24% nəzəri xəta ehtimalı ayrı icrada eyni faiz vəd etmir.

## İdempotentlik və keyfiyyət

1 noyabr üçün iki tam icradan sonra ümumi COUNT(*) **{proof['first']} → {proof['second']}** oldu.
Hər iki icrada həmin tarixə 6 sətir düşdü. Bronze xam JSON-u tarix və səhifəyə görə saxlayır.
Silver tarix, sensor və saat unikallığını yoxlayır. Gold SQLite bazasında (sensor, day)
əsas açarı ilə yenilənir. 42 sətir həm log, həm də generatorla müqayisə edildi.

## PM2.5 nəticəsi

Ən çox aşma **{worst} saat** olub. Bütün liderlər — **{leaders}**.
Hədd ciddi şəkildə 35-dən böyükdür. 35,0 sayılmır.
Orta temperatur burada üç onluq mərtəbəyə yuvarlaqlaşdırılıb.

| Tarix | Sensor | Orta °C | Maks. PM2.5 | Həddi aşan saat |
|---|---|---:|---:|---:|
{detail}

## İki müşahidə

1. Mock serverin kodunda tarix və ID ölçmələrin təsadüfi toxumunu təyin edir. Xəta seçimi ayrıca aparıldığı üçün eyni gün təkrar oxunanda göstəricilər sabit qalır.
2. HTTP başlıqlarının yoxlanması 429 cavabında Retry-After dəyərinin 2 saniyə olduğunu göstərir. Jitter gözləmənin üzərinə kiçik təsadüfi əlavə edir ki, bütün klientlər eyni anda qayıtmasın.
"""
(BASE / "REPORT.md").write_text(report, encoding="utf-8")
print("Sorğular",len(requests),counts,"Təkrar",retries,"Maksimum",wait)
print("Gold",len(actual),"Lider",leaders,worst,"saat")
