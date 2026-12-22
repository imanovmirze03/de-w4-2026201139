# Həftə 4 · Şəki hava sensorları

**Mirzə İmanov · 2026201139 · M656a · 1–7 noyabr 2026**

Bu sınaqda müəllimin HTTP emalçısı yaddaşdakı bayt axınları ilə çağırılıb. Cavab kodları təsadüfi yaranıb və gözləmələr tətbiq olunub. TCP portu açılmayıb. Airflow CLI backfill 7 tarix üzrə 21 taskı uğurla bitirdi. Bu sınaqda API-nin eyni do_GET funksiyası TCP əvəzinə yaddaşda çağırıldı. [Lokal HTTP sınağı](logs/http_demo.log) ayrıca iki icrada 6 → 6 nəticəsini göstərir.

[Airflow icraları](logs/airflow_runs.txt)

## API və dayanıqlılıq

Mənbə [logs/pipeline.log](logs/pipeline.log) faylının son start qeydindən başlayan hissəsidir.
Hər request bir faktiki cəhddir. attempt > 1 olanlar təkrardır. wait_s planlaşdırılmış və
sleep funksiyasına verilmiş fasilədir. Xəta generatoru hər icrada dəyişə bilər.

| Göstərici | Nəticə |
|---|---:|
| Sorğular | 91 |
| HTTP 200 | 72 |
| HTTP 429 | 7 |
| HTTP 503 | 12 |
| Bağlantı və timeout xətaları | 0 |
| Təkrar cəhdlər | 19 |
| Ən uzun gözləmə, saniyə | 4.006 |

Şəkidə 6 sensor × 24 saat = gündə 144 ölçmə. per_page=20 ilə 7 tam səhifə
və 4 sətirlik son səhifə var. İlk günü təkrar emal etdik. Yeddi unikal gündə
1 008 ölçmə və 42 sensor-gün var. 24% nəzəri xəta ehtimalı ayrı icrada eyni faiz vəd etmir.

## İdempotentlik və keyfiyyət

1 noyabr üçün iki tam icradan sonra ümumi COUNT(*) **6 → 6** oldu.
Hər iki icrada həmin tarixə 6 sətir düşdü. Bronze xam JSON-u tarix və səhifəyə görə saxlayır.
Silver tarix, sensor və saat unikallığını yoxlayır. Gold SQLite bazasında (sensor, day)
əsas açarı ilə yenilənir. 42 sətir həm log, həm də generatorla müqayisə edildi.

## PM2.5 nəticəsi

Ən çox aşma **8 saat** olub. Bütün liderlər — **S52-6 (2026-11-04), S52-3 (2026-11-07)**.
Hədd ciddi şəkildə 35-dən böyükdür. 35,0 sayılmır.
Orta temperatur burada üç onluq mərtəbəyə yuvarlaqlaşdırılıb.

| Tarix | Sensor | Orta °C | Maks. PM2.5 | Həddi aşan saat |
|---|---|---:|---:|---:|
| 2026-11-01 | S52-1 | 11.504 | 41.3 | 6 |
| 2026-11-01 | S52-2 | 11.350 | 46.4 | 5 |
| 2026-11-01 | S52-3 | 11.921 | 46.8 | 5 |
| 2026-11-01 | S52-4 | 12.250 | 54.9 | 3 |
| 2026-11-01 | S52-5 | 14.083 | 42.3 | 7 |
| 2026-11-01 | S52-6 | 10.433 | 53.5 | 5 |
| 2026-11-02 | S52-1 | 11.654 | 48.5 | 5 |
| 2026-11-02 | S52-2 | 9.904 | 56.0 | 5 |
| 2026-11-02 | S52-3 | 11.308 | 39.9 | 4 |
| 2026-11-02 | S52-4 | 10.625 | 47.3 | 6 |
| 2026-11-02 | S52-5 | 11.829 | 43.9 | 6 |
| 2026-11-02 | S52-6 | 11.642 | 45.1 | 3 |
| 2026-11-03 | S52-1 | 12.721 | 53.2 | 5 |
| 2026-11-03 | S52-2 | 13.675 | 41.8 | 2 |
| 2026-11-03 | S52-3 | 13.075 | 55.7 | 7 |
| 2026-11-03 | S52-4 | 12.350 | 49.7 | 5 |
| 2026-11-03 | S52-5 | 13.467 | 45.6 | 6 |
| 2026-11-03 | S52-6 | 10.504 | 41.7 | 4 |
| 2026-11-04 | S52-1 | 11.408 | 39.8 | 4 |
| 2026-11-04 | S52-2 | 11.933 | 44.9 | 5 |
| 2026-11-04 | S52-3 | 11.050 | 41.9 | 4 |
| 2026-11-04 | S52-4 | 11.183 | 53.5 | 6 |
| 2026-11-04 | S52-5 | 9.613 | 43.8 | 4 |
| 2026-11-04 | S52-6 | 14.133 | 54.0 | 8 |
| 2026-11-05 | S52-1 | 11.304 | 52.2 | 7 |
| 2026-11-05 | S52-2 | 13.521 | 49.4 | 4 |
| 2026-11-05 | S52-3 | 12.304 | 54.1 | 6 |
| 2026-11-05 | S52-4 | 13.829 | 44.6 | 4 |
| 2026-11-05 | S52-5 | 11.354 | 45.7 | 5 |
| 2026-11-05 | S52-6 | 13.625 | 48.6 | 5 |
| 2026-11-06 | S52-1 | 12.483 | 44.9 | 6 |
| 2026-11-06 | S52-2 | 13.329 | 49.1 | 7 |
| 2026-11-06 | S52-3 | 13.312 | 48.6 | 5 |
| 2026-11-06 | S52-4 | 12.146 | 47.8 | 3 |
| 2026-11-06 | S52-5 | 14.512 | 61.2 | 6 |
| 2026-11-06 | S52-6 | 12.625 | 48.1 | 6 |
| 2026-11-07 | S52-1 | 11.279 | 48.3 | 3 |
| 2026-11-07 | S52-2 | 12.117 | 43.2 | 7 |
| 2026-11-07 | S52-3 | 9.825 | 54.5 | 8 |
| 2026-11-07 | S52-4 | 12.333 | 34.5 | 0 |
| 2026-11-07 | S52-5 | 11.062 | 57.4 | 4 |
| 2026-11-07 | S52-6 | 10.646 | 56.5 | 3 |

## İki müşahidə

1. Mock serverin kodunda tarix və ID ölçmələrin təsadüfi toxumunu təyin edir. Xəta seçimi ayrıca aparıldığı üçün eyni gün təkrar oxunanda göstəricilər sabit qalır.
2. HTTP başlıqlarının yoxlanması 429 cavabında Retry-After dəyərinin 2 saniyə olduğunu göstərir. Jitter gözləmənin üzərinə kiçik təsadüfi əlavə edir ki, bütün klientlər eyni anda qayıtmasın.
