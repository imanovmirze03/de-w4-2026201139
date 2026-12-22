# Həftə 4 · Şəki sensorları

**Mirzə İmanov · M656a · 2026201139**

[Hesabat](REPORT.md) · [Jurnal](logs/pipeline.log) · [DAG](dags/week4_2026201139.py) · [Qərarlar](DECISIONS.md) · [AI istifadəsi](AI_USAGE.md)

## Mac-da icra

Python 3 olan Mac-da qovluğu açın və `bash run.command` icra edin. İlk quraşdırmada internet lazımdır.
Skript lokal mühit, yalnız bu layihə üçün Airflow bazası və 127.0.0.1:8000-də API yaradır.
İlk günü iki dəfə icra edir, sonra 2026-11-01–07 üçün Airflow backfill edir.
Təkrar icra həmin tarixlər üzrə bu layihənin DAG run-larını sıfırlayıb yenidən qurur.
Əvvəlki pipeline.log nüsxəsi .tools qovluğunda qalır. REPORT.md son start qeydindən hesablanır.

Uğurlu icradan sonra [Airflow Grid](http://127.0.0.1:8080/dags/week4_2026201139/grid) səhifəsini açın.
İstifadəçi mirza, lokal təsadüfi parol .airflow/local-pass faylındadır. Finder-də
Command+Shift+. ilə gizli qovluqları göstərmək olar. Yalnız UI üçün `bash run.command ui` işləyir.
Arxa planda daimi scheduler tələb edilmir, bu versiyada CLI backfill icraları özü idarə edir.
Webserveri dayandırmaq üçün Ctrl+C basın.

## Sınaq və müdafiə

- Python 3.11 və PyArrow quraşdırılmış mühitdə `python test_w4.py` yoxlamaları işlədir.
- Şəbəkəsiz sınaq üçün `python run.py --in-process`, ardınca `python report.py` işlədin.
- HTTP rejimində API-ni ayrıca başladırsınızsa `python mock_api_w4.py 2026201139` və ikinci terminalda `python run.py` işlədin.
- `W4_RETRIES=3 python run.py --demo` hər səhifə üçün maksimum 4 cəhd edir. Airflow task retries ayrıca parametrdir.
- FAIL dəyişdikdə sorğu sayı dəyişə bilər. Ölçmələr ID və tarixdən hesablandığı üçün eyni günün Gold nəticələri eyni qalır.
- Backfill-dən sonra yenilənmiş REPORT.md, logs/pipeline.log, logs/airflow_runs.txt və [şəkillər](screenshots/) saxlanmalıdır. .airflow, .tools və .env paylaşılmır.

## Saxlanılmış icranın əhatəsi

[Airflow statusları](logs/airflow_runs.txt) yeddi uğurlu backfill icrasını göstərir.
Bu sınaqda test nüsxəsinin DAG modulunda `from run import in_process` və
`import src.retry` ilə `src.retry.http = in_process` təyin edildi.
Bütün digər mərhələlər eynidir. [Real HTTP sınağı](logs/http_demo.log)
şəbəkə üzərindən ayrıca iki dəfə 1 noyabrı emal edib. Jurnalların sayları birləşdirilmir.
