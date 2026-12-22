# Qərar jurnalı

| Qərar | Alternativ | Əsaslandırma |
|---|---|---|
| 5 saniyə timeout, ilk cəhddən sonra ən çox 6 təkrar | Limitsiz təkrarlamaq | Bir nasaz səhifə işi sonsuz saxlamır. 24% müstəqil xəta ehtimalında 7 uğursuz cəhdin ehtimalı təxminən 0,0046%-dir. Airflow səviyyəsində əlavə iki task təkrarı var. |
| 0,5 saniyədən başlayan eksponensial gecikmə, 8 saniyə tavan və 0–0,25 saniyə jitter | Sabit fasilə | Retry-After saniyəsi aşağı həddir. Jitter eyni anda müraciətləri yayır. 404 dərhal dayandırılır. |
| SQLite PRIMARY KEY(sensor,day) və ON CONFLICT DO UPDATE | Hər icrada INSERT və ya tam silmə | Təkrar gün yeni sətir yaratmır. Düzələn ölçmələr həmin açarda yenilənir. Altı sensor bir tranzaksiyada yazılır. |
| Bronze və Silver tarix üzrə bölünür | Sensor və saat üzrə ayrıca fayllar | Backfill yalnız bir günün fayllarını dəyişir. Gündə 144 kiçik fayl əvəzinə bir Parquet kifayətdir. |
| API yalnız 127.0.0.1-də işləyir | Bütün şəbəkə interfeysləri | API və Airflow bir Mac-da işləyir. Kənar cihazlara giriş lazım deyil. |
