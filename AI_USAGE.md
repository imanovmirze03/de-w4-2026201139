# AI istifadəsi

ChatGPT (Codex) müəllimin API generatoru əsasında səhifələmə, retry, transform,
upsert, Airflow DAG, Mac icra skripti, testlər və hesabat hazırlayıb. API-nin
ölçmə düsturu saxlanıb, server yalnız lokal interfeysdə işləyir. İlk avtomatik
sınaq API emalçısını yaddaşda çağırıb. Daha sonra tələbə Mac-da skripti başladıb.
AI köməyi ilə Airflow prosesinin dayanması araşdırılıb və hər task üçün ayrıca
Python prosesi seçilib. Yekun jurnal və hesabat real localhost HTTP sorğularına
və yeddi uğurlu Airflow icrasına əsaslanır.
