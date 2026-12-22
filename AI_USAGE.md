# AI istifadəsi

ChatGPT (Codex) müəllimin generatorundan istifadə edərək extract, retry, transform,
load, Airflow DAG, test, hesabat və icra skriptlərini hazırlayıb. İlkin icrada
HTTP handler birbaşa yaddaşda işlədilib. Şəbəkə və Airflow sınaqlarının ayrıca
aparılması nəzərdə tutulur. REPORT.md və logun mode sahəsi nəticənin mənbəyini göstərir.
Generatorun hesablaması saxlanılıb. İdxal zamanı server başlamır və yalnız localhost dinlənilir.
