Проект: конвейер обработки данных для рекомендательной системы книг.

Данные загружаются как RAW в Hive/Spark, далее очищаются, строится рекомендательная модель (ALS), считается аналитика и метрики производительности, а результаты выводятся в Streamlit UI.

---

## Входная схема CSV

CSV соответствует логике схемы:

**reviews (Books_rating.csv)**
- Id
- Title
- Price
- User_id
- profileName
- review/helpfulness
- review/score
- review/time
- review/summary
- review/text

---

## 📁 Структура проекта

- `data/inbox/` — входные CSV
- `data/done/` — обработанные CSV (переносятся сюда по run_id)
- `jobs/` — Spark jobs (ingest / recs / analytics / export)
- `out/reports/` — готовые CSV-отчёты для UI
- `out/app/app.py` — Streamlit UI
- `docker/` — инфраструктура Spark + Hive в Docker
- `run_system.py` — запуск всей системы “одной кнопкой”

P.S. Некоторые папки и файлы могут находиться в репозитории по причине тестирования и проверки результатов.

---

## Запуск проекта
### Требования

Для запуска проекта необходимы:

- Docker
- Docker Compose
- Python версии 3.8+
- Минимум 8 GB RAM (рекомендуется)

Все тяжёлые зависимости (Spark, Hive) разворачиваются внутри Docker-контейнеров.

### Установка Python-зависимостей

Зависимости требуются для:
- Streamlit UI
- управляющего скрипта оркестрации

```bash
python -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

### Создание books-spark image

Находясь в папке docker/spark

```bash
docker build -t books-spark:3.5.1 .
```
### Генерация данных

Скачиваем csv по этой ссылке https://www.kaggle.com/datasets/mohamedbakhet/amazon-books-reviews/data?select=Books_rating.csv
Csv помещаем в data/original
В отдельном терминале

```bash
python scripts/generate.csv
```

### Проект запускается одной командой:

```bash
python run_system.py
```
