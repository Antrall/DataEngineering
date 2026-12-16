# Порядок запуска HW7

Команды для PowerShell, выполняются из корня `HW7`. Таблицы и S3 берутся из HW6 (каталог `..\HW6\catalog\catalog.db`) и HW3 (RustFS).

## Подготовка

```
cd ..\HW3
docker compose up -d
cd ..\HW7
docker compose up -d
pip install -r requirements.txt
$env:PYTHONPATH = (Resolve-Path ..\..).Path
```

## Этапы (пишут в logs\)

```
python src\prepare_batch.py
python src\setup_topics.py
python src\run_pipeline.py
python src\check_table.py
python src\make_charts.py
```

## Структура

```
HW7/
├── README.md, RUN.md, requirements.txt, docker-compose.yml
├── schemas\      схемы сообщений двух топиков
├── src\          отправитель, сервис решений, приёмник, правила, проверки
├── logs\         журналы запусков и сервисов
├── results\      отобранный набор вакансий, метрики, выгрузка таблицы ответов
└── report\       отчёт (report.pdf) и картинки
```
