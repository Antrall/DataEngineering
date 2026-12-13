# Порядок запуска HW6

Команды для PowerShell, выполняются из корня `HW6`. Данные и S3 берутся из HW3.

## Подготовка

```
cd ..\HW3
docker compose up -d
cd ..\HW6
pip install -r requirements.txt
$env:PYTHONPATH = (Resolve-Path ..\..).Path
```

## Этапы (пишут в logs\)

```
python src\bronze.py
python src\silver.py
python src\quality_selftest.py
python src\gold.py
python src\compare_hw3.py
python src\snapshots.py
python src\inspect_warehouse.py
python src\make_charts.py
```

Каталог таблиц лежит в `catalog\catalog.db` (SQLite), сами таблицы Iceberg в бакете `hh-lake` (префикс `warehouse`) в S3 из HW3.

## Структура

```
HW6/
├── README.md, RUN.md, requirements.txt
├── src\          скрипты слоёв, проверки качества, сверка с HW3, работа со снапшотами
├── logs\         журналы запусков по этапам
├── results\      проверки качества, топ-10 витрины, сравнение версий витрины
└── report\       отчёт (report.pdf) и скриншоты
```
