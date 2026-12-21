# Порядок запуска HW9

Команды выполняются из корня `HW9`. Таблицы и S3 берутся из HW6 и HW3.

## Подготовка

```
cd ..\HW3
docker compose up -d
cd ..\HW9
pip install -r requirements.txt
$env:PYTHONPATH = (Resolve-Path ..\..).Path
```

## Запуск

```
jupyter notebook hw9_spark_plan.ipynb
```

## Структура

```
HW9/
├── README.md, RUN.md, requirements.txt
├── hw9_spark_plan.ipynb    расчёт пар навыков, физический план, граф стадий, ответы на вопросы
└── images\                 DAG Visualization из Spark UI
```
