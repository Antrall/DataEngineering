# Порядок запуска HW8

Команды для PowerShell, выполняются из корня `HW8`. Таблицы и S3 берутся из HW6 (каталог `..\HW6\catalog\catalog.db`) и HW3 (RustFS), ответы сервиса из HW7 (`..\HW7\results\vacancy_answers.csv`).

## Подготовка

```
cd ..\HW3
docker compose up -d
cd ..\HW8
pip install -r requirements.txt
$env:PYTHONPATH = (Resolve-Path ..\..).Path
```

## Запуск

```
jupyter notebook hw8_analysis.ipynb
```

Ноутбук выполняется сверху вниз (Run All), результаты расчётов сохранены в нём.

## Структура

```
HW8/
├── README.md, RUN.md, requirements.txt
└── hw8_analysis.ipynb    три части: разбор ответов сервиса, проверка гипотезы, качество данных и экономия вызовов
```
