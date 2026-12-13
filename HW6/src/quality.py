import pyspark.sql.functions as functions
from pyspark.sql import Window

import DataEngineering.HW6.src.common as common


KNOWN_CURRENCIES = tuple(common.RUB_PER_CURRENCY)
DROP_ROW = "drop row"
EXCLUDE_SALARY = "exclude salary from medians"
KEEP_ROW = "keep row, no stacks"


def is_blank(column):
    return column.isNull() | (functions.trim(column) == "")


def quality_checks():
    # Ну тут с пояснениями, раз по условию надо

    # Зарплата в рублях после пересчёта (валюта и на руки) должна лежать в разумных границах 10 000 - 2 000 000.
    # Ловит опечатки в числе нулей, зарплаты в тысячах вместо рублей и неверную валюту: такие значения
    # сдвигают медиану навыка и попадают в её хвост. Подозрительная зарплата исключается из медиан,
    # а вакансия остаётся в подсчёте вакансий
    salary_in_range = (
        "salary_in_range",
        functions.col("salary_rub").isNull()
        | functions.col("salary_rub").between(common.MIN_SALARY_RUB, common.MAX_SALARY_RUB),
        EXCLUDE_SALARY,
    )

    # Нижняя граница вилки не может быть больше верхней. Нарушение означает перепутанные поля salary_from и
    # salary_to, и среднее по вилке из такой записи ничего не значит
    salary_bounds_ordered = (
        "salary_bounds_ordered",
        functions.col("salary_from").isNull()
        | functions.col("salary_to").isNull()
        | (functions.col("salary_from") <= functions.col("salary_to")),
        EXCLUDE_SALARY,
    )

    # Если зарплата указана, валюта должна быть из словаря курсов. Для неизвестной валюты пересчёт в рубли
    # даёт NULL, и зарплата молча пропала бы из медиан, поэтому такие случаи нужно видеть в отчёте
    salary_currency_known = (
        "salary_currency_known",
        (functions.col("salary_from").isNull() & functions.col("salary_to").isNull())
        | functions.col("currency").isin(*KNOWN_CURRENCIES),
        EXCLUDE_SALARY,
    )

    # Дата публикации не может быть в будущем: ни относительно сегодняшнего дня, ни относительно даты снимка
    # данных (вакансию нельзя выгрузить раньше, чем её опубликовали). По месяцу публикации разбита таблица,
    # поэтому ошибка в дате отправила бы вакансию в чужую партицию
    published_not_in_future = (
        "published_not_in_future",
        (functions.col("published_at") <= functions.current_timestamp())
        & (functions.to_date("published_at") <= functions.col("snapshot_date")),
        DROP_ROW,
    )

    # Обязательные поля (идентификатор, название, роль, дата публикации) не пусты. Без них вакансию нельзя
    # ни отнести к сегменту, ни разложить по месяцам публикации
    required_fields_present = (
        "required_fields_present",
        functions.col("vacancy_id").isNotNull()
        & ~is_blank(functions.col("name"))
        & ~is_blank(functions.col("role"))
        & functions.col("published_at").isNotNull(),
        DROP_ROW,
    )

    # У вакансии указан хотя бы один навык. Без навыков вакансия не попадает ни в один стек, но её зарплата
    # остаётся в общей медиане (как и в HW3), поэтому строку не удаляем, а только фиксируем, сколько таких вакансий
    skills_present = (
        "skills_present",
        functions.size("skills") > 0,
        KEEP_ROW,
    )

    # Преобразование строки навыков в список прошло корректно: нет пустых элементов, нет лишних пробелов по
    # краям, нет повторов (повтор навыка задвоил бы вакансию в счётчиках стеков), и список не теряет навыки:
    # число элементов не превышает число навыков в исходной строке
    skills_converted_correctly = (
        "skills_converted_correctly",
        (functions.size(functions.filter("skills", lambda skill: is_blank(skill) | (skill != functions.trim(skill)))) == 0)
        & (functions.size("skills") == functions.size(functions.array_distinct("skills")))
        & (functions.size("skills") <= functions.size(functions.split(functions.coalesce(functions.col("key_skills"), functions.lit("")), ","))),
        DROP_ROW,
    )

    # Приведение типов не потеряло значения: если исходная строка была непустой, а после приведения вышел
    # NULL, значит значение не разобралось (например, дата в другом формате или число с буквами)
    types_converted_correctly = (
        "types_converted_correctly",
        (is_blank(functions.col("raw_published_at")) | functions.col("published_at").isNotNull())
        & (is_blank(functions.col("raw_salary_from")) | functions.col("salary_from").isNotNull())
        & (is_blank(functions.col("raw_salary_to")) | functions.col("salary_to").isNotNull())
        & (is_blank(functions.col("raw_vacancy_id")) | functions.col("vacancy_id").isNotNull()),
        DROP_ROW,
    )

    # Идентификатор вакансии уникален. Дубликат задвоил бы вакансию и её зарплату во всех стеках
    vacancy_id_unique = (
        "vacancy_id_unique",
        functions.count("*").over(Window.partitionBy("vacancy_id")) == 1,
        DROP_ROW,
    )

    return [
        salary_in_range,
        salary_bounds_ordered,
        salary_currency_known,
        published_not_in_future,
        required_fields_present,
        skills_present,
        skills_converted_correctly,
        types_converted_correctly,
        vacancy_id_unique,
    ]


def apply_checks(frame):
    checks = quality_checks()
    for name, passed, _ in checks:
        frame = frame.withColumn(f"check_{name}", functions.coalesce(passed, functions.lit(False)))

    return frame, checks


def summarize(frame, checks):
    aggregates = [functions.count("*").alias("checked")]
    aggregates.extend(
        functions.sum(functions.when(~functions.col(f"check_{name}"), 1).otherwise(0)).alias(name)
        for name, _, _ in checks
    )
    totals = frame.agg(*aggregates).collect()[0]

    return [
        (name, action, totals["checked"], totals[name])
        for name, _, action in checks
    ]
