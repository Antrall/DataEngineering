import re


GRADE_PATTERNS = [
    ("lead", re.compile(r"\blead\b|team\s*lead|тимлид|тим\s*лид|\bлид\b|\bлидер|руководител")),
    ("senior", re.compile(r"senior|сеньор|синьор|старш")),
    ("middle", re.compile(r"middle|мидл|миддл")),
    ("junior", re.compile(r"junior|джуниор|\bджун\b|младш|стаж[её]р|\bintern(?:ship)?\b|trainee|начинающ")),
]

WORK_FORMAT_PATTERNS = [
    ("гибрид", re.compile(r"гибрид|hybrid|частичн\w*\s+(?:\w+\s+)?(?:удал[её]н|дистанц)|(?:удал[её]н|дистанц)\w*\s+(?:\w+\s+)?частичн")),
    ("удалённо", re.compile(r"удал[её]н|дистанцион|remote|из\s+дома")),
    ("офис", re.compile(r"офис|office|on-?site")),
]

MODEL_NAME = "regex-rules-v1"
UNKNOWN_GRADE = "unknown"
UNSPECIFIED_FORMAT = "не указано"


def first_match(patterns, text, default):
    for label, pattern in patterns:
        if pattern.search(text):
            return label

    return default


def classify(name, description):
    text = f"{name}. {description}".lower()

    grade = first_match(GRADE_PATTERNS, text, UNKNOWN_GRADE)
    work_format = first_match(WORK_FORMAT_PATTERNS, text, UNSPECIFIED_FORMAT)

    return grade, work_format
