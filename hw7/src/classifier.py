import html
import re
import time

MODEL = "regex-ru-en-v1"
DELAY = 1.5
GRADE_PATTERNS = {
    "lead": r"lead|tech[ -]?lead|team[ -]?lead|лид(?:а|ом|ы)?|техлид\w*|тимлид\w*|ведущ(?:ий|его|ему|им|ая|ей)|руководител\w*\s+команд\w*",
    "senior": r"senior|сень[ео]р\w*|сениор\w*|старш(?:ий|его|ему|им|ая|ей)",
    "middle": r"middle|mid[ -]level|мидл\w*|миддл\w*",
    "junior": r"junior|джун(?:иор)?\w*|начинающ(?:ий|его|ему|им|ая|ей)|стаж[её]р\w*",
}
GRADE = {grade: re.compile(rf"\b(?:{pattern})\b") for grade, pattern in GRADE_PATTERNS.items()}
REMOTE = r"\b(?:удален(?:к\w*|н\w*)|дистанционн\w*|remote|работ\w*\s+из\s+дома)\b"
HYBRID = r"\b(?:гибрид\w*|hybrid|офис\w*\s*\+\s*удален\w*|удален\w*\s*\+\s*офис\w*)\b"
OFFICE = (
    r"\b(?:работ\w*\s+(?:только\s+)?в\s+(?:нашем\s+)?офис\w*"
    r"|(?:формат|график)(?:\s+работы)?\s*[:—-]?\s*офис\b"
    r"|в\s+офис\w*\s+(?:компании|работодателя)"
    r"|(?:только|строго|полностью)\s+в\s+офис\w*"
    r"|офисн\w*\s+(?:формат|график)|on[ -]?site|очно)\b"
)
NEGATION = re.compile(
    rf"(?:\bбез|\bне\s+(?:предусмотрен\w*|рассматрива\w*|возмож\w*))\s+(?:{REMOTE})"
    rf"|(?:{REMOTE})[^.\n;]{{0,40}}?\b(?:не\s+(?:предусмотрен\w*|рассматрива\w*|возмож\w*|допуска\w*)|невозмож\w*)"
)


def normalize(text):
    text = re.sub(r"<\s*(?:/?(?:p|li|div|h[1-6])|br)\b[^>]*>", "\n", html.unescape(text), flags=re.I)
    text = re.sub(r"</?[a-zA-Z][^>\n]*>", " ", text)
    return re.sub(r"[^\S\n]+", " ", text.casefold().replace("ё", "е"))


def grade_for(title, description):
    for text in (title, description):
        matches = [grade for grade, pattern in GRADE.items() if pattern.search(text)]
        if matches and (text == title or len(matches) == 1):
            return matches[0]
    return "unknown"


def format_for(text):
    text = NEGATION.sub(" ", text)
    if re.search(HYBRID, text):
        return "гибрид"
    if re.search(REMOTE, text):
        return "удалённо"
    if re.search(OFFICE, text):
        return "офис"
    return "не указано"


def classify(name, description):
    title, description = normalize(name), normalize(description)
    result = grade_for(title, description), format_for(f"{title}\n{description}")
    time.sleep(DELAY)
    return result
