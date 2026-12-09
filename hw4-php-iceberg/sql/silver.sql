WITH unified AS (
    SELECT _source_row, vacancy_id, name AS title, role, area, salary_from, salary_to,
           currency, gross, split(key_skills, ';') AS skills_input, published_at,
           employer_id, experience, 'csv' AS source_file, 2 AS source_priority
      FROM lake.bronze.it_vacancies_raw
    UNION ALL
    SELECT _source_row, vacancy_id, name, role, area, salary_from, salary_to,
           currency, gross, from_json(skills_json, 'ARRAY<STRING>'), published_at,
           employer_id, experience, 'hh_zip', 1
      FROM lake.bronze.hh_archive
),
ranked AS (
    SELECT *, row_number() OVER (
        PARTITION BY nullif(trim(vacancy_id), ''),
                     CASE WHEN nullif(trim(vacancy_id), '') IS NULL
                          THEN concat(source_file, _source_row) END
        ORDER BY source_priority, cast(_source_row AS BIGINT)
    ) AS source_rank
    FROM unified
),
selected AS (
    SELECT * FROM ranked
    WHERE source_rank = 1 AND role = 'Программист, разработчик'
      AND (title RLIKE r'(?i)\bphp(?:[578](?:\.[0-9]+)*)?\b'
        OR coalesce(exists(skills_input, s -> s RLIKE r'(?i)(?U)^\s*php(?:[578](?:\.[0-9]+)*)?\s*$'), false))
),
typed AS (
    SELECT source_file, cast(_source_row AS BIGINT) AS source_row, title, role, area, experience,
           try_cast(vacancy_id AS BIGINT) AS vacancy_id,
           try_cast(employer_id AS BIGINT) AS employer_id,
           try_cast(substr(published_at, 1, 10) AS DATE) AS published_date,
           transform(coalesce(skills_input, cast(array() AS ARRAY<STRING>)),
                     s -> lower(trim(regexp_replace(s, r'(?U)\s+', ' ')))) AS skill_tokens,
           (source_file = 'hh_zip' AND skills_input IS NULL) AS skills_unreadable,
           upper(trim(currency)) AS currency_original,
           try_cast(nullif(trim(salary_from), '') AS DECIMAL(18,4)) AS salary_from_original,
           try_cast(nullif(trim(salary_to), '') AS DECIMAL(18,4)) AS salary_to_original,
           CASE lower(trim(gross)) WHEN 'true' THEN true WHEN 'false' THEN false END AS gross,
           salary_from AS raw_from, salary_to AS raw_to
    FROM selected
),
normalized AS (
    SELECT *,
           array_sort(array_distinct(filter(skill_tokens, s -> s IS NOT NULL AND s <> ''))) AS skills,
           CASE currency_original WHEN 'RUR' THEN 'RUB' WHEN 'BYR' THEN 'BYN'
                ELSE currency_original END AS currency,
           CASE WHEN salary_from_original > 0 AND salary_to_original > 0
                 THEN (salary_from_original + salary_to_original) / 2
                WHEN salary_from_original > 0 THEN salary_from_original
                WHEN salary_to_original > 0 THEN salary_to_original END AS positive_mid
    FROM typed
),
priced AS (
    SELECT n.*, f.rate_date AS fx_rate_date,
           CASE WHEN n.currency = 'RUB' THEN cast(1 AS DECIMAL(18,10)) ELSE f.rate_rub END AS fx_rate,
           CASE WHEN n.currency = 'RUB' AND gross = false THEN positive_mid END AS salary_hw3_rub
    FROM normalized n LEFT JOIN fx_cbr f ON n.currency = f.currency AND n.published_date = f.calendar_date
),
converted AS (
    SELECT *, cast(positive_mid * fx_rate AS DECIMAL(22,8)) AS salary_rub
    FROM priced
),
net AS (
    SELECT *, round(
      CASE WHEN gross = false THEN salary_rub
           WHEN gross = true AND year(published_date) IN (2023, 2024) THEN
             salary_rub * 0.87 -
             greatest(salary_rub * 12 - 5000000, 0) * 0.02 / 12
      END, 2) AS modeled_net_rub
    FROM converted
)
SELECT *, trunc(published_date, 'MONTH') AS published_month,
       -- Без ключа/названия нельзя проверить уникальность и отбор варианта.
       (vacancy_id IS NULL OR vacancy_id <= 0 OR coalesce(trim(title), '') = '') AS bad_required,
       -- Ошибку парсинга и дату из будущего нельзя отнести к достоверному месяцу.
       (published_date IS NULL OR published_date > DATE '{{AS_OF}}') AS bad_date,
       -- Пустой список допустим; битый JSON и нарушенная каноническая форма требуют внимания.
       (skills_unreadable OR cardinality(skills) <> cardinality(array_distinct(skills))
        OR exists(skills, s -> s IS NULL OR s = '' OR s <> trim(s))) AS bad_skills,
       -- Нечисловая/неположительная указанная граница портит оценку; пустая граница допустима.
       ((coalesce(trim(raw_from), '') <> '' AND (salary_from_original IS NULL OR salary_from_original <= 0))
        OR (coalesce(trim(raw_to), '') <> '' AND (salary_to_original IS NULL OR salary_to_original <= 0))) AS bad_bounds,
       -- Инверсию не исправляем перестановкой: запись источника неоднозначна.
       coalesce(salary_from_original > salary_to_original, false) AS reversed_bounds,
       -- Нельзя вычислить net без валюты, её курса или ясного gross/net.
       (positive_mid IS NOT NULL AND (fx_rate IS NULL OR gross IS NULL
         OR (gross AND year(published_date) NOT IN (2023, 2024)))) AS bad_salary_status,
       -- Выход за диапазон проверяем после перевода в рубли и удержания налога.
       coalesce(modeled_net_rub NOT BETWEEN 10000 AND 2000000, false) AS bad_range
FROM net
