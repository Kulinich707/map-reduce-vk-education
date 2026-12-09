-- После array_sort/array_distinct каждый упорядоченный набор индексов
-- i < j < l возникает один раз на вакансию. Пустой стек даёт ноль строк.
WITH members AS (
  SELECT salary_net_rub, salary_hw3_rub, modeled_net_rub, currency,
         size(skills) AS n, skills, i, first_skill
  FROM lake.silver.php_vacancies LATERAL VIEW posexplode(skills) p AS i, first_skill
),
pairs AS (
  SELECT *, j, element_at(skills, j + 1) AS second_skill
  FROM members
  LATERAL VIEW explode(CASE WHEN i + 1 < n THEN sequence(i + 1, n - 1)
                       ELSE cast(array() AS ARRAY<INT>) END) q AS j
),
stacks AS (
  SELECT array(first_skill) AS stack, salary_net_rub, salary_hw3_rub, modeled_net_rub, currency FROM members
  UNION ALL
  SELECT array(first_skill, second_skill), salary_net_rub, salary_hw3_rub, modeled_net_rub, currency FROM pairs
  UNION ALL
  SELECT array(first_skill, second_skill, element_at(skills, k + 1)),
         salary_net_rub, salary_hw3_rub, modeled_net_rub, currency
  FROM pairs
  LATERAL VIEW explode(CASE WHEN j + 1 < n THEN sequence(j + 1, n - 1)
                       ELSE cast(array() AS ARRAY<INT>) END) r AS k
)
SELECT size(stack) AS k, stack, count(*) AS vacancy_count,
       count(salary_net_rub) AS salary_count,
       cast(median(salary_net_rub) AS DECIMAL(20,3)) AS median_clean,
       count(salary_hw3_rub) AS hw3_salary_count,
       cast(median(salary_hw3_rub) AS DECIMAL(20,3)) AS hw3_median,
       cast(median(CASE WHEN currency = 'RUB' THEN modeled_net_rub END) AS DECIMAL(20,3)) AS rub_with_gross_median,
       cast(median(modeled_net_rub) AS DECIMAL(20,3)) AS all_before_quality_median
FROM stacks
GROUP BY stack
