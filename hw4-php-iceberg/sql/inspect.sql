-- Предполагается подключение SQLite-каталога lake (см. README).
SHOW TABLES IN lake.silver;
SHOW TABLES IN lake.gold;
SELECT partition, record_count, file_count FROM lake.silver.php_vacancies.partitions
ORDER BY partition;
SELECT made_current_at, snapshot_id, parent_id, is_current_ancestor
FROM lake.gold.skill_salary.history ORDER BY made_current_at;
SELECT committed_at, snapshot_id, parent_id, operation
FROM lake.gold.skill_salary.snapshots ORDER BY committed_at;
SELECT name, type, snapshot_id FROM lake.gold.skill_salary.refs ORDER BY name;
SELECT k, count(*) stacks, count(median_net_rub) published_medians
FROM lake.gold.skill_salary VERSION AS OF 'hw3' GROUP BY k ORDER BY k;
SELECT k, count(*) stacks, count(median_net_rub) published_medians
FROM lake.gold.skill_salary GROUP BY k ORDER BY k;
