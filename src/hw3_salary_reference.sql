-- Source: HW3_DataEng commit 07c8223da8701afddd007bfd863558c521b4261b, salary.sql (stage 1).
CREATE OR REPLACE TABLE vac_all AS
SELECT
    vacancy_id,
    employer_id,
    name,
    area,
    experience,
    COALESCE(key_skills, '') AS key_skills,
    try_cast(salary_from AS DOUBLE) AS sf,
    try_cast(salary_to AS DOUBLE) AS st,
    currency,
    gross
FROM read_csv('@CSV@',
              header = true, delim = ',', quote = '"', escape = '"',
              all_varchar = true, strict_mode = false)
WHERE role = 'Программист, разработчик'
  AND (
        regexp_matches(replace(lower(COALESCE(name, '')), 'с#', 'c#'),
                       'c#|c ?sharp|\.net([^a-z]|$)|dotnet')
     OR regexp_matches(replace(lower(COALESCE(key_skills, '')), 'с#', 'c#'),
                       'c#|c ?sharp|\.net([^a-z]|$)|dotnet')
  );

CREATE OR REPLACE TABLE skills AS
SELECT DISTINCT vacancy_id, skill
FROM (
    SELECT vacancy_id,
           replace(lower(trim(unnest(string_split(key_skills, ';')))), 'с#', 'c#') AS skill
    FROM vac_all
)
WHERE skill <> '';

CREATE OR REPLACE TABLE skill_freq AS
SELECT skill, count(*) AS freq FROM skills GROUP BY skill;

CREATE OR REPLACE TABLE sal_raw AS
SELECT vacancy_id, employer_id, name, area, experience, gross,
       (CASE WHEN sf IS NOT NULL AND st IS NOT NULL THEN (sf + st) / 2
             WHEN sf IS NOT NULL THEN sf
             ELSE st END)
       * (CASE WHEN gross = 'true' THEN 0.87 ELSE 1.0 END) AS net
FROM vac_all
WHERE currency = 'RUR' AND (sf IS NOT NULL OR st IS NOT NULL);

CREATE OR REPLACE TABLE sal_clip AS
SELECT * FROM sal_raw WHERE net BETWEEN 20000 AND 1000000;

CREATE OR REPLACE TABLE sal AS
SELECT * EXCLUDE (rn)
FROM (
    SELECT *, row_number() OVER (PARTITION BY employer_id, lower(name), net ORDER BY vacancy_id) AS rn
    FROM sal_clip
)
WHERE rn = 1;

CREATE OR REPLACE TABLE ss AS
SELECT s.vacancy_id, s.skill, v.net, v.area, v.experience, v.employer_id
FROM skills s JOIN sal v ON v.vacancy_id = s.vacancy_id;

CREATE OR REPLACE TABLE skill_med AS
SELECT skill, count(*) AS n, median(net) AS med FROM ss GROUP BY skill;

