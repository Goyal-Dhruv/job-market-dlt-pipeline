use catalog job_market;
use schema raw;
-- 1. AI Jobs Data
CREATE OR REFRESH STREAMING TABLE raw_jobs AS 
SELECT *, current_timestamp() AS ts FROM cloud_files('/Volumes/job_market/raw/raw_data/ai_jobs', 'json');

-- 2. Country Trends
CREATE OR REFRESH STREAMING TABLE raw_trends AS 
SELECT *, current_timestamp() AS ts FROM cloud_files('/Volumes/job_market/raw/raw_data/country_ai_trends/', 'json');

-- 3. Skills Demand
CREATE OR REFRESH STREAMING TABLE raw_skills AS 
SELECT *, current_timestamp() AS ts FROM cloud_files('/Volumes/job_market/raw/raw_data/skills_demand/', 'json');

-- 4. Job Mapping (Title Standardizer)
CREATE OR REFRESH STREAMING TABLE raw_mapping AS 
SELECT *, current_timestamp() AS ts FROM cloud_files('/Volumes/job_market/raw/raw_data/job_title_mapping/', 'json');

-- 5. Data Dictionary (Metadata)
CREATE OR REFRESH STREAMING TABLE raw_dictionary AS 
SELECT *, current_timestamp() AS ts FROM cloud_files('/Volumes/job_market/raw/raw_data/data_dictionary/', 'json');

-- Deduplicated Jobs with Standard Titles
CREATE OR REFRESH STREAMING LIVE TABLE cleaned_jobs;
APPLY CHANGES INTO LIVE.cleaned_jobs
FROM (
  SELECT j.*, m.standardized_title, m.role_category
  FROM STREAM(LIVE.raw_jobs) j
  LEFT JOIN LIVE.raw_mapping m ON j.job_title = m.job_title
)
KEYS (job_id) SEQUENCE BY ts STORED AS SCD TYPE 1;

-- Deduplicated Trends
CREATE OR REFRESH STREAMING LIVE TABLE cleaned_trends;
APPLY CHANGES INTO LIVE.cleaned_trends
FROM (SELECT * FROM STREAM(LIVE.raw_trends))
KEYS (country, year) SEQUENCE BY ts STORED AS SCD TYPE 1;

-- Deduplicated Skills
CREATE OR REFRESH STREAMING LIVE TABLE cleaned_skills;
APPLY CHANGES INTO LIVE.cleaned_skills
FROM (SELECT * FROM STREAM(LIVE.raw_skills))
KEYS (job_id, skill) SEQUENCE BY ts STORED AS SCD TYPE 1;

CREATE OR REFRESH LIVE TABLE final_market_intelligence AS
SELECT 
    j.job_id,
    j.standardized_title AS job_role,
    j.country,
    CAST(j.posted_year AS INT) as year,
    CAST(j.salary_max_usd AS FLOAT) as job_salary,
    CAST(t.avg_salary_usd AS FLOAT) as country_avg_salary,
    (CAST(j.salary_max_usd AS FLOAT) - CAST(t.avg_salary_usd AS FLOAT)) as salary_variance,
    t.top_skill as dominant_market_skill,
    s.skill as job_specific_skill,
    s.skill_level,
    j.ts,
    d.description as column_metadata
FROM LIVE.cleaned_jobs j
LEFT JOIN LIVE.cleaned_trends t ON j.country = t.country AND j.posted_year = t.year
LEFT JOIN LIVE.cleaned_skills s ON j.job_id = s.job_id
LEFT JOIN LIVE.raw_dictionary d ON d.column = 'skill';


