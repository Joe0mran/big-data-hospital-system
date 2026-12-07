-- Day 1 Task 2: seed department_ref. Owner: M6.
-- Put this code in: sql/03_seed_department_ref.sql (replace old)
-- Run in SSMS after 02. Safe to re-run: MERGE updates, no dupes.
--
-- The 10 canonical departments with M2's numbers, same as
-- data/department_ref.csv and docs/data_contract.md.
-- total_beds = peak patients present in the replay slice + 15%.
-- starting_occupied = already admitted at the slice start.
USE HospitalDB;
GO

MERGE dbo.department_ref AS target
USING (VALUES
    ('EMERGENCY',       101, 60),
    ('ICU',             111, 80),
    ('CARDIOLOGY',      115, 76),
    ('NEUROLOGY',       103, 75),
    ('ONCOLOGY',        102, 63),
    ('ORTHOPEDICS',     102, 74),
    ('GENERAL_SURGERY', 112, 74),
    ('GYNECOLOGY',      106, 83),
    ('PEDIATRICS',       90, 65),
    ('DERMATOLOGY',     111, 74)
) AS source (department, total_beds, starting_occupied)
ON target.department = source.department
WHEN MATCHED THEN
    UPDATE SET target.total_beds = source.total_beds,
               target.starting_occupied = source.starting_occupied
WHEN NOT MATCHED BY TARGET THEN
    INSERT (department, total_beds, starting_occupied)
    VALUES (source.department, source.total_beds,
            source.starting_occupied);
GO

-- Check: 10 rows, canonical names.
--   SELECT * FROM dbo.department_ref ORDER BY department;
