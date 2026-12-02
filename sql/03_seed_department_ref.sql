-- Owner: M6. Keep in sync with data/department_ref.csv.
USE HospitalDB;
GO
INSERT INTO dbo.department_ref (department, total_beds, starting_occupied) VALUES
 ('ER', 30, 18), ('ICU', 12, 7), ('SURGERY', 20, 11),
 ('CARDIOLOGY', 18, 10), ('GENERAL_WARD', 60, 35), ('PEDIATRICS', 25, 12);
GO
