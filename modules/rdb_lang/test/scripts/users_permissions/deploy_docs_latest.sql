ALTER CATALOG $admin:app VERSION '1.1.0' AS (
  UPDATE SCHEMA $admin:docs_schema TO LATEST ON docs_group
) BY $admin;

UPDATE CATALOG $admin:app TO '1.1.0' ON app_db BY $admin;
