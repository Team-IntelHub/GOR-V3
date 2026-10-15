-- Run once per cluster as a superuser. Roles are cluster-level, so they live outside migrations.
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'gor_owner') THEN
    CREATE ROLE gor_owner LOGIN;          -- DDL / migrations
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'gor_app') THEN
    CREATE ROLE gor_app LOGIN;            -- application: INSERT/SELECT only
  END IF;
END $$;
