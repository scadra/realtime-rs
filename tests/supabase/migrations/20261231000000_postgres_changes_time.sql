-- The live test of a typed filter on a time: a nullable `timestamptz`
-- column, so that the rows of the other tests stay as they are.
ALTER TABLE public.rust_postgres_changes ADD COLUMN at timestamptz;
