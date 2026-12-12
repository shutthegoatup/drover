-- Hides from sqlc the columns drover no longer reads but has not yet dropped, so that no
-- generated query names them and dropping them later cannot break this release. Remove each
-- line here once a migration drops its column.
ALTER TABLE /* TEMPLATE: schema */job DROP COLUMN tags;
ALTER TABLE /* TEMPLATE: schema */schedule DROP COLUMN tags;
