CREATE CATALOG $admin:app VERSION '1.0.0'
  PARAMS (:manager identity)
AS (
  TABLEGROUP users USING SCHEMA $admin:users_schema
    USING IDENTITIES identities
    WITH ROWS (
      identities (keyId = :manager, publicKey = publicKey(:manager), name = 'Admin'),
      caps (label = 'manager', grantee = :manager)
    ),
  TABLEGROUP docs_group USING SCHEMA $admin:docs_schema
    BIND users => users
    USING IDENTITIES users.identities
);

CREATE DATABASE app_db USING CATALOG $admin:app AT '1.0.0'
  CREATORS ($admin)
  WITH PARAMS (:manager = $admin)
  BY $admin;
