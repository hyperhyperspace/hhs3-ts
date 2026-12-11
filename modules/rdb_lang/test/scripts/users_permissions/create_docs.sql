CREATE SCHEMA $admin:docs_schema AS (
  TABLE docs (
    body string
  ) ALLOW insert IF EXISTS (users.caps WHERE label = 'writer' AND grantee = $author)
);
