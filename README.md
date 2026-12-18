# df-sqldb
DreamFactory SQL Database Service

This is a service library for the DreamFactory platform containing a SQL database service and resources.
This is an add on to the DreamFactory Core library and requires the [df-core repository] (http://github.com/dreamfactorysoftware/df-core).

## Overview

DreamFactory is a secure, self-hosted enterprise data access platform that provides governed API access to any data source, connecting enterprise applications and on-prem LLMs with role-based access and identity passthrough.

## Role filters and lookups

A role can add a filter to every request on a table, for example `owner_id = {user.id}` (Roles > service access >
advanced filters). Lookups in the filter values are resolved for each request:

- Session lookups are compared as one value each: `{user.id}`, `{user.email}`, `{user.display_name}`,
  `{user.first_name}`, `{user.last_name}`, `{user.username}`, and the `{role.*}`, `{app.*}`, `{session.*}` and `{df.*}`
  lookups. In `IN` and `NOT IN` lists each item is one value, e.g. `owner_id IN ({user.id}, 0)`.
- With `CONTAINS`, `STARTS WITH`, `ENDS WITH` and `LIKE`, the text of a session lookup is matched as written: `%` and
  `_` in it (and `[` on SQL Server and SQL Anywhere) match only themselves. Wildcards written in the filter value keep
  their meaning.
- Lookup keys (global, app, role and user lookup keys) are put into the filter text, so a key can hold a list of
  values, e.g. `region IN ({allowed_regions})` with the value `'east','west'`.
- The field of each filter is a field of the table. Lookup keys can name it; session lookups are used in values only.

For filters that match the records a user owns, use `{user.id}` with `=` (or a lookup key set by an administrator);
a user's id stays the same when the profile is edited. The `params` of a request fill in that request's own
`filter` only.

## Request options

- `filter`, `order` and `group` take one string, and `fields` takes a string or an array of field names. Other values
  return 400 before any record is read or changed.
- Updates and deletes by filter (`PATCH`, `PUT` and `DELETE` with `filter`) need a filter with a condition. A filter
  that has none once its lookups are resolved, such as a blank one, returns 400.
- `id_field` takes the field names that records are returned with (the alias, where one is set). Other names return
  400; an `id_field` with only empty entries uses the primary key.
