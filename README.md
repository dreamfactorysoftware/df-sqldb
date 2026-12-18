# df-sqldb
DreamFactory SQL Database Service

This is a service library for the DreamFactory platform containing a SQL database service and resources.
This is an add on to the DreamFactory Core library and requires the [df-core repository] (http://github.com/dreamfactorysoftware/df-core).

## Turning off all scripting

With `DF_SCRIPTING_DISABLE=all` (or `true`, `1`, `yes`, `on`), a SQLite service is limited to database files in the SQLite
storage folder (`DF_SQLITE_STORAGE`): the database must be a name without a folder or a path inside that folder, and
connection statements that attach or copy database files (`ATTACH`, `VACUUM INTO`) are refused. Both are checked when
the configuration is saved and when the service connects, and answer 503.

PostgreSQL and AlloyDB services: host, port and SSL mode may not contain a space, `;`, a single quote or a backslash,
and database, character set and application name may not contain a single quote or a backslash.

MySQL-based services: the driver options `PDO::MYSQL_ATTR_LOCAL_INFILE` and `PDO::MYSQL_ATTR_LOCAL_INFILE_DIRECTORY`
(`Pdo\Mysql::ATTR_LOCAL_INFILE`, `Pdo\Mysql::ATTR_LOCAL_INFILE_DIRECTORY`) are refused.

These are checked the same way, when the configuration is saved and when the service connects. With the setting unset,
or naming only some engines, these services work as before.

## Overview

DreamFactory is a secure, self-hosted enterprise data access platform that provides governed API access to any data source, connecting enterprise applications and on-prem LLMs with role-based access and identity passthrough.
