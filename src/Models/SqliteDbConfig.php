<?php
namespace DreamFactory\Core\SqlDb\Models;

use DreamFactory\Core\Database\Connectors\SQLiteConnector;
use DreamFactory\Core\Exceptions\BadRequestException;
use DreamFactory\Core\SqlDb\Services\SqliteDb;

/**
 * SqliteDbConfig
 *
 */
class SqliteDbConfig extends BaseSqlDbConfig
{
    protected $appends = ['database'];

    public function validate($data, $throwException = true)
    {
        $connection = $this->getAttribute('connection');
        if (empty($database = array_get($connection, 'database'))) {
            throw new BadRequestException("Database connection information must contain at least database name.");
        }
        // a lookup in the name is resolved when the service connects, and checked there
        if (is_string($database) && !str_contains($database, '{')) {
            SQLiteConnector::checkLocation($database);
        }
        SqliteDb::checkStatements($this->getAttribute('statements'));

        return parent::validate($data, $throwException);
    }

    protected function getConnectionFields()
    {
        return ['database'];
    }

    public static function getDriverName()
    {
        return 'sqlite';
    }

    public static function getDefaultPort()
    {
        return null;
    }

    public static function getDefaultConnectionInfo()
    {
        $defaults = [
            [
                'name'        => 'database',
                'label'       => 'Database',
                'type'        => 'string',
                'description' => 'The name or path of the database to connect to. This can be a lookup key.'
            ],
        ];

        return $defaults;
    }
}