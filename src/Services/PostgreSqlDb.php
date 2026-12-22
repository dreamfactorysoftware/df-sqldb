<?php

namespace DreamFactory\Core\SqlDb\Services;

use DreamFactory\Core\SqlDb\Resources\StoredFunction;
use DreamFactory\Core\SqlDb\Resources\StoredProcedure;
use DreamFactory\Core\Utility\ScriptingSetting;

/**
 * Class PostgreSqlDb
 *
 * @package DreamFactory\Core\SqlDb\Services
 */
class PostgreSqlDb extends SqlDb
{
    /**
     * Connection values the PostgreSQL connector writes into the connection string.
     */
    const CONNECTION_STRING_FIELDS = ['host', 'port', 'sslmode', 'database', 'charset', 'application_name'];

    /**
     * Of those, the values it writes in single quotes.
     */
    const QUOTED_CONNECTION_STRING_FIELDS = ['database', 'charset', 'application_name'];

    public static function adaptConfig(array &$config)
    {
        $config['driver'] = 'pgsql';
        parent::adaptConfig($config);
        static::checkConnectionValues($config);
    }

    /**
     * While all scripting is disabled for this instance, refuses connection values with characters that separate
     * settings in the PostgreSQL connection string.
     *
     * @param array $config      Connection configuration
     * @param bool  $withLookups Whether values may still hold lookup references, as in a configuration being saved
     *
     * @throws \DreamFactory\Core\Exceptions\ServiceUnavailableException
     */
    public static function checkConnectionValues(array $config, $withLookups = false)
    {
        ScriptingSetting::checkPostgresValues(
            array_intersect_key($config, array_flip(static::CONNECTION_STRING_FIELDS)),
            static::QUOTED_CONNECTION_STRING_FIELDS,
            $withLookups
        );
    }

    public function getResourceHandlers()
    {
        $handlers = parent::getResourceHandlers();

        $handlers[StoredProcedure::RESOURCE_NAME] = [
            'name'       => StoredProcedure::RESOURCE_NAME,
            'class_name' => StoredProcedure::class,
            'label'      => 'Stored Procedure',
        ];
        $handlers[StoredFunction::RESOURCE_NAME] = [
            'name'       => StoredFunction::RESOURCE_NAME,
            'class_name' => StoredFunction::class,
            'label'      => 'Stored Function',
        ];

        return $handlers;
    }
}