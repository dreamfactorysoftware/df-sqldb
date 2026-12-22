<?php

namespace DreamFactory\Core\SqlDb\Services;

use DreamFactory\Core\Utility\ScriptingSetting;

/**
 * Class SqliteDb
 *
 * @package DreamFactory\Core\SqlDb\Services
 */
class SqliteDb extends SqlDb
{
    /**
     * SqliteDb constructor.
     * @param array $settings
     * @throws \Exception
     */
    public function __construct($settings = [])
    {
        parent::__construct($settings);

        $this->setConfigBasedCachePrefix(array_get($this->config, 'database') . ':');
    }

    public static function adaptConfig(array &$config)
    {
        $config['driver'] = 'sqlite';
        parent::adaptConfig($config);
    }

    protected function initStatements($statements = [])
    {
        if (is_string($statements)) {
            $statements = [$statements];
        } elseif (!is_array($statements)) {
            $statements = [];
        }

        static::checkStatements($statements);
        array_unshift($statements, 'PRAGMA foreign_keys=1');
        foreach ($statements as $statement) {
            if (!empty($statement) && is_string($statement) && trim($statement) !== '') {
                $this->dbConn->statement($statement);
            }
        }
    }

    /**
     * Refuses connection statements that attach another database file or write a copy of the database
     * (ATTACH, VACUUM INTO) while all scripting is disabled for this instance.
     *
     * @param mixed $statements
     *
     * @throws \DreamFactory\Core\Exceptions\ServiceUnavailableException
     */
    public static function checkStatements($statements)
    {
        if (!ScriptingSetting::allDisabled()) {
            return;
        }
        foreach ((array)$statements as $statement) {
            if (is_string($statement) &&
                (preg_match('/\bATTACH\b/i', $statement) || preg_match('/\bVACUUM\b.*\bINTO\b/is', $statement))
            ) {
                ScriptingSetting::check('A SQLite statement that attaches or copies a database file (ATTACH, VACUUM INTO)');
            }
        }
    }
}
