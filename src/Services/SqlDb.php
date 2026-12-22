<?php

namespace DreamFactory\Core\SqlDb\Services;

use DreamFactory\Core\Database\Services\BaseDbService;
use DreamFactory\Core\SqlDb\Resources\Table;
use DreamFactory\Core\Utility\ResourcesWrapper;
use DreamFactory\Core\Utility\ScriptingSetting;
use Illuminate\Database\DatabaseManager;
use DbSchemaExtensions;

/**
 * Class SqlDb
 *
 * @package DreamFactory\Core\SqlDb\Services
 */
class SqlDb extends BaseDbService
{
    /**
     * Drivers that connect with the PDO MySQL driver.
     */
    const MYSQL_DRIVERS = ['mysql', 'mariadb', 'memsql', 'singlestore'];

    /**
     * Create a new SqlDbSvc
     *
     * @param array $settings
     *
     * @throws \InvalidArgumentException
     * @throws \Exception
     */
    public function __construct($settings = [])
    {
        parent::__construct($settings);

        static::adaptConfig($this->config);

        $prefix = '';
        $parts = ['host', 'port', 'database', 'username', 'schema'];
        foreach ($parts as $part) {
            $prefix .= array_get($this->config, $part);
        }

        $this->setConfigBasedCachePrefix($prefix . ':');
    }

    public function getResourceHandlers()
    {
        $handlers = parent::getResourceHandlers();

        $handlers[Table::RESOURCE_NAME] = [
            'name'       => Table::RESOURCE_NAME,
            'class_name' => Table::class,
            'label'      => 'Table',
        ];

        return $handlers;
    }

    public static function getDriverName()
    {
        return null;
    }

    /**
     * {@inheritdoc}
     */
    public static function adaptConfig(array &$config)
    {
        if (!isset($config['driver']) && ($driver = static::getDriverName())) {
            $config['driver'] = $driver;
        }

        if (!isset($config['charset'])) {
            $config['charset'] = 'utf8';
        }

        if (!isset($config['collation'])) {
            $config['collation'] = 'utf8_unicode_ci';
        }

        // must be there
        if (!array_key_exists('database', $config)) {
            $config['database'] = null;
        }

        // must be there
        if (!array_key_exists('prefix', $config)) {
            $config['prefix'] = null;
        }

        $options = array_get($config, 'options', []);
        if (!is_array($options)) {
            // laravel database config requires options to be [], not null
            $config['options'] = [];
        } else {
            foreach ($options as $key => $value) {
                // Convert key and value constants like PDO::XXX
                $key = static::optionConstant($key);
                $value = static::optionConstant($value);
                $config['options'][$key] = $value;
            }
            static::checkOptions($config['driver'] ?? null, $config['options'] ?? []);
        }
    }

    /**
     * While all scripting is disabled for this instance, refuses the PDO MySQL options that let the database server
     * read files of this instance with LOAD DATA LOCAL (PDO::MYSQL_ATTR_LOCAL_INFILE,
     * PDO::MYSQL_ATTR_LOCAL_INFILE_DIRECTORY).
     *
     * @param string|null $driver  Driver of the service
     * @param mixed       $options Driver options; keys and values as configured or as constant values
     *
     * @throws \DreamFactory\Core\Exceptions\ServiceUnavailableException
     */
    public static function checkOptions($driver, $options)
    {
        if (!is_array($options) || !in_array($driver, static::MYSQL_DRIVERS, true) || !ScriptingSetting::allDisabled()) {
            return;
        }

        $names = [];
        foreach (['LOCAL_INFILE', 'LOCAL_INFILE_DIRECTORY'] as $attribute) {
            // Pdo\Mysql::ATTR_* since PHP 8.4, PDO::MYSQL_ATTR_* before
            foreach (['Pdo\\Mysql::ATTR_' . $attribute, 'PDO::MYSQL_ATTR_' . $attribute] as $constant) {
                if (defined($constant)) {
                    $names[constant($constant)] = 'PDO::MYSQL_ATTR_' . $attribute;
                    break;
                }
            }
        }
        foreach ($options as $key => $value) {
            $key = static::optionConstant($key);
            $value = static::optionConstant($value);
            if (is_numeric($key) && isset($names[(int)$key]) && !empty($value)) {
                ScriptingSetting::check('The driver option ' . $names[(int)$key], 'Remove it from the driver options.');
            }
        }
    }

    /**
     * Value of a driver option given as a constant name, e.g. "PDO::MYSQL_ATTR_SSL_CA"; other values as they are.
     * PDO::MYSQL_ATTR_* names resolve through Pdo\Mysql::ATTR_* where that class exists (PHP 8.4 and later).
     *
     * @param mixed $name
     *
     * @return mixed
     */
    protected static function optionConstant($name)
    {
        if (!is_string($name)) {
            return $name;
        }
        if (preg_match('/^\\\\?PDO::MYSQL_ATTR_(\w+)$/', $name, $match) &&
            defined($current = 'Pdo\\Mysql::ATTR_' . $match[1])) {
            return constant($current);
        }

        return defined($name) ? constant($name) : $name;
    }

    protected function initializeConnection()
    {
        $name = 'service.' . $this->name;
        $this->config['name'] = $name;
        // add config to global for reuse, todo check existence and update?
        config(['database.connections.service.' . $this->name => $this->config]);

        /** @type DatabaseManager $db */
        $db = app('db');
        $this->dbConn = $db->connection('service.' . $this->name);

        $this->initStatements(array_get($this->config, 'statements', []));

        $driver = $this->dbConn->getDriverName();
        if (null === $this->schema = DbSchemaExtensions::getSchemaExtension($driver, $this->dbConn)) {
            throw new \Exception("Driver '$driver' is not supported by this software.");
        }
    }

    /**
     * Object destructor
     */
    public function __destruct()
    {
        if (env('APP_ENV') !== 'testing') {
            /** @type DatabaseManager $db */
            $db = app('db');
            $db->disconnect('service.' . $this->name);
        }
        parent::__destruct();
    }

    protected function initStatements($statements = [])
    {
        if (is_string($statements)) {
            $statements = [$statements];
        } elseif (!is_array($statements)) {
            $statements = [];
        }

        foreach ($statements as $statement) {
            if (!empty($statement) && is_string($statement) && trim($statement) !== '') {
                $this->dbConn->statement($statement);
            }
        }
    }

    protected function getApiDocSchemas()
    {
        $wrapper = ResourcesWrapper::getWrapper();

        $add = [
            'StoredRoutineSchemas'         => [
                'type'       => 'object',
                'properties' => [
                    $wrapper => [
                        'type'        => 'array',
                        'description' => 'An array of routine definitions.',
                        'items'       => [
                            '$ref' => '#/components/schemas/StoredRoutineSchema',
                        ],
                    ],
                ],
            ],
            'StoredRoutineSchema'          => [
                'type'       => 'object',
                'properties' => [
                    'name'          => [
                        'type'        => 'string',
                        'description' => 'Identifier/Name for the routine.',
                    ],
                    'label'         => [
                        'type'        => 'string',
                        'description' => 'Displayable name for the routine.',
                    ],
                    'description'   => [
                        'type'        => 'string',
                        'description' => 'Description for the routine.',
                    ],
                    'return_type'   => [
                        'type'        => 'string',
                        'description' => 'Displayable plural name for the routine.',
                    ],
                    'return_schema' => [
                        'type'        => 'string',
                        'description' => 'Field(s), if any, that represent the primary key of each record.',
                    ],
                    'params'        => [
                        'type'        => 'array',
                        'description' => 'An array of available fields in each record.',
                        'items'       => [
                            '$ref' => '#/components/schemas/StoredRoutineParameterSchema',
                        ],
                    ],
                ],
            ],
            'StoredRoutineParameterSchema' => [
                'type'       => 'object',
                'properties' => [
                    'name'       => [
                        'type'        => 'string',
                        'description' => 'Identifier/Name for the parameter.',
                    ],
                    'position'   => [
                        'type'        => 'string',
                        'description' => 'Displayable singular name for the parameter.',
                    ],
                    'param_type' => [
                        'type'        => 'string',
                        'description' => 'Displayable plural name for the parameter.',
                    ],
                    'type'       => [
                        'type'        => 'string',
                        'description' => 'The DreamFactory abstract data type for this parameter.',
                    ],
                    'db_type'    => [
                        'type'        => 'string',
                        'description' => 'The native database type used for this parameter.',
                    ],
                    'length'     => [
                        'type'        => 'integer',
                        'format'      => 'int32',
                        'description' => 'The maximum length allowed (in characters for string, displayed for numbers).',
                    ],
                    'precision'  => [
                        'type'        => 'integer',
                        'format'      => 'int32',
                        'description' => 'Total number of places for numbers.',
                    ],
                    'scale'      => [
                        'type'        => 'integer',
                        'format'      => 'int32',
                        'description' => 'Number of decimal places allowed for numbers.',
                    ],
                    'default'    => [
                        'type'        => 'string',
                        'description' => 'Default value for this parameter.',
                    ],
                ],
            ],
        ];

        return array_merge(parent::getApiDocSchemas(), $add);
    }
}