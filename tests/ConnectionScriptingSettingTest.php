<?php

namespace DreamFactory\Core\SqlDb\Tests;

use DreamFactory\Core\Exceptions\ServiceUnavailableException;
use DreamFactory\Core\SqlDb\Models\AlloyDbConfig;
use DreamFactory\Core\SqlDb\Models\PgSqlDbConfig;
use DreamFactory\Core\SqlDb\Models\SqlDbConfig;
use DreamFactory\Core\SqlDb\Services\PostgreSqlDb;
use DreamFactory\Core\SqlDb\Services\SqlDb;
use Illuminate\Config\Repository;
use Illuminate\Container\Container;
use PHPUnit\Framework\TestCase;

/**
 * PostgreSQL connection values and MySQL driver options while DF_SCRIPTING_DISABLE turns off all scripting.
 */
class ConnectionScriptingSettingTest extends TestCase
{
    /** @var Container|null */
    protected $previous;

    protected function setUp(): void
    {
        parent::setUp();

        $this->previous = Container::getInstance();
        $app = new Container();
        Container::setInstance($app);
        $app->instance('config', new Repository(['df' => ['scripting' => ['disable' => null]]]));
    }

    protected function tearDown(): void
    {
        Container::setInstance($this->previous);

        parent::tearDown();
    }

    protected function pgsqlConfig(array $connection, $class = PgSqlDbConfig::class)
    {
        $model = new $class();
        foreach ($connection as $field => $value) {
            $model->setAttribute($field, $value);
        }

        return $model;
    }

    protected function mysqlConfig(array $options)
    {
        $model = new class extends SqlDbConfig {
            public static function getDriverName()
            {
                return 'mysql';
            }
        };
        $model->setAttribute('host', 'db.example.com');
        $model->setAttribute('database', 'sales');
        $model->setAttribute('options', $options);

        return $model;
    }

    public function testPostgresValuesUnchangedWhenSettingIsNotAll()
    {
        foreach ([null, 'nodejs', 'off'] as $setting) {
            config(['df.scripting.disable' => $setting]);
            $model = $this->pgsqlConfig(['host' => '127.0.0.1 sslmode=disable', 'database' => "x' y='z"]);
            $this->assertTrue($model->validate($model->getAttributes()));
            $config = ['host' => '127.0.0.1 sslmode=disable', 'database' => "x' y='z"];
            PostgreSqlDb::adaptConfig($config);
            $this->assertSame('pgsql', $config['driver']);
        }
    }

    public function testPostgresValuesWithSeparatorsAreRefusedWhenAllScriptingIsDisabled()
    {
        config(['df.scripting.disable' => 'all']);

        $allowed = [
            'host'             => 'db.example.com',
            'port'             => 5432,
            'database'         => 'sales data',
            'sslmode'          => 'require',
            'charset'          => 'utf8',
            'application_name' => 'Reporting app',
        ];
        foreach ([PgSqlDbConfig::class, AlloyDbConfig::class] as $class) {
            $model = $this->pgsqlConfig($allowed, $class);
            $this->assertTrue($model->validate($model->getAttributes()), $class);
        }
        $model = $this->pgsqlConfig(['host' => '{db_host}', 'database' => '{db_name}', 'port' => '{db_port}']);
        $this->assertTrue($model->validate($model->getAttributes()), 'lookups are checked when the service connects');
        $config = $allowed;
        PostgreSqlDb::adaptConfig($config);

        $refused = [
            'host'             => '127.0.0.1 sslcert=/tmp/c.pem sslkey=/tmp/e.so:k',
            'port'             => '5432;sslmode=disable',
            'sslmode'          => "require\tsslrootcert=/tmp/x",
            'database'         => "sales' sslkey='/tmp/e.so:k",
            'charset'          => "utf8' x='y",
            'application_name' => 'app\\',
        ];
        foreach ($refused as $field => $value) {
            foreach ([PgSqlDbConfig::class, AlloyDbConfig::class] as $class) {
                $model = $this->pgsqlConfig(array_merge($allowed, [$field => $value]), $class);
                try {
                    $model->validate($model->getAttributes());
                    $this->fail("refused on save: $class $field");
                } catch (ServiceUnavailableException $ex) {
                    $this->assertStringStartsWith("A PostgreSQL connection value ($field) with", $ex->getMessage());
                    $this->assertSame(503, $ex->getStatusCode());
                }
            }

            $config = array_merge($allowed, [$field => $value]);
            try {
                PostgreSqlDb::adaptConfig($config);
                $this->fail("refused on connect: $field");
            } catch (ServiceUnavailableException $ex) {
                $this->assertStringStartsWith("A PostgreSQL connection value ($field) with", $ex->getMessage());
            }
        }
    }

    public function testMySqlLocalInfileOptionsAreRefusedWhenAllScriptingIsDisabled()
    {
        if (!extension_loaded('pdo_mysql')) {
            $this->markTestSkipped('pdo_mysql is not loaded');
        }
        $infile = constant(defined('Pdo\\Mysql::ATTR_LOCAL_INFILE') ? 'Pdo\\Mysql::ATTR_LOCAL_INFILE' : 'PDO::MYSQL_ATTR_LOCAL_INFILE');

        $model = $this->mysqlConfig(['PDO::MYSQL_ATTR_LOCAL_INFILE' => 'true']);
        $this->assertTrue($model->validate($model->getAttributes()), 'setting not set');

        config(['df.scripting.disable' => 'yes']);
        foreach ([[], ['PDO::MYSQL_ATTR_SSL_CA' => '/etc/ssl/certs/ca.pem'], ['PDO::MYSQL_ATTR_LOCAL_INFILE' => 'false'],
                     [$infile => 0], ['PDO::MYSQL_ATTR_INIT_COMMAND' => 'SET NAMES utf8']] as $options) {
            $model = $this->mysqlConfig($options);
            $this->assertTrue($model->validate($model->getAttributes()), json_encode($options));
            $config = ['driver' => 'mysql', 'options' => $options];
            SqlDb::adaptConfig($config);
        }

        $sslCa = constant(defined('Pdo\\Mysql::ATTR_SSL_CA') ? 'Pdo\\Mysql::ATTR_SSL_CA' : 'PDO::MYSQL_ATTR_SSL_CA');
        $config = ['driver' => 'mysql', 'options' => ['PDO::MYSQL_ATTR_SSL_CA' => '/etc/ssl/certs/ca.pem', 'PDO::ATTR_TIMEOUT' => 5]];
        SqlDb::adaptConfig($config);
        $this->assertSame('/etc/ssl/certs/ca.pem', $config['options'][$sslCa]);
        $this->assertSame(5, $config['options'][\PDO::ATTR_TIMEOUT]);

        // the same attribute number means something else for other drivers
        SqlDb::checkOptions('sqlsrv', [$infile => 30]);
        SqlDb::checkOptions('pgsql', [(string)$infile => 'true']);

        $refused = [
            [['PDO::MYSQL_ATTR_LOCAL_INFILE' => 'true'], 'PDO::MYSQL_ATTR_LOCAL_INFILE'],
            [['\\PDO::MYSQL_ATTR_LOCAL_INFILE' => '1'], 'PDO::MYSQL_ATTR_LOCAL_INFILE'],
            [[(string)$infile => 1], 'PDO::MYSQL_ATTR_LOCAL_INFILE'],
            [[$infile => true], 'PDO::MYSQL_ATTR_LOCAL_INFILE'],
        ];
        if (defined('Pdo\\Mysql::ATTR_LOCAL_INFILE_DIRECTORY')) {
            $refused[] = [['Pdo\\Mysql::ATTR_LOCAL_INFILE_DIRECTORY' => '/var/tmp'], 'PDO::MYSQL_ATTR_LOCAL_INFILE_DIRECTORY'];
            $refused[] = [['Pdo\\Mysql::ATTR_LOCAL_INFILE' => true], 'PDO::MYSQL_ATTR_LOCAL_INFILE'];
        }
        if (defined('PDO::MYSQL_ATTR_LOCAL_INFILE_DIRECTORY')) {
            $refused[] = [['PDO::MYSQL_ATTR_LOCAL_INFILE_DIRECTORY' => '/var/tmp'], 'PDO::MYSQL_ATTR_LOCAL_INFILE_DIRECTORY'];
        }
        foreach ($refused as [$options, $name]) {
            $message = "The driver option $name is not available while all scripting is disabled for this instance. " .
                'Remove it from the driver options.';
            $model = $this->mysqlConfig($options);
            try {
                $model->validate($model->getAttributes());
                $this->fail('refused on save: ' . json_encode($options));
            } catch (ServiceUnavailableException $ex) {
                $this->assertSame($message, $ex->getMessage());
            }
            foreach (['mysql', 'memsql'] as $driver) {
                $config = ['driver' => $driver, 'options' => $options];
                try {
                    SqlDb::adaptConfig($config);
                    $this->fail("refused on connect: $driver " . json_encode($options));
                } catch (ServiceUnavailableException $ex) {
                    $this->assertSame($message, $ex->getMessage());
                }
            }
        }
    }
}
