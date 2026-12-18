<?php

namespace DreamFactory\Core\SqlDb\Tests;

use DreamFactory\Core\Exceptions\ServiceUnavailableException;
use DreamFactory\Core\SqlDb\Models\SqliteDbConfig;
use DreamFactory\Core\SqlDb\Services\SqliteDb;
use Illuminate\Config\Repository;
use Illuminate\Container\Container;
use PHPUnit\Framework\TestCase;

/**
 * SQLite service settings while DF_SCRIPTING_DISABLE turns off all scripting.
 */
class SqliteScriptingSettingTest extends TestCase
{
    /** @var Container|null */
    protected $previous;

    /** @var string */
    protected $storage;

    protected function setUp(): void
    {
        parent::setUp();

        $this->previous = Container::getInstance();
        $app = new Container();
        Container::setInstance($app);
        $this->storage = sys_get_temp_dir() . '/df-sqlite-setting-' . bin2hex(random_bytes(4));
        mkdir($this->storage);
        $app->instance('config', new Repository([
            'df' => ['scripting' => ['disable' => null], 'db' => ['sqlite_storage' => $this->storage . '/']],
        ]));
    }

    protected function tearDown(): void
    {
        @rmdir($this->storage);
        Container::setInstance($this->previous);

        parent::tearDown();
    }

    protected function config($database, $statements = [])
    {
        $model = new SqliteDbConfig();
        $model->setAttribute('database', $database);
        $model->setAttribute('statements', $statements);

        return $model;
    }

    public function testSavedConfigurationUnchangedWhenSettingIsNotAll()
    {
        foreach ([null, 'php', 'false'] as $setting) {
            config(['df.scripting.disable' => $setting]);
            $model = $this->config('/var/tmp/other.sqlite', ["ATTACH DATABASE 'x.sqlite' AS x", 'VACUUM INTO "/tmp/copy.sqlite"']);
            $this->assertTrue($model->validate($model->getAttributes()));
        }
    }

    public function testDatabaseOutsideStorageIsRefusedWhenAllScriptingIsDisabled()
    {
        config(['df.scripting.disable' => 'all']);

        foreach (['name.sqlite', $this->storage . '/name.sqlite', '{db_lookup}', ':memory:'] as $database) {
            $model = $this->config($database, ['PRAGMA journal_mode=WAL']);
            $this->assertTrue($model->validate($model->getAttributes()), $database);
        }

        foreach (['/var/tmp/other.sqlite', $this->storage . '/../other.sqlite', 'folder/name.sqlite'] as $database) {
            $model = $this->config($database);
            try {
                $model->validate($model->getAttributes());
                $this->fail("refused: $database");
            } catch (ServiceUnavailableException $ex) {
                $this->assertStringStartsWith('A SQLite database outside the SQLite storage folder is not available',
                    $ex->getMessage());
            }
        }
    }

    public function testStatementsThatAttachOrCopyDatabaseFilesAreRefusedWhenAllScriptingIsDisabled()
    {
        config(['df.scripting.disable' => 'TRUE']);

        SqliteDb::checkStatements(null);
        SqliteDb::checkStatements(['PRAGMA journal_mode=WAL', 'VACUUM', 'CREATE TEMP VIEW v AS SELECT 1']);

        foreach (["ATTACH DATABASE '/tmp/other.sqlite' AS other", "attach 'x.sqlite' as x", 'VACUUM INTO "/tmp/copy.sqlite"',
                     "vacuum main\ninto '/tmp/copy.sqlite'"] as $statement) {
            try {
                SqliteDb::checkStatements(['PRAGMA journal_mode=WAL', $statement]);
                $this->fail("refused: $statement");
            } catch (ServiceUnavailableException $ex) {
                $this->assertStringStartsWith('A SQLite statement that attaches or copies a database file', $ex->getMessage());
            }

            $model = $this->config('name.sqlite', $statement);
            try {
                $model->validate($model->getAttributes());
                $this->fail("refused on save: $statement");
            } catch (ServiceUnavailableException $ex) {
                $this->assertSame(503, $ex->getStatusCode());
            }
        }
    }
}
