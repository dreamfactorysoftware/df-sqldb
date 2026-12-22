<?php

namespace DreamFactory\Core\SqlDb\Tests;

use DreamFactory\Core\Database\Schema\TableSchema;
use DreamFactory\Core\Enums\ApiOptions;
use DreamFactory\Core\Enums\Verbs;
use DreamFactory\Core\Exceptions\BadRequestException;
use DreamFactory\Core\Exceptions\BatchException;
use DreamFactory\Core\SqlDb\Resources\Table;
use Illuminate\Config\Repository;
use Illuminate\Container\Container;
use Illuminate\Database\SQLiteConnection;
use Illuminate\Support\Arr;
use Illuminate\Support\Facades\Facade;
use PHPUnit\Framework\TestCase;
use ReflectionClass;
use ReflectionProperty;

/**
 * Request options of record requests: the filter, order and group options are
 * strings, and id fields (id_field) name fields of the table's records.
 *
 * Drives the Table record methods against an in-memory SQLite database through a
 * small stand-in for the service. The "keys" table has its primary key column
 * "code" exposed under the alias "kcode", as an administrator can set in the
 * schema; "notes" has a plain integer primary key.
 */
class RecordRequestOptionsTest extends TestCase
{
    /** All fields, with a limit below the record limit (so no total count is run). */
    private const ALL = [ApiOptions::FIELDS => '*', ApiOptions::LIMIT => 100];

    /** @var SQLiteConnection */
    private $connection;

    private $previousContainer;

    private $previousFacadeApplication;

    protected function setUp(): void
    {
        parent::setUp();
        $this->previousContainer = Container::getInstance();
        $this->previousFacadeApplication = Facade::getFacadeApplication();
        $this->connection = new SQLiteConnection(new \PDO('sqlite::memory:'));
        $this->connection->statement('create table notes (id integer primary key, status text)');
        $this->connection->table('notes')->insert([
            ['id' => 1, 'status' => 'open'],
            ['id' => 2, 'status' => 'open'],
            ['id' => 3, 'status' => 'open'],
        ]);
        $this->connection->statement('create table keys (code text primary key, label text)');
        $this->connection->table('keys')->insert([
            ['code' => 'k1', 'label' => 'one'],
            ['code' => 'k2', 'label' => 'two'],
        ]);
    }

    protected function tearDown(): void
    {
        Facade::clearResolvedInstances();
        Facade::setFacadeApplication($this->previousFacadeApplication);
        Container::setInstance($this->previousContainer);

        parent::tearDown();
    }

    /** Sign a user in through a small in-memory session store behind the Session facade, for lookups. */
    private function signIn(array $user): void
    {
        $session = new class {
            public array $data = [];

            public function get($key, $default = null)
            {
                return Arr::get($this->data, $key, $default);
            }

            public function has($key)
            {
                return Arr::has($this->data, $key);
            }
        };
        $session->data = ['user' => $user];
        $app = new Container();
        $app->instance('session', $session);
        $app->instance('config', new Repository([]));
        Container::setInstance($app);
        Facade::clearResolvedInstances();
        Facade::setFacadeApplication($app);
        if (!class_exists('Session', false)) {
            class_alias(\Illuminate\Support\Facades\Session::class, 'Session');
        }
    }

    private function schemas(): array
    {
        return [
            'notes' => new TableSchema([
                'name'       => 'notes',
                'primaryKey' => ['id'],
                'field'      => [
                    ['name' => 'id', 'type' => 'integer', 'is_primary_key' => true, 'quotedName' => '"id"'],
                    ['name' => 'status', 'type' => 'string', 'allow_null' => true, 'quotedName' => '"status"'],
                ],
            ]),
            'keys'  => new TableSchema([
                'name'       => 'keys',
                'primaryKey' => ['code'],
                'field'      => [
                    [
                        'name'           => 'code',
                        'alias'          => 'kcode',
                        'type'           => 'string',
                        'is_primary_key' => true,
                        'quotedName'     => '"code"',
                        'quotedAlias'    => '"kcode"',
                    ],
                    ['name' => 'label', 'type' => 'string', 'allow_null' => true, 'quotedName' => '"label"'],
                ],
            ]),
        ];
    }

    private function table(string $action = Verbs::GET, bool $upsert = false): Table
    {
        $table = (new ReflectionClass(TestTable::class))->newInstanceWithoutConstructor();

        $schema = new class {
            public function typecastToNative($value, $info)
            {
                return $value;
            }

            public function typecastToClient($value, $info)
            {
                return $value;
            }
        };
        $parent = new class($schema, $this->connection, $this->schemas(), $upsert) {
            public function __construct(private $schema, private $connection, private $tables, private $upsert)
            {
            }

            public function getSchema()
            {
                return $this->schema;
            }

            public function getConnection()
            {
                return $this->connection;
            }

            public function getTableSchema($name)
            {
                return $this->tables[$name] ?? null;
            }

            public function upsertAllowed()
            {
                return $this->upsert;
            }
        };
        (new ReflectionProperty(Table::class, 'parent'))->setValue($table, $parent);
        (new ReflectionProperty(Table::class, 'action'))->setValue($table, $action);

        return $table;
    }

    private function column(string $table, string $column): array
    {
        return $this->connection->table($table)->orderBy($column)->pluck($column)->all();
    }

    private function assertBadRequest(string $message, callable $request): void
    {
        try {
            $request();
            $this->fail("Expected a bad request: $message");
        } catch (BadRequestException $ex) {
            $this->assertSame($message, $ex->getMessage());
        }
    }

    public function testFilterMustBeAString(): void
    {
        $message = "The filter must be a string, e.g. name = 'x'.";
        foreach ([['id = 1'], ['id' => 1], 1, true] as $filter) {
            $label = json_encode($filter);
            $this->assertBadRequest($message, fn () => $this->table(Verbs::PATCH)
                ->updateRecordsByFilter('notes', ['status' => 'closed'], $filter));
            $this->assertBadRequest($message, fn () => $this->table(Verbs::DELETE)
                ->deleteRecordsByFilter('notes', $filter));
            $this->assertBadRequest($message, fn () => $this->table()
                ->retrieveRecordsByFilter('notes', $filter, [], self::ALL));
            $this->assertSame(['open', 'open', 'open'], $this->column('notes', 'status'), $label);
            $this->assertSame([1, 2, 3], array_map('intval', $this->column('notes', 'id')), $label);
        }
    }

    public function testFilterStringsAndEmptyFilters(): void
    {
        $this->table(Verbs::PATCH)->updateRecordsByFilter('notes', ['status' => 'closed'], 'id = 2', [], self::ALL);
        $this->assertSame(['open', 'closed', 'open'], $this->connection->table('notes')->orderBy('id')->pluck('status')->all());

        foreach ([null, '', []] as $none) {
            $result = $this->table()->retrieveRecordsByFilter('notes', $none, [], self::ALL);
            $this->assertCount(3, $result, json_encode($none));
        }
    }

    /** Updates and deletes by filter need a filter that selects records, also after its lookups are resolved. */
    public function testUpdatesAndDeletesNeedAFilterCondition(): void
    {
        $message = "The filter must contain a condition, e.g. name = 'x'.";
        $this->signIn(['first_name' => '', 'last_name' => '0', 'is_sys_admin' => false]);
        $filters = [' ', "\t", "\n", "\x0B", "\0", '{user.first_name}', '{user.last_name}', '{user.is_sys_admin}'];
        foreach ($filters as $filter) {
            $label = json_encode($filter);
            $this->assertBadRequest($message, fn () => $this->table(Verbs::PATCH)
                ->updateRecordsByFilter('notes', ['status' => 'closed'], $filter, [], self::ALL));
            $this->assertBadRequest($message, fn () => $this->table(Verbs::PUT)
                ->updateRecordsByFilter('notes', ['status' => 'closed'], $filter, [], self::ALL));
            $this->assertBadRequest($message, fn () => $this->table(Verbs::DELETE)
                ->deleteRecordsByFilter('notes', $filter, [], self::ALL));
            $this->assertSame(['open', 'open', 'open'], $this->column('notes', 'status'), $label);
            $this->assertSame([1, 2, 3], array_map('intval', $this->column('notes', 'id')), $label);

            // a read with such a filter returns the records as a read without a filter does
            $this->assertCount(3, $this->table()->retrieveRecordsByFilter('notes', $filter, [], self::ALL), $label);
        }

        // a lookup within a condition
        $this->signIn(['first_name' => 'open']);
        $this->table(Verbs::PATCH)->updateRecordsByFilter(
            'notes', ['status' => 'closed'], "(id = 2) AND (status = '{user.first_name}')", [], self::ALL
        );
        $this->assertSame(['open', 'closed', 'open'], $this->connection->table('notes')->orderBy('id')->pluck('status')->all());
        $this->table(Verbs::DELETE)->deleteRecordsByFilter('notes', "status != '{user.first_name}'", [], self::ALL);
        $this->assertSame([1, 3], array_map('intval', $this->column('notes', 'id')));
    }

    public function testOrderAndGroupMustBeStrings(): void
    {
        $this->assertBadRequest('The order must be a string, e.g. name desc.', fn () => $this->table()
            ->retrieveRecordsByFilter('notes', null, [], [ApiOptions::ORDER => ['id']] + self::ALL));
        $this->assertBadRequest('The group must be a string, e.g. name.', fn () => $this->table()
            ->retrieveRecordsByFilter('notes', null, [], [ApiOptions::FIELDS => 'status', ApiOptions::GROUP => ['status']] + self::ALL));

        $result = $this->table()->retrieveRecordsByFilter('notes', null, [], [ApiOptions::FIELDS => 'id', ApiOptions::ORDER => 'id desc'] + self::ALL);
        $this->assertSame([3, 2, 1], array_map('intval', array_column($result, 'id')));
        $result = $this->table()->retrieveRecordsByFilter('notes', null, [], [ApiOptions::FIELDS => 'status', ApiOptions::GROUP => 'status'] + self::ALL);
        $this->assertSame([['status' => 'open']], $result);
    }

    /** The fields, order and group options are checked before any record changes. */
    public function testOptionsAreCheckedBeforeRecordsChange(): void
    {
        $options = [
            'The order must be a string, e.g. name desc.'               => [ApiOptions::ORDER => ['id']],
            'The group must be a string, e.g. name.'                    => [ApiOptions::GROUP => ['status']],
            'The fields must be a list of field names, e.g. id,name.'  => [ApiOptions::FIELDS => [['id']]],
        ];
        foreach ($options as $message => $extras) {
            $extras[ApiOptions::LIMIT] = 100;
            $this->assertBadRequest($message, fn () => $this->table(Verbs::PATCH)
                ->updateRecordsByFilter('notes', ['status' => 'closed'], 'id = 1', [], $extras));
            $this->assertBadRequest($message, fn () => $this->table(Verbs::DELETE)
                ->deleteRecordsByFilter('notes', 'id = 1', [], $extras));
            $this->assertBadRequest($message, fn () => $this->table(Verbs::PATCH)
                ->patchRecordById('notes', ['status' => 'closed'], 1, $extras));
            try {
                $this->table(Verbs::PATCH)->patchRecordsByIds('notes', ['status' => 'closed'], '1,2', $extras);
                $this->fail("Expected a batch error: $message");
            } catch (BatchException $ex) {
                $this->assertInstanceOf(BadRequestException::class, $ex->pickResponse(0));
                $this->assertSame($message, $ex->pickResponse(0)->getMessage());
            }
            $this->assertBadRequest($message, fn () => $this->table(Verbs::DELETE)
                ->deleteRecordById('notes', 1, $extras));
            $this->assertBadRequest($message, fn () => $this->table(Verbs::POST)
                ->createRecord('notes', ['id' => 9, 'status' => 'new'], $extras));
            $this->assertBadRequest($message, fn () => $this->table()
                ->retrieveRecordsByFilter('notes', null, [], $extras));
            $this->assertSame(['open', 'open', 'open'], $this->column('notes', 'status'), $message);
            $this->assertSame([1, 2, 3], array_map('intval', $this->column('notes', 'id')), $message);
        }

        // the id fields stand in for missing fields
        $this->assertBadRequest('Invalid id field.', fn () => $this->table()
            ->retrieveRecordsByFilter('notes', null, [], [ApiOptions::ID_FIELD => [['id']], ApiOptions::LIMIT => 100]));

        // fields as a string or as an array of names
        foreach (['id,status', ['id', 'status']] as $fields) {
            $result = $this->table()->retrieveRecordsByFilter('notes', 'id = 2', [], [ApiOptions::FIELDS => $fields, ApiOptions::LIMIT => 100]);
            $this->assertSame([['id' => 2, 'status' => 'open']], $this->intIds($result));
        }
    }

    public function testIdFieldsMustBeFieldsOfTheTable(): void
    {
        foreach (['nosuch', 'nosuch,id', 'id as z', 'status->x'] as $idField) {
            $first = explode(',', $idField)[0];
            $this->assertBadRequest("Invalid id field '$first'.", fn () => $this->table()
                ->retrieveRecordsByIds('notes', '1', [ApiOptions::ID_FIELD => $idField]));
            $this->assertBadRequest("Invalid id field '$first'.", fn () => $this->table(Verbs::PATCH)
                ->updateRecordsByFilter('notes', ['status' => 'closed'], 'id = 1', [], [ApiOptions::ID_FIELD => $idField]));
        }
        $this->assertBadRequest('Invalid id field.', fn () => $this->table()
            ->retrieveRecordsByIds('notes', '1', [ApiOptions::ID_FIELD => [['id']]]));
        $this->assertSame(['open', 'open', 'open'], $this->column('notes', 'status'));

        $this->assertBadRequest('Invalid id field.', fn () => $this->table()
            ->retrieveRecordsByIds('notes', '1', [ApiOptions::ID_FIELD => true]));

        // known fields, in any letter case, with empty entries left out
        $result = $this->table()->retrieveRecordsByIds('notes', '2', [ApiOptions::ID_FIELD => 'ID,', ApiOptions::FIELDS => '*']);
        $this->assertSame([['id' => 2, 'status' => 'open']], $this->intIds($result));
        $result = $this->table()->retrieveRecordsByIds('notes', '2', [ApiOptions::ID_FIELD => [null, 'id'], ApiOptions::FIELDS => '*']);
        $this->assertSame([['id' => 2, 'status' => 'open']], $this->intIds($result));

        // with no names left, the primary key is used, as without id_field
        foreach ([',', ' , ', [null, '']] as $idField) {
            $result = $this->table()->retrieveRecordsByIds('notes', '3', [ApiOptions::ID_FIELD => $idField, ApiOptions::FIELDS => '*']);
            $this->assertSame([['id' => 3, 'status' => 'open']], $this->intIds($result), json_encode($idField));
        }
        $this->assertSame(['id' => 1], $this->table(Verbs::PATCH)
            ->patchRecordById('notes', ['status' => 'closed'], 1, [ApiOptions::ID_FIELD => ',']));
        $this->assertSame(['closed', 'open', 'open'], $this->connection->table('notes')->orderBy('id')->pluck('status')->all());

        // the id is keyed by the field name as the records give it
        $this->assertSame(['id' => 2], $this->table(Verbs::PATCH)
            ->patchRecordById('notes', ['status' => 'closed'], 2, [ApiOptions::ID_FIELD => 'ID']));
        $this->assertSame(['id' => 3], $this->table(Verbs::DELETE)
            ->deleteRecordById('notes', 3, [ApiOptions::ID_FIELD => 'Id']));
        $this->assertSame(['closed', 'closed'], $this->connection->table('notes')->orderBy('id')->pluck('status')->all());
    }

    /** Records are found by the aliased primary key; the query uses the column name. */
    public function testAliasedPrimaryKey(): void
    {
        $this->assertSame(
            ['kcode' => 'k1', 'label' => 'one'],
            $this->table()->retrieveRecordById('keys', 'k1', [ApiOptions::FIELDS => '*'])
        );
        $this->assertSame(
            ['kcode' => 'k2', 'label' => 'two'],
            $this->table()->retrieveRecordById('keys', 'k2', [ApiOptions::FIELDS => '*', ApiOptions::ID_FIELD => 'kcode'])
        );
        $this->assertSame(
            [['kcode' => 'k1', 'label' => 'one'], ['kcode' => 'k2', 'label' => 'two']],
            $this->table()->retrieveRecordsByIds('keys', 'k1,k2', [ApiOptions::FIELDS => '*'])
        );

        $this->assertSame(['kcode' => 'k1'], $this->table(Verbs::PATCH)->patchRecordById('keys', ['label' => 'first'], 'k1'));
        $this->assertSame(['first', 'two'], $this->column('keys', 'label'));

        // with upsert allowed, a missing record is inserted under the column name
        $this->table(Verbs::PATCH, true)->patchRecordById('keys', ['label' => 'nine'], 'k9');
        $this->assertSame(['k1', 'k2', 'k9'], $this->column('keys', 'code'));

        $this->assertSame(['kcode' => 'k2'], $this->table(Verbs::DELETE)->deleteRecordById('keys', 'k2'));
        $this->assertSame(['k1', 'k9'], $this->column('keys', 'code'));

        // the column name is not a field name of the records
        $this->assertBadRequest("Invalid id field 'code'.", fn () => $this->table()
            ->retrieveRecordsByIds('keys', 'k1', [ApiOptions::ID_FIELD => 'code']));
    }

    private function intIds(array $records): array
    {
        return array_map(function ($record) {
            $record['id'] = (int)$record['id'];

            return $record;
        }, $records);
    }
}

/** Table with the service's record limit fixed, for use without a service. */
class TestTable extends Table
{
    protected function getMaxRecordsReturnedLimit()
    {
        return 1000;
    }
}
