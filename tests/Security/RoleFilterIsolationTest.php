<?php

namespace DreamFactory\Core\SqlDb\Tests\Security;

use DreamFactory\Core\Database\Schema\ColumnSchema;
use DreamFactory\Core\Exceptions\BadRequestException;
use DreamFactory\Core\SqlDb\Resources\Table;
use Illuminate\Config\Repository;
use Illuminate\Container\Container;
use Illuminate\Database\SQLiteConnection;
use Illuminate\Support\Arr;
use Illuminate\Support\Facades\Facade;
use PHPUnit\Framework\TestCase;
use ReflectionClass;
use ReflectionMethod;
use ReflectionProperty;

/**
 * role (server-side) row-level-security filter must stay isolated from
 * the client-supplied filter.
 *
 * The old code merged the two filters by TEXT concatenation,
 *   (<client>) AND (<server>),
 * then parsed the combined string. A client filter with an unbalanced paren
 * ("id > 0) OR (id > 0") rewrote the structure so the OR floated above the role
 * filter and leaked every row. A string-valued role filter ("category = 'shelter'")
 * also depended on that single re-parse for its quoting.
 *
 * The fix parses each filter separately and applies each as its own builder
 * where-group, and rejects any group whose emitted SQL has unbalanced parentheses. These tests
 * drive convertFilterToNative() directly against an in-memory SQLite query
 * builder (no live stack, no DreamFactory app boot) and inspect the compiled SQL.
 *
 * Role filters that use lookups ({user.display_name}, {user.id}, ...) read the
 * session through a small in-memory session store bound to the Session facade
 * (see setUp()), and run against a SQLite "docs" table: rows 1 and 2 belong to
 * Jane Doe, row 3 to Other User and row 4 to Third User.
 */
class RoleFilterIsolationTest extends TestCase
{
    /** @var object in-memory session store behind the Session facade */
    private $session;

    /** @var SQLiteConnection */
    private $docs;

    private $previousContainer;

    private $previousFacadeApplication;

    protected function setUp(): void
    {
        parent::setUp();

        $this->previousContainer = Container::getInstance();
        $this->previousFacadeApplication = Facade::getFacadeApplication();

        $this->session = new class {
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
        $app = new Container();
        $app->instance('session', $this->session);
        $app->instance('config', new Repository(['df' => ['lookup' => ['allowed_modifiers' => ['strtolower']]]]));
        Container::setInstance($app);
        Facade::clearResolvedInstances();
        Facade::setFacadeApplication($app);
        if (!class_exists('Session', false)) {
            class_alias(\Illuminate\Support\Facades\Session::class, 'Session');
        }

        $this->docs = new SQLiteConnection(new \PDO('sqlite::memory:'));
        $this->docs->statement('create table docs (id integer primary key, owner text, body text)');
        $this->docs->table('docs')->insert([
            ['id' => 1, 'owner' => 'Jane Doe', 'body' => 'a'],
            ['id' => 2, 'owner' => 'Jane Doe', 'body' => 'b'],
            ['id' => 3, 'owner' => 'Other User', 'body' => 'c'],
            ['id' => 4, 'owner' => 'Third User', 'body' => 'd'],
        ]);
    }

    protected function tearDown(): void
    {
        Facade::clearResolvedInstances();
        Facade::setFacadeApplication($this->previousFacadeApplication);
        Container::setInstance($this->previousContainer);

        parent::tearDown();
    }

    /** Build a Table instance without running its constructor, with a stub parent. */
    private function table(string $driver = 'sqlite', string $class = Table::class): Table
    {
        $table = (new ReflectionClass($class))->newInstanceWithoutConstructor();

        // parseFilterValue() calls $this->parent->getSchema()->typecastToNative();
        // stub it to return the value unchanged so values flow through unchanged.
        $schema = new class {
            public function typecastToNative($value, $info)
            {
                return $value;
            }
        };
        $parent = new class($schema, $driver) {
            private $schema;
            private $driver;
            public function __construct($schema, $driver)
            {
                $this->schema = $schema;
                $this->driver = $driver;
            }
            public function getSchema()
            {
                return $this->schema;
            }
            // stands in for the connection too, which reports the database driver
            public function getConnection()
            {
                return $this;
            }
            public function getDriverName()
            {
                return $this->driver;
            }
        };

        $prop = new ReflectionProperty(Table::class, 'parent');
        $prop->setAccessible(true);
        $prop->setValue($table, $parent);

        return $table;
    }

    /** @return ColumnSchema[] keyed by lowercase field name, as the parser expects. */
    private function fields(): array
    {
        $fields = [];
        foreach (['id', 'category'] as $name) {
            $col = new ColumnSchema(['name' => $name]);
            $col->quotedName = '"' . $name . '"';
            $fields[$name] = $col;
        }

        return $fields;
    }

    /** A real query builder with no server: SQLite in memory, never executed. */
    private function builder()
    {
        $conn = new SQLiteConnection(new \PDO('sqlite::memory:'));

        return $conn->table('products');
    }

    private function convert($builder, $clientFilter, array $ssFilters): void
    {
        $method = new ReflectionMethod(Table::class, 'convertFilterToNative');
        $method->setAccessible(true);
        $method->invoke($this->table(), $builder, $clientFilter, [], $ssFilters, $this->fields());
    }

    /** Role limits to id = 1. */
    private function roleFilter(): array
    {
        return ['filters' => [['name' => 'id', 'operator' => '=', 'value' => 1]]];
    }

    /**
     * The proven breakout payload must be rejected, not merged. Under the old code
     * it produced "(id > 0) OR (id > 0) AND (id = 1)" and leaked every row.
     */
    public function testUnbalancedClientFilterIsRejected(): void
    {
        $this->expectException(BadRequestException::class);
        $this->convert($this->builder(), 'id > 0) OR (id > 0', $this->roleFilter());
    }

    /**
     * A balanced client OR filter must stay trapped inside its own group so the
     * role filter still AND-constrains every row. The OR group is parenthesized
     * and AND-ed with the role group: it cannot float above it.
     */
    public function testBalancedClientOrCannotEscapeRoleFilter(): void
    {
        $builder = $this->builder();
        $this->convert($builder, '(id > 0) OR (id > 0)', $this->roleFilter());

        $sql = strtolower($builder->toSql());

        // Each filter is its own parenthesized group, joined by AND.
        $this->assertStringContainsString(
            '(("id" > ?) or ("id" > ?)) and (("id" = ?))',
            $sql,
            "Role filter must AND-constrain the client OR group; got: $sql"
        );
        // The role predicate is never OR-ed at the top level.
        $this->assertStringNotContainsString('? or ("id" = ?)', $sql);

        $this->assertSame(['0', '0', '1'], array_map('strval', $builder->getBindings()));
    }

    /**
     * A plain legitimate client filter still works and is grouped with the role.
     */
    public function testLegitimateClientFilterStillWorks(): void
    {
        $builder = $this->builder();
        $this->convert($builder, 'id > 2', $this->roleFilter());

        $sql = strtolower($builder->toSql());
        $this->assertStringContainsString('("id" > ?) and (("id" = ?))', $sql);
        $this->assertSame(['2', '1'], array_map('strval', $builder->getBindings()));
    }

    /**
     * A string-valued role filter keeps correct quoting: the value is bound as a
     * parameter ("category" = ?), not inlined as a bare word ("category = shelter"),
     * which previously 500'd whenever a client filter was present.
     */
    public function testStringRoleFilterKeepsQuotingViaBinding(): void
    {
        $builder = $this->builder();
        $ss = ['filters' => [['name' => 'category', 'operator' => '=', 'value' => "'shelter'"]]];

        // No client filter: role filter applied alone.
        $this->convert($builder, '', $ss);

        $sql = $builder->toSql();
        $this->assertStringContainsString('"category" = ?', $sql, "value must be a bound parameter: $sql");
        $this->assertStringNotContainsString('shelter', $sql, 'value must not be inlined into SQL text');
        $this->assertSame(['shelter'], $builder->getBindings(), 'bound value keeps its string content');
    }

    /**
     * The same string role filter still binds correctly when a client filter is
     * present (the condition the report flagged).
     */
    public function testStringRoleFilterKeepsQuotingWithClientFilter(): void
    {
        $builder = $this->builder();
        $ss = ['filters' => [['name' => 'category', 'operator' => '=', 'value' => "'shelter'"]]];

        $this->convert($builder, 'id > 0', $ss);

        $sql = $builder->toSql();
        $this->assertStringContainsString('"category" = ?', $sql);
        $this->assertStringNotContainsString('shelter', $sql);
        $this->assertSame(['0', 'shelter'], array_map('strval', $builder->getBindings()));
    }

    /** Direct coverage of the structural guard. */
    public function testParenthesesBalanceGuard(): void
    {
        $method = new ReflectionMethod(Table::class, 'parenthesesAreBalanced');
        $method->setAccessible(true);
        $check = fn($s) => $method->invoke(null, $s);

        // Breakout attempts: a prefix closes a group it never opened, or parens dangle.
        $this->assertFalse($check('id > 0) OR (id > 0'));
        $this->assertFalse($check('(id > 0'));
        $this->assertFalse($check('id > 0)'));
        $this->assertFalse($check(') OR ('));

        // Balanced fragments, as the parser emits them.
        $this->assertTrue($check('"id" = ?'));
        $this->assertTrue($check('("id" > ?) OR ("id" = ?)'));
        $this->assertTrue($check('"id" IN (?,?,?)'));
        $this->assertTrue($check('"created" > (NOW())'));
    }

    /**
     * Quotes must not hide a breakout. The parser splits on ") OR (" inside
     * quotes too, so these inputs emit an unbalanced fragment. They leaked every
     * row when the guard scanned the input and skipped quoted text.
     */
    public function testQuoteHiddenBreakoutIsRejected(): void
    {
        foreach ([
            "category = ') OR (id > 0) OR (category = '",
            'category = "a) OR (id > 0) OR (category = b"',
            "category like ') OR (id > 0) OR (category like '",
        ] as $payload) {
            try {
                $this->convert($this->builder(), $payload, $this->roleFilter());
                $this->fail("Breakout payload was accepted: $payload");
            } catch (BadRequestException $e) {
                $this->assertStringContainsString('Unbalanced parentheses', $e->getMessage());
            }
        }
    }

    /**
     * Values with a lone apostrophe or with parentheses inside quotes are
     * ordinary filters and must still work.
     */
    public function testApostropheAndQuotedParenValuesStillWork(): void
    {
        foreach (["category = O'Brien" => "O'Brien", "category = 'x(y)'" => 'x(y)', "category = 'x)'" => 'x)'] as $filter => $bound) {
            $builder = $this->builder();
            $this->convert($builder, $filter, $this->roleFilter());
            $this->assertSame([$bound, '1'], array_map('strval', $builder->getBindings()), $filter);
            $this->assertStringContainsString('("category" = ?) and (("id" = ?))', strtolower($builder->toSql()), $filter);
        }
    }

    // ---------------------------------------------------------------------
    // Lookups in role filter values
    // ---------------------------------------------------------------------

    /** @return ColumnSchema[] */
    private function docFields(): array
    {
        $fields = [];
        foreach (['id', 'owner', 'body'] as $name) {
            $col = new ColumnSchema(['name' => $name]);
            $col->quotedName = '"' . $name . '"';
            $fields[$name] = $col;
        }

        return $fields;
    }

    private function signIn(array $user, array $lookups = []): void
    {
        $this->session->data = ['user' => $user, 'lookup' => $lookups];
    }

    private function ownerFilter($value, string $operator = '='): array
    {
        return ['filters' => [['name' => 'owner', 'operator' => $operator, 'value' => $value]], 'filter_op' => 'AND'];
    }

    /** Apply a client filter and a role filter to a query on docs, as a request by filter does. */
    private function docsQuery(
        string $clientFilter,
        array $ssFilters,
        array $params = [],
        string $driver = 'sqlite',
        string $class = Table::class
    ) {
        $builder = $this->docs->table('docs');
        $method = new ReflectionMethod(Table::class, 'convertFilterToNative');
        $method->invoke($this->table($driver, $class), $builder, $clientFilter, $params, $ssFilters, $this->docFields());

        return $builder;
    }

    private function docIds($builder): array
    {
        return array_map('intval', $builder->orderBy('id')->pluck('id')->all());
    }

    /**
     * A profile value used in a role filter is compared as one value, as resolved.
     */
    public function testProfileValueIsComparedAsOneValue(): void
    {
        $cases = [
            ['display_name', '{user.display_name}', 'Jane Doe) OR (id > 0'],
            ['display_name', "'{user.display_name}'", "Jane Doe') OR (id > '0"],
            ['name', '{user.name}', 'Jane Doe) AND (id > 0) OR (id > 0'],
            ['first_name', '{user.first_name}', 'Jane) OR (id > 0'],
            ['last_name', '{user.last_name}', 'Doe) OR (body != x'],
            ['username', '{user.username}', 'jane)OR(id>0'],
            ['email', '{user.email}', '"x) OR (body != "@example.com'],
        ];
        foreach ($cases as [$field, $template, $profileValue]) {
            $this->signIn([$field => $profileValue]);
            $builder = $this->docsQuery('', $this->ownerFilter($template));

            $this->assertSame('select * from "docs" where (("owner" = ?))', $builder->toSql(), $template);
            $this->assertSame([$profileValue], $builder->getBindings(), $template);
            $this->assertSame([], $this->docIds($builder), $template);
        }
    }

    /** The usual case: the role filter selects the signed-in user's own rows. */
    public function testProfileValueSelectsOwnRows(): void
    {
        $this->signIn(['display_name' => 'Jane Doe']);
        foreach (['{user.display_name}', "'{user.display_name}'", '"{user.display_name}"'] as $template) {
            $builder = $this->docsQuery('', $this->ownerFilter($template));
            $this->assertSame(['Jane Doe'], $builder->getBindings(), $template);
            $this->assertSame([1, 2], $this->docIds($builder), $template);
        }

        // with a client filter, each is its own group
        $builder = $this->docsQuery("body = 'b'", $this->ownerFilter('{user.display_name}'));
        $this->assertSame('select * from "docs" where ("body" = ?) and (("owner" = ?))', $builder->toSql());
        $this->assertSame([2], $this->docIds($builder));
    }

    /** The request's params fill in only the client filter. */
    public function testRequestParamsApplyOnlyToClientFilter(): void
    {
        $params = [':p' => 'Other User'];

        // a profile value that names a param is compared as typed
        $this->signIn(['display_name' => ':p']);
        $builder = $this->docsQuery('', $this->ownerFilter('{user.display_name}'), $params);
        $this->assertSame([':p'], $builder->getBindings());
        $this->assertSame([], $this->docIds($builder));

        // so is a role filter value written as ":p"
        $builder = $this->docsQuery('', $this->ownerFilter(':p'), $params);
        $this->assertSame([':p'], $builder->getBindings());
        $this->assertSame([], $this->docIds($builder));

        // the client filter still uses them
        $this->signIn(['display_name' => 'Jane Doe']);
        $builder = $this->docsQuery('owner = :p', $this->ownerFilter('{user.display_name}'), $params);
        $this->assertSame(['Other User', 'Jane Doe'], $builder->getBindings());
        $this->assertSame([], $this->docIds($builder));
        $builder = $this->docsQuery('owner = :p', [], $params);
        $this->assertSame([3], $this->docIds($builder));
    }

    public function testUserIdLookup(): void
    {
        $this->signIn(['id' => 2]);
        $ss = ['filters' => [['name' => 'id', 'operator' => '=', 'value' => '{user.id}']]];
        $builder = $this->docsQuery('', $ss);

        $this->assertSame('select * from "docs" where (("id" = ?))', $builder->toSql());
        $this->assertSame(['2'], $builder->getBindings());
        $this->assertSame([2], $this->docIds($builder));
    }

    /** CONTAINS, STARTS WITH and ENDS WITH add their wildcards to the resolved value. */
    public function testOperatorsThatAddWildcards(): void
    {
        $this->signIn(['first_name' => 'Jane', 'last_name' => 'Doe', 'name' => 'e D']);
        foreach ([
            ['STARTS WITH', '{user.first_name}', 'Jane%'],
            ['ENDS WITH', '{user.last_name}', '%Doe'],
            ['contains', '{user.name}', '%e D%'],
        ] as [$operator, $template, $bound]) {
            $builder = $this->docsQuery('', $this->ownerFilter($template, $operator));
            $this->assertSame('select * from "docs" where (("owner" LIKE ?))', $builder->toSql(), $operator);
            $this->assertSame([$bound], $builder->getBindings(), $operator);
            $this->assertSame([1, 2], $this->docIds($builder), $operator);
        }

        $this->signIn(['name' => "x') OR (id > 0) OR (owner like '"]);
        $builder = $this->docsQuery('', $this->ownerFilter('{user.name}', 'CONTAINS'));
        $this->assertSame(["%x') OR (id > 0) OR (owner like '%"], $builder->getBindings());
        $this->assertSame([], $this->docIds($builder));
    }

    /**
     * With CONTAINS, STARTS WITH, ENDS WITH and LIKE, the text from a profile
     * value is matched as written: wildcard characters in it match only
     * themselves.
     */
    public function testWildcardsInProfileValuesMatchThemselves(): void
    {
        $this->docs->table('docs')->insert([
            ['id' => 5, 'owner' => '50% off', 'body' => 'e'],
            ['id' => 6, 'owner' => 'jane_doe', 'body' => 'f'],
            ['id' => 7, 'owner' => 'janeXdoe', 'body' => 'g'],
            ['id' => 8, 'owner' => 'a!b', 'body' => 'h'],
        ]);
        $escaped = 'select * from "docs" where (("owner" LIKE ? ESCAPE \'!\'))';
        foreach ([
            ['CONTAINS', '{user.last_name}', '%', '%!%%', [5]],
            ['CONTAINS', '{user.last_name}', '_', '%!_%', [6]],
            ['STARTS WITH', '{user.username}', 'jane_', 'jane!_%', [6]],
            ['ENDS WITH', '{user.username}', '%', '%!%', []],
            ['CONTAINS', 'jane{user.username}doe', '_', '%jane!_doe%', [6]],
            ['CONTAINS', '{user.username}', '!%', '%!!!%%', []],
            ['LIKE', '{user.username}%', 'jane_', 'jane!_%', [6]],
            ['LIKE', "'{user.username}%'", 'jane_', 'jane!_%', [6]],
        ] as [$operator, $template, $profileValue, $bound, $ids]) {
            $this->signIn(['last_name' => $profileValue, 'username' => $profileValue]);
            $builder = $this->docsQuery('', $this->ownerFilter($template, $operator));
            $this->assertSame($escaped, $builder->toSql(), "$operator $profileValue");
            $this->assertSame([$bound], $builder->getBindings(), "$operator $profileValue");
            $this->assertSame($ids, $this->docIds($builder), "$operator $profileValue");
        }

        // without wildcard characters the pattern is unchanged
        $this->signIn(['username' => 'a!b', 'first_name' => 'jane']);
        $builder = $this->docsQuery('', $this->ownerFilter('{user.username}', 'CONTAINS'));
        $this->assertSame('select * from "docs" where (("owner" LIKE ?))', $builder->toSql());
        $this->assertSame(['%a!b%'], $builder->getBindings());
        $this->assertSame([8], $this->docIds($builder));

        // wildcards the administrator configured keep their meaning
        $builder = $this->docsQuery('', $this->ownerFilter('{user.first_name}_doe', 'LIKE'));
        $this->assertSame(['jane_doe'], $builder->getBindings());
        $this->assertSame([1, 2, 6, 7], $this->docIds($builder));
        $this->signIn(['first_name' => 'j%']);
        $builder = $this->docsQuery('', $this->ownerFilter('{user.first_name}_doe', 'LIKE'));
        $this->assertSame(['j!%_doe'], $builder->getBindings());
        $this->assertSame([], $this->docIds($builder));

        // SQL Server also reads "[" as a wildcard
        $this->signIn(['last_name' => '[a-z]']);
        $builder = $this->docsQuery('', $this->ownerFilter('{user.last_name}', 'CONTAINS'), [], 'sqlsrv');
        $this->assertSame($escaped, $builder->toSql());
        $this->assertSame(['%![a-z]%'], $builder->getBindings());
        $builder = $this->docsQuery('', $this->ownerFilter('{user.last_name}', 'CONTAINS'));
        $this->assertSame(['%[a-z]%'], $builder->getBindings());
    }

    /** A table class whose LIKE reads no wildcards uses lookup text as resolved, with no ESCAPE clause. */
    public function testLikeWithoutEscapeClause(): void
    {
        $this->docs->table('docs')->insert([
            ['id' => 5, 'owner' => 'jane_doe', 'body' => 'e'],
            ['id' => 6, 'owner' => 'janeXdoe', 'body' => 'f'],
        ]);
        $this->signIn(['username' => 'jane_']);
        $builder = $this->docsQuery(
            '',
            $this->ownerFilter('{user.username}', 'STARTS WITH'),
            [],
            'sqlite',
            TableWithoutLikeEscape::class
        );
        $this->assertSame('select * from "docs" where (("owner" LIKE ?))', $builder->toSql());
        $this->assertSame(['jane_%'], $builder->getBindings());
        // "_" from the lookup text is a wildcard here (SQLite LIKE ignores case)
        $this->assertSame([1, 2, 5, 6], $this->docIds($builder));
    }

    /** A profile value is bound as resolved, also when it looks like a function or a quoted value. */
    public function testProfileValuesAreBoundAsResolved(): void
    {
        foreach (['(NOW())', 'NOW()', '(UUID())', "'Other User'", '"Other User"'] as $displayName) {
            $this->signIn(['display_name' => $displayName]);
            $builder = $this->docsQuery('', $this->ownerFilter('{user.display_name}'));
            $this->assertSame('select * from "docs" where (("owner" = ?))', $builder->toSql(), $displayName);
            $this->assertSame([$displayName], $builder->getBindings(), $displayName);
            $this->assertSame([], $this->docIds($builder), $displayName);

            $builder = $this->docsQuery('', $this->ownerFilter('({user.display_name}, 0)', 'IN'));
            $this->assertSame([$displayName, '0'], array_map('strval', $builder->getBindings()), $displayName);
        }

        // quotes around the configured value are removed, as for other values
        $this->signIn(['display_name' => 'Other User']);
        foreach (["'{user.display_name}'", '"{user.display_name}"', " '{user.display_name}' "] as $template) {
            $builder = $this->docsQuery('', $this->ownerFilter($template));
            $this->assertSame(['Other User'], $builder->getBindings(), $template);
            $this->assertSame([3], $this->docIds($builder), $template);
        }
        $builder = $this->docsQuery('', $this->ownerFilter("('{user.display_name}', 'Third User')", 'IN'));
        $this->assertSame(['Other User', 'Third User'], $builder->getBindings());
        $this->assertSame([3, 4], $this->docIds($builder));
    }

    /** In IN and NOT IN lists each configured item is its own value. */
    public function testValueListItemsAreSeparateValues(): void
    {
        $this->signIn(['id' => 2, 'display_name' => 'Jane Doe,Other User']);

        $ss = ['filters' => [['name' => 'id', 'operator' => 'IN', 'value' => '({user.id}, 4)']]];
        $builder = $this->docsQuery('', $ss);
        $this->assertSame('select * from "docs" where (("id" IN (?,?)))', $builder->toSql());
        $this->assertSame(['2', '4'], array_map('strval', $builder->getBindings()));
        $this->assertSame([2, 4], $this->docIds($builder));

        $ss = ['filters' => [['name' => 'id', 'operator' => 'NOT IN', 'value' => '{user.id}']]];
        $this->assertSame([1, 3, 4], $this->docIds($this->docsQuery('', $ss)));

        // a profile value with a comma is still one value
        $builder = $this->docsQuery('', $this->ownerFilter('({user.display_name})', 'IN'));
        $this->assertSame(['Jane Doe,Other User'], $builder->getBindings());
        $this->assertSame([], $this->docIds($builder));
    }

    /**
     * Lookups defined by an administrator (system, app, role or user lookups)
     * are put into the configured text, e.g. to hold a list of values.
     */
    public function testAdministratorLookupsArePutIntoTheText(): void
    {
        $this->signIn(['display_name' => 'Third User'], [
            'allowed_owners' => "'Jane Doe','Other User'",
            'team_owner'     => "'Other User'",
            'owner_field'    => 'owner',
        ]);

        $builder = $this->docsQuery('', $this->ownerFilter('({allowed_owners})', 'IN'));
        $this->assertSame(['Jane Doe', 'Other User'], $builder->getBindings());
        $this->assertSame([1, 2, 3], $this->docIds($builder));

        $this->assertSame([3], $this->docIds($this->docsQuery('', $this->ownerFilter('{team_owner}'))));

        // together with a profile value in the same list
        $builder = $this->docsQuery('', $this->ownerFilter('({allowed_owners}, {user.display_name})', 'IN'));
        $this->assertSame(['Jane Doe', 'Other User', 'Third User'], $builder->getBindings());
        $this->assertSame([1, 2, 3, 4], $this->docIds($builder));

        // and as the field name
        $ss = ['filters' => [['name' => '{owner_field}', 'operator' => '=', 'value' => '{user.display_name}']]];
        $this->assertSame([4], $this->docIds($this->docsQuery('', $ss)));
    }

    public function testLookupModifiersAndUnknownLookups(): void
    {
        $this->signIn(['email' => 'Jane@Example.com']);
        $builder = $this->docsQuery('', $this->ownerFilter('{strtolower(user.email)}'));
        $this->assertSame(['jane@example.com'], $builder->getBindings());

        // a lookup that is not set stays as written
        $builder = $this->docsQuery('', $this->ownerFilter('{user.nickname}'));
        $this->assertSame(['{user.nickname}'], $builder->getBindings());
        $this->assertSame([], $this->docIds($builder));
    }

    /** Values without lookups are used as written, e.g. recognized functions. */
    public function testConfiguredValuesWithoutLookups(): void
    {
        $this->signIn([]);
        $ss = ['filter_op' => 'OR', 'filters' => [
            ['name' => 'body', 'operator' => '!=', 'value' => 'NOW()'],
            ['name' => 'owner', 'operator' => 'IS NULL'],
            ['name' => 'id', 'operator' => 'IN', 'value' => '(1,2)'],
        ]];
        $builder = $this->docsQuery('', $ss);
        $this->assertSame(
            'select * from "docs" where (("body" != NOW()) OR ("owner" IS NULL) OR ("id" IN (?,?)))',
            $builder->toSql()
        );
        $this->assertSame(['1', '2'], array_map('strval', $builder->getBindings()));
    }

    /** Requests by id apply the role filter the same way (applyServerFilterGroup()). */
    public function testRoleFilterForRecordsById(): void
    {
        $table = $this->table();
        (new ReflectionProperty(Table::class, 'tableFieldsInfo'))->setValue($table, $this->docFields());
        $method = new ReflectionMethod(Table::class, 'applyServerFilterGroup');

        foreach (['Jane Doe) OR (id > 0' => [], 'Other User' => [3]] as $displayName => $expected) {
            $this->signIn(['display_name' => $displayName]);
            $builder = $this->docs->table('docs')->where('id', 3);
            $method->invoke($table, $builder, $this->ownerFilter('{user.display_name}'));
            $this->assertSame('select * from "docs" where "id" = ? and (("owner" = ?))', $builder->toSql());
            $this->assertSame($expected, $this->docIds($builder), $displayName);
        }
    }

    public function testSessionLookupNames(): void
    {
        $method = new ReflectionMethod(Table::class, 'usesSessionLookup');
        foreach ([
            '{user.email}', "'{user.email}'", '%{user.name}%', '{strtolower(user.email)}', 'x-{user.id}',
            '{role.name}', '{app.api_key}', '{session.token}', '{df.host_url}', '({team}, {user.id})',
        ] as $text) {
            $this->assertTrue($method->invoke(null, $text), $text);
        }
        foreach (['{team}', '{user}', '{User.email}', '{tenant.id}', 'user.email', 'plain', '', null, 7] as $text) {
            $this->assertFalse($method->invoke(null, $text), var_export($text, true));
        }
    }
}

/** A table of a database whose LIKE takes no ESCAPE clause. */
class TableWithoutLikeEscape extends Table
{
    protected function getLikeWildcards()
    {
        return '';
    }
}
