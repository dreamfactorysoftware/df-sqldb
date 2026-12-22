<?php

namespace DreamFactory\Core\SqlDb\Components;

/**
 * A role filter value resolved from a session lookup, such as {user.id} or
 * {user.email}. It is bound as one value, as resolved. For LIKE patterns,
 * $escape is the character that marks the next character of the value as a
 * literal one (see Table::buildQueryStringFromData()).
 */
class LookupValue
{
    /**
     * @param mixed       $value
     * @param string|null $escape
     */
    public function __construct(public readonly mixed $value, public readonly ?string $escape = null)
    {
    }
}
