# Roles, users, and access control

SuperTable stores named roles and users in Redis within an organization and SuperTable. A role has a permission type and table-specific column/filter definitions. Public read and write operations receive a role name; role-management and user-management mutations additionally require an actor role with the RBAC permission.

Implementation: [permissions](../supertable/rbac/permissions.py), [access checks](../supertable/rbac/access_control.py), [role manager](../supertable/rbac/role_manager.py), [user manager](../supertable/rbac/user_manager.py), [row/column definitions](../supertable/rbac/row_column_security.py), [filter builder](../supertable/rbac/filter_builder.py), and [Redis catalog](../supertable/redis_catalog.py).

## 1. Choose a role type

| Role type | READ | META | WRITE | CONTROL | RBAC |
| --- | --- | --- | --- | --- | --- |
| `superadmin` | Yes | Yes | Yes | Yes | Yes |
| `admin` | Yes | Yes | Yes | Yes | Yes |
| `writer` | Yes | Yes | Yes | No | No |
| `reader` | Yes | Yes | No | No | No |
| `meta` | No | Yes | No | No | No |

READ is used for data queries. META is used for metadata access. WRITE and CONTROL check their respective permissions and table membership. RBAC authorizes role and user administration at the SuperTable scope; it does not require a wildcard table grant.

Role lookup uses the supplied role name. Missing roles, missing/unknown role types, and disabled roles are rejected. The read check treats boolean `False` and string values `"false"` or `"0"` as disabled.

**Trust boundary:** these Python APIs receive an already-selected role name. They do not authenticate that a caller owns the role, and `DataReader` does not look up a username's role list. An API or application must authenticate its caller and restrict which role name it may supply. User records store assignments; they do not automatically combine multiple roles into one effective query policy.

## 2. Define table access

A role definition has this shape:

```python
role_data = {
    "role_name": "sales_reader",
    "role": "reader",
    "tables": {
        "orders": {
            "columns": ["order_id", "total"],
            "filters": {
                "region": {
                    "operation": "=",
                    "type": "value",
                    "value": "EU",
                }
            },
        }
    },
}
```

This permits queries on `orders` to return `order_id` and `total` for rows where `region = 'EU'`. The filter column can be used internally without being exposed as a result column.

Each table entry supports:

| Field | Default when omitted | Meaning |
| --- | --- | --- |
| `columns` | `["*"]` | All columns, or an explicit list of allowed columns |
| `filters` | `["*"]` | All rows, or a structured row predicate |
| `exclude_columns` | `[]` | Exact column names to remove from the read projection |
| `access` | `allow` | `deny` refuses table access, even if a wildcard grants other tables |

`create_role` and `update_role` refuse any other key in a table entry, and any `access` other than `allow` and `deny`, with a `ValueError` that names the table. An omitted field takes its default when the role is saved. An empty entry (`"orders": {}`) therefore grants the whole table, also beside a `"*"` entry that grants less.

The key `"*"` grants a default table definition. A table-specific entry is chosen before that wildcard entry; the two definitions are not merged. Access-control lookup uses the simple table name, not a `super.table` key.

A table's entry is found whatever case the role writes its name in. A table's name is always in lower case, so an entry `"Orders"` is the entry of `orders`. The entry under the table's own name comes first. Two entries for one table that differ only in case (`"Orders"` and `"ORDERS"`) say two things about it, and neither is taken: the role then does not cover that table, not by its `"*"` either. The name asked for is taken as it is: a table asked for as `ORDERS` is no table, and is refused. Reads, writes and metadata use this one lookup. After an upgrade to 4.0.0 a role whose entry is spelled in another case is held to that entry, and may see less than it did.

Beside a `"*"` entry, an entry must stand under a name a table can have. `create_role` and `update_role` refuse a key such as `"hr_*"`, `"lake.payroll"`, `"payroll "` or `'"payroll"'`: only `"*"` alone stands for several tables. A role that an older release stored with such a key goes on working, but where the entry restricts and may be meant for a table, that table is refused to the role instead of being read under `"*"` (a key such as `"payroll, salaries"` is meant for each table it lists). An append is refused only where the entry denies the table: columns and filters never hold an append. An upsert and a delete are refused where the table is refused or narrowed to a read. The refusal names the entry, and the log lists such entries once for each role. Rewrite the table map with one entry for each table to repair it. An entry under a possible name of a table the lake does not have is stored (a role may be made before its tables) and reported as a warning when it restricts beside a `"*"` entry.

The `"*"` entry covers the table `__data_quality__` only for a role that sees every table whole. The quality checks write to it, as `superadmin`, the smallest, largest and average value of the columns of every table, so a role that is denied, masked or filtered on any table reads it only with an entry of its own for it, for example one with a filter on `table_name`. A superadmin reads it under `"*"`.

```python
role_data = {
    "role_name": "report_reader",
    "role": "reader",
    "tables": {
        "*": {"columns": ["*"], "filters": ["*"]},
        "payroll": {
            "columns": ["department", "headcount"],
            "filters": ["*"],
        },
    },
}
```

An absent matching table entry denies access, except to a `superadmin` and to an `admin` without any entry ([below](#administrative-read-behavior)). `columns=[]` denies all columns. Mixing `"*"` with named columns is rejected when preparing a new or updated role. Existing mixed wildcard definitions are normalized toward their explicit names during read checks. Column comparisons in authorization are without regard to the case of A to Z, which is how the engine compares column names; `É` and `é` are two columns of a table, and a role allowed one is not allowed the other.

A stored legacy list of table names is accepted by access checks as unrestricted row/column entries, but new role creation should use the dictionary form shown above.

Current role policies preserve the spelling of column grants, exclusions, filter keys and filter references. Legacy policies resolve a padded grant or filter identifier against the snapshot they read. The exact column wins when present. A trimmed spelling can bind when the complete snapshot has that column and lacks the padded form. Exclusions keep their exact spellings. A padded wildcard cannot grant access to all columns. Saving the table policy with `RoleManager.update_role` records its exact spellings. Only a table the query reads is resolved this way: the name of a CTE is no table and has no snapshot, so a query with a CTE is read under a legacy role whose `"*"` entry has a padded name as the same query without the CTE is.

### Administrative read behavior

`superadmin` bypasses role table policy in SQL reads. An `admin` without any table entry reads everything as well; one that has entries is held to them as every other role is, on every way to the rows: queries, streams, statistics, OData feeds, Spark and staged files. Both still require READ permission and an enabled role. WRITE, CONTROL and META checks require a matching table grant.

An admin administers roles and users whatever its entries say. Writing, dropping and listing a table takes an entry for the table, as for every other role, and a write by key an entry that shows the table whole (see [section 6](#6-enforcement-during-reads-and-writes)). Dropping the SuperTable takes a `"*"` entry. Table entries that are stored and cannot be read (damaged text, `null`) cover no table; only an admin with no entries at all reads without them.

Up to 4.0.1 an admin was held to its entries only when one of them denied a table or excluded a column. An admin with a column list, a row filter or a list of tables and no `"*"` read every table whole. Such a role shows less now: it reads what its entries say. Give it `{"*": {"columns": ["*"], "filters": ["*"]}}` where it was meant to read everything.

Roles with only one unrestricted `"*"` entry also require no restriction views. Otherwise each physical table is checked and restricted views are built per SQL alias.

A table is read under the role of its own SuperTable. A query read through one SuperTable may name a table of another (`other.orders`); each SuperTable the query names is asked for the role of the reader's `role_name`, and its tables are held to what that role may read there: the columns, the row filter, or nothing when it has no role of that name (`PermissionError`, naming the SuperTable). The reader's own SuperTable is asked first, whether the query names a table of it or not, and the read is refused when it refuses. `superadmin` is made with every SuperTable and reads across them.

After an upgrade to 4.0.0 a query over several SuperTables needs a role of the same name in each of them, and may be refused or return fewer rows until those roles exist. A role name says nothing about who holds the role in another SuperTable: an application that exposes qualified table names has to decide who may use which role name where.

## 3. Build row predicates

`FilterBuilder` converts structured definitions to a SQL predicate. A list of filters is joined with AND. A dictionary can contain column conditions, `AND`, `OR`, or `NOT` groups, and its entries are joined with AND as well.

An `OR` group that stands beside another condition is one group: it is written in parentheses as a whole, so `[{"OR": [a, b]}, c]` means `(a OR b) AND c`, in either order, and so does one dictionary that holds `OR` and `c`. After an upgrade to 4.0.0 a role defined in one of these two forms may show fewer rows: the rows its filters mean. A group that stands alone, and the nested form below, have not changed.

```python
filters = {
    "AND": [
        {"region": {"operation": "=", "type": "value", "value": "EU"}},
        {
            "OR": [
                {"status": {"operation": "=", "type": "value", "value": "paid"}},
                {"status": {"operation": "=", "type": "value", "value": "shipped"}},
            ]
        },
        {"deleted_at": {"operation": "IS", "type": "null"}},
    ]
}
```

Use a `range` list to combine comparisons on one column:

```python
filters = {
    "total": {
        "range": [
            {"operation": ">=", "type": "value", "value": 100},
            {"operation": "<", "type": "value", "value": 1000},
        ]
    }
}
```

Operand types are:

- `value`: a text, a number or a boolean. It is written as a quoted literal and compared in the column's type without being rounded to it: `price <= 99.5` on a column of whole numbers does not include 100, and `day >= "2024-01-02 12:00:00"` on a DATE column does not include 2 January. A FLOAT or DOUBLE column is compared with the nearest value it can hold. A number given as a number (`500`, not `"500"`) orders a column of text as numbers with `<`, `<=`, `>` and `>=`, and text that is no number meets none of them; `=` and `!=` compare its text. A number that is not whole is refused above 37 digits, and a whole number given as a number above 38.
- `reference`: renders a quoted column identifier, for example comparing `owner_id` with another source column.
- `null`: renders SQL `NULL`, for `IS` and `IS NOT`.

Accepted operator names are `=`, `!=`, `<>`, `<`, `>`, `<=`, `>=`, `LIKE`, `NOT LIKE`, `ILIKE`, `NOT ILIKE`, `IN`, `NOT IN`, `IS`, and `IS NOT`. A condition has one operand. `IN` and `NOT IN` take a `reference` to a column that holds lists; use OR conditions for several values. `IS` and `IS NOT` take `null`. `BETWEEN` and `NOT BETWEEN` are refused: use a `range` list. Releases before 4.0.0 accepted them. A stored role that has one is refused at its next read, until its filter is rewritten.

A condition holds `operation`, `type` and `value`, with `escape` (one character) for the four LIKE operators, or a `range` alone. Anything else in it is refused, when the role is saved and when a role that was saved before is read: the read ends in a `PermissionError` that names the role. Update the role to repair it. Until then `SUPERTABLE_RBAC_STRICT_FILTERS=false` leaves such a part out, with a warning in the log at each read; the role may then see more rows than its filter says.

Text is compared exactly, in the filters of roles and of shares: `tenant = "acme"` does not show the rows of `ACME`. This does not depend on how queries compare text (`SUPERTABLE_DUCKDB_TEXT_COLLATION`, see [Query engine](09_query_engine.md)). Use ILIKE, or `COLLATE NOCASE` in a share's filter, to compare without regard to case.

Column names in predicates must match an ASCII letter or underscore followed by ASCII letters, digits, or underscores. Values escape single quotes and reject semicolons and SQL comment delimiters.

`["*"]` is the explicit unrestricted filter. `"*"` in a list beside conditions says nothing, and the conditions apply. Malformed or empty elements in a configured filter fail validation, even beside a valid condition. Creating or updating a role validates its filter structure. A read binds the resulting predicate against the table and refuses an unusable stored policy.

## 4. Create and update roles

```python
from supertable.rbac.role_manager import RoleManager

roles = RoleManager(
    super_name="warehouse",
    organization="example_org",
    actor_role_name="superadmin",
)

role_id = roles.create_role({
    "role_name": "sales_reader",
    "role": "reader",
    "tables": {
        "orders": {
            "columns": ["order_id", "total"],
            "filters": {
                "region": {"operation": "=", "type": "value", "value": "EU"}
            },
        }
    },
})

stored = roles.get_role(role_id)
```

The example assumes a trusted administrator is authorized to act as `superadmin` for this SuperTable.

`RoleManager(super_name, organization, redis_catalog=None, actor_role_name=None)` provides:

| Method | Result/behavior |
| --- | --- |
| `create_role(data, allow_reserved=False)` | Creates a UUID-hex role ID |
| `update_role(role_id, data)` | Replaces supplied role type/table definition or name, and writes nothing else; returns the content hash |
| `delete_role(role_id)` | Deletes a non-superadmin role and returns a boolean |
| `get_role(role_id)` | Returns the role dictionary or `{}` |
| `get_role_by_name(role_name)` | Returns the role dictionary or `{}` |
| `list_roles()` | Returns role dictionaries |
| `get_roles_by_type(role_type)` | Uses the role-type index and returns matching role dictionaries |
| `get_superadmin_role_id()` | Returns the initialized superadmin role ID |

Create, update, and delete require `actor_role_name`; without it they raise `PermissionError`. Read/list methods have no actor gate in the manager. Role names are indexed case-insensitively. When non-empty, a name must be 1–127 ASCII characters, begin with a letter or underscore, and otherwise contain letters, digits, underscores, hyphens, dots, or spaces.

Preparation fills missing column/filter defaults, sorts and deduplicates explicit columns, and computes an MD5 content hash of the role type and tables. The UUID is the role identity; the hash changes when policy changes. Re-creating the same name with the same normalized content returns the existing ID. Reusing a name with different content raises `ValueError` and requires an update instead.

`update_role(..., {"tables": ...})` replaces the table map rather than merging individual entries. Its supported policy fields are `role`, `tables`, and `role_name`; arbitrary fields such as `enabled` are not forwarded by this manager method. Catalog role updates contain additional low-level validation. An update that names no `tables` leaves the stored grants alone, also when they change while it runs. The hash covers the type and the grants together: an update of either is published only over the role it was built from, is built again when the role changed meanwhile, and raises `RoleChangedError` (a `ValueError`) with nothing written after ten attempts. Two callers that both send a whole table map still replace each other's: the last one stands.

### Reserved defaults

Role initialization ensures a single `superadmin` role with unrestricted table access. Normal tenant creation rejects the reserved name and type. The catalog also rejects a second superadmin and promotion of an ordinary role to that type. The existing superadmin cannot be deleted, renamed away from `superadmin`, disabled, or changed to another role type.

`get_superadmin_role_hash()` is a compatibility method that returns the role ID, despite its name. It is not the content hash.

## 5. Manage users and assignments

```python
from supertable.rbac.user_manager import UserManager

users = UserManager(
    super_name="warehouse",
    organization="example_org",
    actor_role_name="superadmin",
)
user_id = users.create_user({
    "username": "analyst@example.org",
    "roles": [role_id],
})
users.modify_user(user_id, {"display_name": "Sales analyst"})
```

`UserManager(super_name, organization, redis_catalog=None, actor_role_name=None)` provides:

| Method | Behavior |
| --- | --- |
| `create_user(data)` | Requires username; validates role IDs; returns a UUID-hex user ID |
| `get_user(user_id)` / `get_user_by_name(username)` | Return details; raise `ValueError` when absent |
| `modify_user(user_id, data)` | Updates `roles`, `username`, or `display_name` |
| `delete_user(user_id)` | Deletes an existing non-superuser account |
| `list_users()` | Returns user dictionaries |
| `add_role(user_id, role_id)` / `remove_role(user_id, role_id)` | Grant/revoke an assignment; return a boolean |
| `remove_role_from_users(role_id)` | Revoke that role from every indexed user |

All these mutations require an actor with RBAC permission; getters and lists have no manager-level actor check. Usernames use a case-insensitive name index. They must be 1–127 ASCII characters, start with a letter or underscore, and otherwise contain letters, digits, underscores, hyphens, dots, or `@`.

Creating an existing username returns its current user ID without replacing its role assignments. `modify_user(..., {"roles": [...]})` replaces the complete role list and validates each ID. Adding a role validates that the role exists. The catalog's role deletion also removes assignments to that role.

A user without roles has the role list `[]`. Releases before 4.0.0 stored `{}` in the user's Redis document when the last role was taken away or the only role was deleted. The library reads both as an empty list, but a host that reads the documents itself may refuse `{}` and with it the whole user list. Constructing a `UserManager` for the lake mends the stored documents (`RedisCatalog.rbac_repair_role_lists()`). After an upgrade, run it once for each lake:

```python
for super_name in list_supers(organization, role_name="superadmin"):
    UserManager(super_name=super_name, organization=organization)
```

Initialization creates a default `superuser` if the superadmin role exists and the default account is absent. `get_or_create_default_user()` returns or establishes that account. `delete_user()` refuses deletion when the stored username is `superuser`. `get_user_hash_by_name()` is a compatibility alias returning the user details dictionary, not a hash string.

These records contain IDs, names, role assignments, and timestamps. Creating a user here does not issue credentials or authenticate a session.

### Organization authentication tokens

`RedisCatalog` supplies organization-scoped token helpers, separate from user creation and role selection:

| Method | Behavior |
| --- | --- |
| `create_auth_token(org, created_by, label=None, enabled=True, username="", user_id="", expires_ms=None)` | Returns a newly generated token plus its metadata |
| `list_auth_tokens(org)` | Lists stored metadata, newest first |
| `validate_auth_token(org, token)` | Whether the token exists, is enabled and has not expired |
| `validate_auth_token_full(org, token)` | The metadata of such a token, `None` for any other |
| `delete_auth_token(org, token_id)` | Removes the stored hash entry and returns a boolean |

Creation generates `st_auth_` followed by a random URL-safe value; a token with the older prefix `st_login_` stays valid. The token ID is the SHA-256 digest of that full token. Redis stores the digest and metadata; the raw token is returned at creation. `expires_ms` is an absolute Unix timestamp in milliseconds, with zero meaning no expiry.

Both validation methods make the same check, on the stored token document. They do not validate that the recorded user still exists, resolve its current roles, or check authority for a particular SuperTable. The `username`, `user_id`, and `created_by` fields are supplied metadata, not proof of authentication.

These catalog helpers do not require `actor_role_name` and must be called behind an application's authorization layer. Deleting a token by its `token_id` revokes its future catalog validation; it does not terminate an already-open query stream. See [Redis catalog](05_redis_catalog.md) for the broader catalog API.

## 6. Enforcement during reads and writes

For a restricted query, the read check validates physical-table membership and explicitly requested source columns. A denied column can fail with `PermissionError` even when it appears only in a predicate or join. Wildcard queries are constrained by the allowed-column view, so `SELECT *` exposes only permitted columns.

The engine places restrictions before user SQL:

1. Read the selected Parquet resources.
2. Remove deletion-vector row IDs and hide internal columns.
3. Apply allowed columns and the role's row predicate.
4. Execute the rewritten query against the projected views or policy-filtered relations.

DuckDB carries columns needed by the policy and omits filter-only columns from the public projection. It materializes rows of an effective policy in a separate statement before it evaluates caller SQL. Large filtered reads can use more memory or spill space. AUTO uses DuckDB for row filters and column exclusions. Explicit Spark execution refuses those policies.

A table payload's share `_row_filter` is combined with the role predicate using AND. Administrative READ bypass does not remove that separate share filter. The filter is admitted before it is used: it has to be a single SQL expression over the row, with no subquery and no function the read gate refuses, and a filter that is not text or is not admitted fails the read instead of being skipped or run; see [share predicates](10_data_reader.md#4-read-arrow-batches). Unusable configured role filters cause permission errors. Exceptions that escape the per-table deletion-control lookup cause a read error, including a Redis error from the catalog's leaf getter, which raises rather than returning `None`. The deletion vector and the share filter are taken from the snapshot the table's files were listed from, whether the leaf holds it inline or only its path.

WRITE, CONTROL, and RBAC operations also consult the root's `read_only` flag. A true flag blocks those operations for replicas, read-only clones, or locked roots. Table mutations also refuse roots that redirect reads to a live replica source. READ and META use their own access checks. A flag that cannot be read refuses the operation. When Redis does not answer, the error is a `redis.ConnectionError`, `redis.TimeoutError`, or `redis.RedisError` that says so, and the call can be repeated; a root document that is malformed, that is held in another type of key, or that the Redis user may not read is a `PermissionError`. The flag is read again by the script that publishes a snapshot, so a write or a compaction that was let in before the flag was set, and waited for the lock or built its files since, is refused at its commit with `PermissionError` and publishes nothing. The files it wrote stay unreferenced; the flag does not stop uploads that are under way.

`check_write_access` makes the guard's decision and the role's on one read of Redis. `RedisCatalog.rbac_access_read()` reads, in one Lua script, the root's text, whether the role store's meta key exists, the superadmin ids listed, and the document of the role the name stands for; `RoleManager.read_for_access_check()` hands the root and the role over when the role store is initialised (the meta key is there and a superadmin is listed, with no empty id beside it), which is when constructing a `RoleManager` would only look and change nothing. The checks made on them are the ones the separate reads lead to, in the same order: the read-only flag first (an unreadable root document refuses the write), then the role's existence and `enabled` field, its type's `WRITE` permission, and the table grant. Nothing is remembered between two checks: a role changed, disabled or deleted decides the next write.

The script is sent as a read (`EVAL_RO`, with the script's text), so Redis takes it for the reads it is made of: it is answered while writes are held back for a failover or a shutdown, on a read-only replica, over the memory limit and for a user whose keys are read-only, as the five reads are, whether or not Redis has seen the script before, and Redis itself would refuse a write inside it. `EVAL_RO` is Redis 7's. The catalog asks each client's Redis whether it runs a script sent that way and remembers the answer for as long as the client lives: a yes for good, anything else (Redis before 7, a user that may not run scripts, a server busy at that moment) for a minute, after which it asks again. A Redis that has not said yes is never sent the script. One that said yes and then refuses the read itself, for a reason that is not a key holding another kind of value (a user that may run scripts and may not read role documents, for one), is refused once, logged once, and not sent the read again for the same minute; the separate reads decide meanwhile.

The five separate reads (the guard's `get_root()`, then a constructed `RoleManager` and its lookup) are made instead whenever that one read is not to be had: the role store is not initialised, so the constructor has the default role to make; Redis does not run a script sent as a read; one of the collaborators is not the library's own; or the read failed. The collaborators are the library's own when `RoleManager` and `RedisCatalog` are those classes themselves, with the constructor, the lookups and the reads the one read stands for as the classes define them; when the catalog the access check builds for the guard and the catalog a `RoleManager` builds for itself are one class (the guard read the root through the first and the role came from the second, so a catalog put in the place of only one of them is asked by the separate reads); when the Redis client is a `redis.Redis` whose `get`, `exists`, `smembers`, `hget` and `hgetall` are the client library's own; and when this module's guard and role resolution (`_check_readonly_guard`, `_check_operation_access`, `_check_scope_access`, `_resolve_role`) have not had another function put in their place. A subclass, a test double, or a single replaced method is therefore asked by the separate reads. A read that failed decides nothing about the lake: the guard's own read follows, with the failure handling described above.

A query's check, `restrict_read_access`, reads its role the same way: the same script, given the three keys of the role and not the root (`rbac_access_read(..., with_root=False)`), one round trip where a constructed `RoleManager` and its lookup made four. The lake's root is neither read nor named by it, whatever the root holds: READ has no read-only guard. The role document is then put to the same tests as by the separate reads (existence, `enabled`, the type's `READ` permission, tables, columns and filters), and a constructed `RoleManager` is asked instead under the same conditions as for a write. Nothing is remembered between two queries. A query that names a table of another SuperTable reads the role of that name there the same way, one round trip for each such SuperTable, after its own (see section 2: a table is read under the role of its own SuperTable).

The other checks (`check_control_access`, `check_rbac_access`, `check_meta_access`, `check_create_access`, and `resolve_role_access_context` with the helpers built on it) make the separate reads.

Table column and row rules are applied by the read path. A row filter is compared with a value as its file stores it, also where the table's files hold the column as several types; see [Query engine](09_query_engine.md#how-a-column-of-several-types-is-read). The WRITE and CONTROL access helpers check role type and table membership; they do not enforce those read predicates on incoming rows: a role that sees one region may append a row of another. A write that replaces or deletes stored rows takes a role that reads the whole table (`check_write_access(..., keyed=True)`, see [data writer](06_data_writer.md#validation-and-permissions)). Dropping a table (`SimpleTable.delete`) does not: it goes by the table's grant, so a writer with a row filter or hidden columns on a table may still drop it, with the rows and columns it is not shown, and make it anew. Give such a role no `WRITE` where that must not happen.

Role/user mutations attempt to emit audit events when the audit package is available. Audit errors are caught and do not roll back an otherwise successful mutation.

### Names of hidden columns

A query that names a column its role may not see is refused, also when the name is written without its table and another table of the query has a column of that name. In `SELECT o.id FROM orders o WHERE o.customer_id IN (SELECT c.id FROM customers c WHERE status = 'active')` a role without `customers.status` is refused, though `orders` has a `status` too. A bare name is refused when the SELECT it stands in reads a table that hides a column of that name, and neither an alias of that SELECT nor another relation in its FROM gives the name. (An alias gives no name to a JOIN's ON, and in the select list none to what stands before it.) The right side of a SEMI or ANTI JOIN gives names to the join's condition only, and what a PIVOT reads gives them to the PIVOT only. `c.status` is refused as well when a table further out is also called `c`. Write the table's name before the column when another table's is meant. Spark is not sent such a query either. `SUPERTABLE_RBAC_REFUSE_HIDDEN_NAMES=false` lets the other table answer.

## 7. Boundaries to account for in applications

A linked share narrows a read by a row filter (`_row_filter`) and a list of the columns that may be read (`_allowed_columns`), both taken from the snapshot the read takes its files from: the catalog entry's payload when it holds the snapshot, the snapshot file the entry names otherwise. The column list is a mask like a role's (`["*"]` is every column, an empty list none; beside a role's own list the columns both allow are left). Written on the entry itself, or in a payload that holds no snapshot, neither can be applied, and the read is refused. Releases before 4.0.0 do not apply the column list: serve a table that carries one only to readers of 4.0.0 or later. The library writes a warning to the log when it reads such a table.

A linked share is read only. A write, a compaction, a mirror and an export work on whole files, which hold the rows and columns the share hides, and would copy them into this SuperTable; each is refused with `PermissionError`. Dropping the share stays possible. `SUPERTABLE_LINKED_SHARE_WRITES=true` allows them again.

`SELECT *` under a role's column list follows the stored order of the role's permitted columns. EXPLAIN commands require every referenced table to have no effective row filter, column mask or deletion vector.

- Supply role names only after application authentication and assignment checks. Direct use of manager getters, catalog methods, or stored-job helpers is not a replacement for an application authorization layer.
- Use an explicit deny to hide a table in metadata listings and aggregates. The role policy accompanies cached aggregate metadata.
- A query may name a table of another SuperTable. The role name the reader was given is then looked up in that SuperTable too, and its tables are read as that role reads them there. Users are assigned to roles in each SuperTable separately: before a query with qualified table names is let through, check that the caller holds the role of that name in every SuperTable it names, or refuse qualified names.
- Exercise an authorized read to verify that a saved, structurally valid policy binds to its table.
- `SHOW STATS` applies role and share column policy. It withholds stored value bounds when a row policy or deletion vector limits the snapshot's visible rows.
- Read policy is evaluated for each invocation, not continuously rechecked for every batch of an already-open stream. OData's policy fingerprint helpers can detect changes between service requests, as described in [Data reader](10_data_reader.md#7-odata-service-helpers).
