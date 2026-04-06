Query log entries with filtering by severity, service name, date range, search term, and structured attribute filters. Supports cursor-based pagination. Returns log entries with timestamp, body, level, service_name, trace_id, and attributes.

Use 'logs-list-attributes' and 'logs-list-attribute-values' to discover available attributes before building filters.

CRITICAL: Be minimalist. Only include filters and settings that are essential to answer the user's specific question. Default settings are usually sufficient unless the user explicitly requests customization.

# Data narrowing

## Property filters

Use property filters via the `filterGroup` field to narrow results. Only include property filters when they are essential to directly answer the user's question.

When using a property filter, you should:

- **Choose the right type.** Log property types are:
  - `log` — filters the log body/message. Use key "message" for this type.
  - `log_attribute` — filters log-level attributes (e.g. "k8s.container.name", "http.method").
  - `log_resource_attribute` — filters resource-level attributes (e.g. k8s labels, deployment info).
- **Use `logs-list-attributes` to discover available attribute keys** before building filters.
- **Use `logs-list-attribute-values` to discover valid values** for a specific attribute key.
- **Find the suitable operator for the value type** (see supported operators below).

Supported operators for the String type are:

- equals (exact)
- doesn't equal (is_not)
- contains (icontains)
- doesn't contain (not_icontains)
- matches regex (regex)
- doesn't match regex (not_regex)
- is set
- is not set

Supported operators for the Numeric type are:

- equals (exact)
- doesn't equal (is_not)
- greater than (gt)
- less than (lt)
- is set
- is not set

All operators take a single value except for `equals` and `doesn't equal` which can take one or more values (as an array).

## Time period

Use the `dateRange` field to control the time window. If the question doesn't mention time, the default is the last hour (`-1h`). Examples of relative dates: `-1h`, `-6h`, `-1d`, `-7d`, `-30d`.

# Parameters

## severityLevels

Filter by log severity: `trace`, `debug`, `info`, `warn`, `error`, `fatal`. Omit to include all levels.

## serviceNames

Filter by service names. Use `logs-list-attribute-values` with `key: "service.name"` to discover available services.

## searchTerm

Full-text search across log bodies. Use this when the user is looking for specific text in log messages.

## orderBy

Sort by timestamp: `latest` (default) or `earliest`.

## filterGroup

A flat list of property filters to narrow results. Each filter specifies a `key`, `operator`, `type` (log/log_attribute/log_resource_attribute), and `value`. See the "Property filters" section above.

## dateRange

Date range to filter results. Defaults to the last hour (`-1h`).

- `date_from`: Start of the range. Accepts ISO 8601 timestamps or relative formats: `-1h`, `-6h`, `-1d`, `-7d`, `-30d`.
- `date_to`: End of the range. Same format. Omit or null for "now".

## limit

Maximum number of results (1-1000). Defaults to 100.

## after

Cursor for pagination. Use the `nextCursor` value from the previous response.

# Examples

## List recent error logs

```json
{
  "severityLevels": ["error", "fatal"]
}
```

## Search for a specific log message

```json
{
  "searchTerm": "connection refused",
  "dateRange": { "date_from": "-6h" }
}
```

## Filter logs from a specific service

```json
{
  "serviceNames": ["api-gateway"],
  "dateRange": { "date_from": "-1d" }
}
```

## Filter by a log attribute

```json
{
  "filterGroup": [{ "key": "http.status_code", "operator": "exact", "type": "log_attribute", "value": "500" }],
  "dateRange": { "date_from": "-1d" }
}
```

## Combine severity and attribute filters

```json
{
  "severityLevels": ["error"],
  "filterGroup": [
    { "key": "k8s.container.name", "operator": "exact", "type": "log_resource_attribute", "value": "web" }
  ],
  "dateRange": { "date_from": "-12h" }
}
```

## Filter by log body content using property filter

```json
{
  "filterGroup": [{ "key": "message", "operator": "icontains", "type": "log", "value": "timeout" }]
}
```

# Reminders

- Ensure that any property filters are directly relevant to the user's question. Avoid unnecessary filtering.
- Use `logs-list-attributes` and `logs-list-attribute-values` to discover attributes before guessing filter keys/values.
- Prefer `searchTerm` for simple text matching; use `filterGroup` with type `log` and key `message` for regex or exact matching.
