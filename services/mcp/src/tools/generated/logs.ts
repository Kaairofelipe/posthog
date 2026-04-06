// AUTO-GENERATED from products/logs/mcp/tools.yaml + OpenAPI — do not edit
import { z } from 'zod'

import { LogsAttributesRetrieveQueryParams, LogsValuesRetrieveQueryParams } from '@/generated/logs/api'
import { createQueryWrapper } from '@/tools/query-wrapper-factory'
import { pickResponseFields } from '@/tools/tool-utils'
import type { Context, ToolBase, ZodObjectAny } from '@/tools/types'

const LogsListAttributesSchema = LogsAttributesRetrieveQueryParams

const logsListAttributes = (): ToolBase<typeof LogsListAttributesSchema, unknown> => ({
    name: 'logs-list-attributes',
    schema: LogsListAttributesSchema,
    handler: async (context: Context, params: z.infer<typeof LogsListAttributesSchema>) => {
        const projectId = await context.stateManager.getProjectId()
        const result = await context.api.request<unknown>({
            method: 'GET',
            path: `/api/projects/${projectId}/logs/attributes/`,
            query: {
                attribute_type: params.attribute_type,
                limit: params.limit,
                offset: params.offset,
                search: params.search,
            },
        })
        const filtered = pickResponseFields(result, ['results', 'count']) as typeof result
        return filtered
    },
})

const LogsListAttributeValuesSchema = LogsValuesRetrieveQueryParams

const logsListAttributeValues = (): ToolBase<typeof LogsListAttributeValuesSchema, unknown> => ({
    name: 'logs-list-attribute-values',
    schema: LogsListAttributeValuesSchema,
    handler: async (context: Context, params: z.infer<typeof LogsListAttributeValuesSchema>) => {
        const projectId = await context.stateManager.getProjectId()
        const result = await context.api.request<unknown>({
            method: 'GET',
            path: `/api/projects/${projectId}/logs/values/`,
            query: {
                attribute_type: params.attribute_type,
                key: params.key,
                value: params.value,
            },
        })
        const filtered = pickResponseFields(result, ['results']) as typeof result
        return filtered
    },
})

// --- Query wrapper schemas from schema.json ---

const DateRange = z.object({
    date_from: z
        .string()
        .nullable()
        .describe(
            'Start of the date range. Accepts ISO 8601 timestamps (e.g., 2024-01-15T00:00:00Z) or relative formats: -7d (7 days ago), -2w (2 weeks ago), -1m (1 month ago),\n-1h (1 hour ago), -1mStart (start of last month), -1yStart (start of last year).'
        )
        .optional(),
    date_to: z
        .string()
        .nullable()
        .describe('End of the date range. Same format as date_from. Omit or null for "now".')
        .optional(),
    explicitDate: z.coerce
        .boolean()
        .nullable()
        .describe(
            'Whether the date_from and date_to should be used verbatim. Disables rounding to the start and end of period.'
        )
        .default(false)
        .optional(),
})

const AssistantStringOrBooleanValuePropertyFilterOperator = z.enum([
    'exact',
    'is_not',
    'icontains',
    'not_icontains',
    'regex',
    'not_regex',
])

const AssistantLogPropertyFilterType = z.enum(['log', 'log_attribute', 'log_resource_attribute'])

const AssistantNumericValuePropertyFilterOperator = z.enum(['exact', 'gt', 'lt'])

const AssistantArrayPropertyFilterOperator = z.enum(['exact', 'is_not'])

const AssistantDateTimePropertyFilterOperator = z.enum(['is_date_exact', 'is_date_before', 'is_date_after'])

const AssistantSetPropertyFilterOperator = z.enum(['is_set', 'is_not_set'])

const AssistantLogPropertyFilter = z.union([
    z.object({
        key: z
            .string()
            .describe(
                'The attribute key to filter on. For type "log", use "message" to filter the log body. For "log_attribute", use the attribute key (e.g. "k8s.container.name"). For "log_resource_attribute", use resource-level attributes.'
            ),
        operator: AssistantStringOrBooleanValuePropertyFilterOperator.describe(
            '`icontains` - case insensitive contains. `not_icontains` - case insensitive does not contain. `regex` - matches the regex pattern. `not_regex` - does not match the regex pattern.'
        ),
        type: AssistantLogPropertyFilterType.describe(
            '"log" filters the log body/message. "log_attribute" filters log-level attributes. "log_resource_attribute" filters resource-level attributes (e.g. k8s labels).'
        ),
        value: z
            .string()
            .describe(
                'Only use property values from the plan. If the operator is `regex` or `not_regex`, the value must be a valid ClickHouse regex pattern to match against. Otherwise, the value must be a substring that will be matched against the property value. Use the string values `true` or `false` for boolean properties.'
            ),
    }),
    z.object({
        key: z
            .string()
            .describe(
                'The attribute key to filter on. For type "log", use "message" to filter the log body. For "log_attribute", use the attribute key (e.g. "k8s.container.name"). For "log_resource_attribute", use resource-level attributes.'
            ),
        operator: AssistantNumericValuePropertyFilterOperator,
        type: AssistantLogPropertyFilterType.describe(
            '"log" filters the log body/message. "log_attribute" filters log-level attributes. "log_resource_attribute" filters resource-level attributes (e.g. k8s labels).'
        ),
        value: z.coerce.number(),
    }),
    z.object({
        key: z
            .string()
            .describe(
                'The attribute key to filter on. For type "log", use "message" to filter the log body. For "log_attribute", use the attribute key (e.g. "k8s.container.name"). For "log_resource_attribute", use resource-level attributes.'
            ),
        operator: AssistantArrayPropertyFilterOperator.describe(
            '`exact` - exact match of any of the values. `is_not` - does not match any of the values.'
        ),
        type: AssistantLogPropertyFilterType.describe(
            '"log" filters the log body/message. "log_attribute" filters log-level attributes. "log_resource_attribute" filters resource-level attributes (e.g. k8s labels).'
        ),
        value: z
            .array(z.string())
            .describe(
                'Only use property values from the plan. Always use strings as values. If you have a number, convert it to a string first. If you have a boolean, convert it to a string "true" or "false".'
            ),
    }),
    z.object({
        key: z
            .string()
            .describe(
                'The attribute key to filter on. For type "log", use "message" to filter the log body. For "log_attribute", use the attribute key (e.g. "k8s.container.name"). For "log_resource_attribute", use resource-level attributes.'
            ),
        operator: AssistantDateTimePropertyFilterOperator,
        type: AssistantLogPropertyFilterType.describe(
            '"log" filters the log body/message. "log_attribute" filters log-level attributes. "log_resource_attribute" filters resource-level attributes (e.g. k8s labels).'
        ),
        value: z.string().describe('Value must be a date in ISO 8601 format.'),
    }),
    z.object({
        key: z
            .string()
            .describe(
                'The attribute key to filter on. For type "log", use "message" to filter the log body. For "log_attribute", use the attribute key (e.g. "k8s.container.name"). For "log_resource_attribute", use resource-level attributes.'
            ),
        operator: AssistantSetPropertyFilterOperator.describe(
            "`is_set` - the property has any value. `is_not_set` - the property doesn't have a value or wasn't collected."
        ),
        type: AssistantLogPropertyFilterType.describe(
            '"log" filters the log body/message. "log_attribute" filters log-level attributes. "log_resource_attribute" filters resource-level attributes (e.g. k8s labels).'
        ),
    }),
])

const integer = z.coerce.number().int()

const LogsOrderBy = z.enum(['latest', 'earliest'])

const LogSeverityLevel = z.enum(['trace', 'debug', 'info', 'warn', 'error', 'fatal'])

const AssistantLogsQuery = z.object({
    after: z.string().describe('Cursor for pagination (from previous response nextCursor).').optional(),
    dateRange: DateRange.describe('Date range for the query.').optional(),
    filterGroup: z.array(AssistantLogPropertyFilter).describe('Property filters for the query.').default([]).optional(),
    kind: z.literal('LogsQuery').default('LogsQuery'),
    limit: integer.describe('Maximum number of results (1-1000).').optional(),
    orderBy: LogsOrderBy.describe('Order results by timestamp.').optional(),
    searchTerm: z.string().describe('Full-text search term to filter log bodies.').optional(),
    serviceNames: z.array(z.string()).describe('Filter by service names.').optional(),
    severityLevels: z.array(LogSeverityLevel).describe('Filter by severity levels.').optional(),
})

const LogsQuerySchema = AssistantLogsQuery.extend({
    dateRange: AssistantLogsQuery.shape.dateRange.default({ date_from: '-1h' }).optional(),
    limit: AssistantLogsQuery.shape.limit.default(100).optional(),
})

export const GENERATED_TOOLS: Record<string, () => ToolBase<ZodObjectAny>> = {
    'logs-list-attributes': logsListAttributes,
    'logs-list-attribute-values': logsListAttributeValues,
    'logs-query': createQueryWrapper({ name: 'logs-query', schema: LogsQuerySchema, kind: 'LogsQuery' }),
}
