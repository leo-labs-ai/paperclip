import { heartbeatRuns } from "@paperclipai/db";
import { sql } from "drizzle-orm";

const recoveryResultKeys = [
  "errorFamily", "workspaceValidation", "configurationIncomplete",
  "cancelledByActorType", "retryNotBefore", "transientRetryNotBefore",
  "providerQuotaRetryNotBefore", "finalizationReasonCode",
] as const;

const RECOVERY_OUTPUT_HEAD_TAIL_CHARS = 4_096;
const RECOVERY_OUTPUT_MAX_CHARS = RECOVERY_OUTPUT_HEAD_TAIL_CHARS * 2;

const boundedOutputField = (field: "stdout" | "stderr") => sql`
  case
    when jsonb_typeof(${heartbeatRuns.resultJson} -> ${field}) = 'string'
      and length(${heartbeatRuns.resultJson} ->> ${field}) > ${RECOVERY_OUTPUT_MAX_CHARS}
    then to_jsonb(
      left(${heartbeatRuns.resultJson} ->> ${field}, ${RECOVERY_OUTPUT_HEAD_TAIL_CHARS})
      || chr(10) || '...' || chr(10)
      || right(${heartbeatRuns.resultJson} ->> ${field}, ${RECOVERY_OUTPUT_HEAD_TAIL_CHARS})
    )
    else null
  end
`;

export const recoveryRunResultColumn = sql<Record<string, unknown> | null>`
  case
    when ${heartbeatRuns.resultJson} is null then null
    when ${heartbeatRuns.errorCode} in ('adapter_failed', 'provider_quota', 'configuration_incomplete')
      then ${heartbeatRuns.resultJson}
    else (
      select coalesce(jsonb_object_agg(field.key, field.value), '{}'::jsonb)
      from jsonb_each(case when jsonb_typeof(${heartbeatRuns.resultJson}) = 'object'
        then ${heartbeatRuns.resultJson} else '{}'::jsonb end) as field(key, value)
      where field.key in (${sql.join(recoveryResultKeys.map(key => sql`${key}`), sql`, `)})
    )
  end
`;

/**
 * Bounded projection for recovery failure classification queries. Preserves
 * arbitrary provider error fields and short stdout/stderr verbatim, while
 * trimming oversized stdout/stderr strings to head + tail windows so
 * classification never transfers or stringifies multi-megabyte log blobs.
 */
export const recoveryClassificationResultColumn = sql<Record<string, unknown> | null>`
  case
    when ${heartbeatRuns.resultJson} is null then null
    when ${heartbeatRuns.errorCode} in ('adapter_failed', 'provider_quota', 'configuration_incomplete')
      then case
        when jsonb_typeof(${heartbeatRuns.resultJson}) = 'object'
          then coalesce(
            jsonb_set_lax(
              jsonb_set_lax(
                ${heartbeatRuns.resultJson},
                '{stdout}', ${boundedOutputField("stdout")}, false, 'return_target'
              ),
              '{stderr}', ${boundedOutputField("stderr")}, false, 'return_target'
            ),
            ${heartbeatRuns.resultJson}
          )
        else ${heartbeatRuns.resultJson}
      end
    else (
      select coalesce(jsonb_object_agg(field.key, field.value), '{}'::jsonb)
      from jsonb_each(case when jsonb_typeof(${heartbeatRuns.resultJson}) = 'object'
        then ${heartbeatRuns.resultJson} else '{}'::jsonb end) as field(key, value)
      where field.key in (${sql.join(recoveryResultKeys.map(key => sql`${key}`), sql`, `)})
    )
  end
`;
