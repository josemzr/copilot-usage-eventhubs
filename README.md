# Copilot payload streaming with Azure Event Hubs

A reproducible lab for inspecting server-side Copilot request/response records.
Includes a bounded Python reader and an [anonymized example payload](examples/usage-records.json).

```text
EMU Copilot -> enterprise audit stream -> Event Hubs -> private local reader
```

Infrastructure: **Standard, 1 throughput unit, 2 partitions, 1-day retention**,
a hub-scoped Send-only SAS for GitHub, and a dedicated consumer group.
No hosted applications or storage accounts.

## Requirements

* An EMU enterprise, enterprise-owner access, and the Copilot streaming public preview.
* Azure CLI with Bicep; Python 3.10+ on macOS/Linux.
* Deployment permissions and **Azure Event Hubs Data Receiver** scoped to the hub.
  Management access or successful metadata reads do not prove event-receive access.
* Network access to Event Hubs over AMQP/TLS, port 5671.

## 1. Deploy

Use a new dedicated resource group and a globally unique namespace.
Check regional availability and quota; never overwrite unrelated resources.

```bash
az login
az account set --subscription 'YOUR-SUBSCRIPTION-ID'
RG='YOUR-LAB-RESOURCE-GROUP'
NS='YOUR-UNIQUE-NAMESPACE'
HUB='copilot-usage'

az eventhubs namespace exists --name "$NS"
az group exists --name "$RG"
# Create only if the dedicated group does not exist:
az group create --name "$RG" --location swedencentral

az bicep build --file infra/main.bicep --stdout >/dev/null
az deployment group validate --resource-group "$RG" \
  --template-file infra/main.bicep --parameters namespaceName="$NS" hubName="$HUB"
az deployment group what-if --resource-group "$RG" \
  --template-file infra/main.bicep --parameters namespaceName="$NS" hubName="$HUB"
# Review the preview before deploying:
az deployment group create --resource-group "$RG" \
  --template-file infra/main.bicep --parameters namespaceName="$NS" hubName="$HUB"

az eventhubs namespace show --resource-group "$RG" --name "$NS" \
  --query '{state:provisioningState,disableLocalAuth:disableLocalAuth,sku:sku}'
az eventhubs eventhub authorization-rule show --resource-group "$RG" \
  --namespace-name "$NS" --eventhub-name "$HUB" --name github-send --query rights
```

Require `Succeeded`, **`disableLocalAuth=false`**, and rights exactly `["Send"]`.
SAS needs local authentication enabled; never give GitHub the namespace root key.
Older Bicep versions may warn that the stable `2026-01-01` API types are unavailable
locally; review ARM validation and what-if results.

## 2. Configure GitHub manually

1. In the correct EMU enterprise, enable **AI controls > Copilot > Copilot Usage Records Streaming**.
2. Under **Settings > Audit log > Log streaming**, add **Azure Event Hubs**.
   Enter the **hub name**, not the namespace, and the `github-send` connection string.
3. Click **Check endpoint**, then **Save**. Generate harmless usage with the managed account.

Retrieve the credential in a **private terminal**:

```bash
az eventhubs eventhub authorization-rule keys list --resource-group "$RG" \
  --namespace-name "$NS" --eventhub-name "$HUB" --name github-send \
  --query primaryConnectionString -o tsv
```

This prints a secret: paste it only into GitHub's credential field, never into chat,
logs, or the repository. Preserve existing enterprise streams.

## 3. Inspect privately

Use your organization's approved package index where required.

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m unittest discover -s tests -v

PRIVATE_PARENT="$HOME/copilot-private"
mkdir -m 700 "$PRIVATE_PARENT"  # once; outside all repositories/shared folders
.venv/bin/python -m consumer.cli \
  --namespace "$NS.servicebus.windows.net" --hub "$HUB" \
  --consumer-group payload-inspector --start earliest --seconds 120 \
  --output "$PRIVATE_PARENT/first-capture"
```

Each run requires a **new external directory**: directory permissions `0700`,
files `0600`; existing files and paths resolving into this checkout are rejected.

| Option | Meaning |
| --- | --- |
| `--start earliest` | Replay events still retained in the hub. |
| `--start latest` | Read new events after startup. |
| `--start 2026-01-01T12:00:00Z` | Start at an explicit UTC enqueue timestamp. |
| `--seconds` | Positive, finite duration, maximum 3600 seconds; cleanup adds a short delay. |
| `--raw` | Explicitly save sensitive bodies, with authentication/session headers redacted. |

Default output is `metadata.jsonl` and `summary.json`: counts, schema/body statuses,
timestamps, partition offsets, and allowlisted field **types**, not payload values.

With `--raw`, `raw.jsonl` preserves bodies and envelope fields but redacts
Authorization, Proxy-Authorization, Cookie, Set-Cookie, and recognized API-key/token
headers case-insensitively. Its `transport_base64` contains a normalized JSON array,
**not original transport bytes**; representation/original-encoding metadata records
the transformation. Undecodable messages or unsafe header shapes fail before writing.
Headers in the observed lab were already upstream-redacted; this also protects future captures.

**Raw captures remain private:** bodies can contain prompts, code, identities, and
embedded secrets. Header redaction and Base64 are not anonymization or encryption.
Never upload real captures or screenshots.

## What we verified

The deployed infrastructure and actual receiving were verified. One private snapshot:

| Evidence | Result |
| --- | --- |
| Messages | 27: 12 usage records, 14 audit actions, 1 synthetic Azure probe |
| Correlation | 6 request/response pairs; no duplicate event IDs in that capture |
| Outer transport | Plain UTF-8 JSON, not gzip |
| Timestamp | Epoch-ms **strings**, although GitHub documents integers |
| Bodies | 3 JSON, 2 complete SSE, 2 truncated SSE, 5 declared-encoded/unparsed |

A controlled VS Code interaction was matched by its synthetic marker in 12 complete
SSE JSON frames. `user_id` joined to audit `actor_id`; no username field appeared in
usage envelopes. **A server-side custom-agent-name field was not confirmed.**
Readable fields lacked the selected name, but the primary request declared Zstandard
and could not be reliably restored as bytes. No guessed decoding or repair was used.

The published envelope includes `type`, `user_id`, `enterprise_id`, `endpoint`,
`body`, `@timestamp`, `event_id`, `github_request_id`, and optional `truncated`.
The reader reports observed schema differences and incomplete bodies explicitly.
Truncation applies at the documented 1 MB record limit; parseable does not mean complete.

The [example payload](examples/usage-records.json) is **fully synthetic**, combining
observed envelope and supported body formats. IDs, timestamps, labels, and content
are fictional; it is not a lightly redacted real capture or evidence of an agent-name field.

## Limits and troubleshooting

* **No events:** check the saved destination, managed account, streaming scope,
  new usage, UTC window, and hub-scoped Data Receiver access. A retained backlog
  with no received events is reported as a failure, not success.
* **Endpoint authorization error:** check hub name, Send rights, connection-string
  EntityPath, and `disableLocalAuth=false`.
* **Unexpected body:** JSON, SSE, and declared-compressed content are distinct from
  outer transport encoding. Truncated or encoded-unparsed bodies stay unresolved.
* **Attribution:** compare ordinary/custom-agent interactions using harmless markers.
  Client telemetry fields are not guaranteed server-side fields.

Dedup uses `event_id`; correlation uses `github_request_id`, within each run.
There are no persistent checkpoints. Delivery is at least once, ordering is per
partition, and these counts are **not total model calls**. The reader bounds decoded
transport at 8 MiB and each identity map at 100,000 IDs. Exit `0` means capture
completed, not producer provenance; `github_flow_verified` requires manual evidence review.

This is an EMU-only public preview. Azure Government is unsupported; data-residency
Event Hubs streaming does not support enabled IP firewall rules.

## Cost and cleanup

The reserved throughput unit remains billable when the reader stops; auto-inflate
is disabled. Check [current pricing](https://azure.microsoft.com/pricing/details/event-hubs/).

Pause/remove only the lab's GitHub destination, stop the reader, and review the group:

```bash
az resource list --resource-group "$RG" -o table
az group delete --name "$RG"  # confirm manually; never delete a shared group
```

Remove separately granted lab RBAC and dispose of private captures appropriately.
If keeping the namespace, restore Entra-only access with
`az eventhubs namespace update --resource-group "$RG" --name "$NS" --disable-local-auth true`.

## References

[GitHub streaming setup](https://docs.github.com/en/enterprise-cloud@latest/admin/monitoring-activity-in-your-enterprise/reviewing-audit-logs-for-your-enterprise/streaming-the-audit-log-for-your-enterprise) |
[Published record schema](https://docs.github.com/en/enterprise-cloud@latest/copilot/reference/enterprise-administrators/agentic-audit-log-events) |
[Azure Python SDK](https://learn.microsoft.com/en-us/python/api/azure-eventhub/azure.eventhub.eventhubconsumerclient?view=azure-python)
