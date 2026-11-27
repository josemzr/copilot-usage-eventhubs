# Copilot usage records streaming to Azure Event Hubs

A small, reproducible lab for inspecting **server-side Copilot API usage records**
streamed by a GitHub Enterprise Managed Users (EMU) enterprise. It provisions
Azure Event Hubs and runs a bounded local Python receiver. It does not deploy
an application, storage account, or dashboard, and does not configure GitHub automatically.

**Sensitive data warning:** usage bodies may contain prompts, source code, tool
arguments, and responses. The public repository contains only code, instructions,
and synthetic tests. Never commit captures, credentials, screenshots, or identities.
Review your organization's consent, access, retention, and residency requirements
before enabling this feature.

## Architecture

```text
EMU Copilot activity
    -> Copilot Usage Records Streaming policy
    -> enterprise audit-log stream (Azure Event Hubs destination)
    -> hub-scoped Send-only SAS
    -> Event Hubs Standard, 1 throughput unit, 2 partitions, 1-day retention
    -> local Azure CLI / Entra receiver, dedicated consumer group
    -> private metadata summary; sensitive raw transport only with --raw
```

Audit events and usage records can share the destination. Ordinary audit actions,
agent session audit events, and Copilot API request/response records are different
things. Do not count all Event Hubs messages as model calls.

## Prerequisites

* An EMU enterprise on GitHub.com or GitHub Enterprise Cloud with data residency,
  an enterprise owner, and access to the public-preview streaming policy.
* Azure CLI with Bicep, Python 3.10+ on macOS/Linux (POSIX file permissions), and an Azure subscription that allows
  Event Hubs Standard in the chosen region.
* Permission to deploy the resources, retrieve the hub-scoped Send policy for
  GitHub, and receive Event Hubs data. For least-privilege local access, use
  **Azure Event Hubs Data Receiver** scoped to the hub.
* Network access to Azure sign-in and Event Hubs over AMQP/TLS (port 5671).

Azure management access alone must not be assumed to grant data-plane receiving.
The CLI performs an explicit SDK partition-list operation before receiving.
It also reads partition properties to record retained backlog. These metadata
operations do **not prove authorization to receive actual event bodies**.
It does **not** create RBAC assignments or fall back to shared keys.

## Reproducible deployment

Use a dedicated resource group and a new, globally unique namespace. The template
uses the stable `2026-01-01` resource API rather than a preview API. Older Bicep
versions may report BCP081 (local resource types unavailable); ARM validation and
what-if still validate the template against Azure. Review all warnings.

Replace the placeholders; do not paste real identifiers into repository files:

```bash
az login
az account set --subscription 'YOUR-SUBSCRIPTION-ID'
RG='YOUR-DEDICATED-LAB-RESOURCE-GROUP'
NS='YOUR-GLOBALLY-UNIQUE-NAMESPACE'
LOCATION='swedencentral'
HUB='copilot-usage'

az provider show --namespace Microsoft.EventHub \
  --query 'resourceTypes[?resourceType==`namespaces`].locations' -o json
az policy assignment list -o table
az eventhubs namespace exists --name "$NS"
az group exists --name "$RG"
```

Check inherited policy constraints, provider registration, regional availability,
and quota before proceeding. Do not overwrite someone else's namespace. If the
resource group does not exist, create it:

```bash
az group create --name "$RG" --location "$LOCATION"
az bicep build --file infra/main.bicep --stdout >/dev/null
az deployment group validate --resource-group "$RG" \
  --template-file infra/main.bicep --parameters namespaceName="$NS" hubName="$HUB"
az deployment group what-if --resource-group "$RG" \
  --template-file infra/main.bicep --parameters namespaceName="$NS" hubName="$HUB"
```

Proceed only if the preview contains the intended lab resources. The template
does not assign RBAC or create a Listen policy. Incremental deployment preserves
unrelated resources, but can update matching names: inspect any proposed update.

```bash
az deployment group create --name copilot-streaming-lab --resource-group "$RG" \
  --template-file infra/main.bicep --parameters namespaceName="$NS" hubName="$HUB"
az eventhubs namespace show --resource-group "$RG" --name "$NS" \
  --query '{state:provisioningState,sku:sku,location:location,disableLocalAuth:disableLocalAuth}'
az eventhubs eventhub show --resource-group "$RG" --namespace-name "$NS" \
  --name "$HUB" --query '{status:status,retentionDays:messageRetentionInDays,partitions:partitionCount}'
az eventhubs eventhub authorization-rule show --resource-group "$RG" \
  --namespace-name "$NS" --eventhub-name "$HUB" --name github-send \
  --query '{name:name,rights:rights}'
```

The expected policy rights are exactly `["Send"]`. Never give GitHub the namespace
root management key. Public network access and local authentication are enabled
because this integration uses SAS. This is an authenticated lab endpoint, not
anonymous access. Restrict access according to GitHub's current networking
documentation; Azure Government is unsupported, and data-residency Event Hubs
streaming does not support enabled IP firewall rules.

**Read back `disableLocalAuth` and require `false` before using SAS.** An inherited
Azure Policy with a Modify effect can rewrite the template's explicit `false` to
`true` while ARM deployment and subsequent updates still report success. What-if
alone is not sufficient evidence of the final property value. Do not broaden SAS
rights to fix this: disabling local authentication invalidates Send, Listen, and
Manage SAS alike.

```bash
test "$(az eventhubs namespace show --resource-group "$RG" --name "$NS" \
  --query disableLocalAuth -o tsv)" = false || {
  echo 'STOP: local SAS authentication is disabled; consult the policy administrator.' >&2
  exit 1
}
```

If it is enforced, ask the Azure governance owner to inspect **inherited
management-group assignments**, not just subscription assignments. A lab exception,
if approved, should target only the namespace and the specific initiative reference,
with an explicit expiry. Do not disable governance globally, add policy-bypass
tags, or create broad exceptions automatically. After an authorized exception,
apply the intended property and read it back:

```bash
az eventhubs namespace update --resource-group "$RG" --name "$NS" \
  --disable-local-auth false --query disableLocalAuth
```

Expiry removes the exception's protection, not necessarily the previously
configured setting. It does **not revoke SAS keys or guarantee automatic
disablement**: future policy evaluation/remediation or writes can disable SAS again.
Plan removal or renewal explicitly with the governance owner, and coordinate the
GitHub stream.

## Manual GitHub setup

1. Open the **correct EMU enterprise**, not a personal account or unrelated enterprise.
2. Under **AI controls > Copilot > Billing & usage**, enable
   **Copilot Usage Records Streaming** for the intended scope (for this lab,
   enabled everywhere). This is not the separate Usage Records API policy.
3. Under **Settings > Audit log > Log streaming**, configure an **Azure Event Hubs**
   stream. Preserve any existing enterprise destinations.
4. Enter the **hub name** (`copilot-usage` by default), not the namespace name,
   and the primary connection string of the hub-scoped `github-send` policy.
5. Click **Check endpoint**, then **Save** after a successful check.
6. Generate new, harmless Copilot usage while signed into the managed enterprise
   account. Record the test time in UTC privately.

Retrieve the connection string in a **private terminal**, not in chat or a shared
terminal recording:

```bash
az eventhubs eventhub authorization-rule keys list --resource-group "$RG" \
  --namespace-name "$NS" --eventhub-name "$HUB" --name github-send \
  --query primaryConnectionString -o tsv
```

This command prints a secret. Paste it only into GitHub's credential field.
Do not log it, check it into a file, or send its value to an assistant.
Rotate the policy keys if exposed, coordinating the updated GitHub credential.

## Private receiving

```bash
python3 -m venv .venv
# Use your organization's approved Python package index where required.
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m unittest discover -s tests -v
```

The development validation used `azure-eventhub 5.15.1` and `azure-identity 1.27.0`.
The requirements permit compatible updates; record your installed versions when
reproducing results.

Choose an existing parent directory **outside the checkout**. Each invocation
requires a new output directory, created with permissions `0700`; output files
are exclusively created with permissions `0600`. Repository paths, including
symlink paths resolving into the checkout, are rejected. Do not place captures
in another Git repository or a synchronized/shared folder either.

```bash
PRIVATE_PARENT="$HOME/copilot-private"
mkdir -m 700 "$PRIVATE_PARENT"  # once; use an appropriately protected existing parent
.venv/bin/python -m consumer.cli \
  --namespace "$NS.servicebus.windows.net" --hub "$HUB" \
  --consumer-group payload-inspector \
  --start earliest --seconds 120 \
  --output "$PRIVATE_PARENT/first-capture"
```

`--start` is mandatory:

| Value | Behavior |
| --- | --- |
| `earliest` | Replay the earliest events still retained in the hub. |
| `latest` | Read new events, not existing backlog. Allow time for startup before generating usage. |
| `2026-01-01T12:00:00Z` | Start at an explicit UTC enqueue timestamp, within retention. |

`--seconds` must be finite, positive, and at most 3600. Startup is included in the
capture budget; SDK cancellation and connection cleanup can add a short shutdown
delay. A failed or timed-out connection preflight is a failure, not a successful
empty capture. If `earliest` observes a nonempty partition snapshot but receives
zero messages, it reports `retained_backlog_not_observed` as a failure; investigate
data-plane access and timing rather than claiming success. There is no persistent
checkpoint store: each run uses its explicit
start position. Run one inspector per consumer group for a simple experiment.

The default writes `metadata.jsonl` and `summary.json`, containing counts, schema
issues, body parse statuses, partition backlog snapshots, and SDK
partition/sequence/offset/enqueue metadata.
It emits only **types and presence** for a small allowlist of possible body fields,
not their values or arbitrary field names. Enqueue age measures delay since Azure
enqueue, not end-to-end GitHub delivery latency or model latency.

Only add **`--raw` explicitly** when authorized to inspect sensitive bodies:

```bash
.venv/bin/python -m consumer.cli \
  --namespace "$NS.servicebus.windows.net" --hub "$HUB" \
  --start earliest --seconds 120 --raw \
  --output "$PRIVATE_PARENT/authorized-raw-capture"
```

`raw.jsonl` holds original EventData bytes as `transport_base64`, with SDK metadata.
Base64 is **not encryption or redaction**. Inspect it locally with an authorized
JSON tool. Do not paste bodies into issues, chat, screenshots, or external tools.
Raw writes include audit events and request headers too; an `Authorization` field
was observed, so treat the entire raw capture as potentially credential-bearing.
The default summary never emits header values other than recognized content-encoding
labels. Securely dispose of local captures according
to your organization's policy; permissions alone do not provide encryption at rest.

The decoder accepts UTF-8 JSON objects, object arrays, NDJSON, and gzip by magic
bytes. It rejects invalid records rather than skipping them. It bounds transport
and decompressed size at 8 MiB. GitHub's general documentation mentions compressed
files; that does **not** establish that individual Event Hubs messages use gzip.
Record the actual observed transport separately.

Exit `0` means the bounded run completed without transport/SDK/storage failures,
not that Copilot streaming or custom-agent attribution works. Body and envelope
schema issues remain explicitly visible in the report even when exit status is
zero. Exit `1` reports capture failure, `2` configuration/output/dependency failure,
and `130` interruption. SDK diagnostics use exception classes, not potentially
secret-bearing exception messages.

## Published schema versus observed fields

GitHub publishes this envelope, **not a fixed schema for everything inside `body`**:

| Field | Published type / meaning |
| --- | --- |
| `type` | `request` or `response` |
| `user_id`, `enterprise_id` | Integer identifiers; keep private |
| `endpoint` | Copilot API endpoint |
| `body` | JSON-encoded string |
| `@timestamp` | Integer Unix epoch milliseconds |
| `truncated` | Optional Boolean; true when trimmed to the 1 MB document size limit |
| `event_id` | Identifier for one streamed record |
| `github_request_id` | Request identifier used for correlation |

Body status is reported as parsed, malformed, non-string/missing, or
truncated-parseable/truncated-malformed/truncated-non-string. A parseable trimmed
body is still incomplete. Absence of `truncated` means false according to the
published schema; malformed Boolean types are reported as schema issues.

The observed Event Hubs envelopes used **13-digit epoch-millisecond strings** for
`@timestamp`, not the published integer type. The reader preserves raw data,
reports the schema mismatch and original type, and converts recognized numeric
timestamps to UTC in metadata; it does not silently coerce the original envelope.

Observed bodies also differed from the simple JSON-body expectation:

* Complete response bodies sometimes contained **SSE** (`event:` / `data:`).
  The reader reports JSON data-frame counts as `sse_parsed` or `sse_malformed`;
  truncated variants stay explicitly marked incomplete, even if some frames parse.
* Several request headers declared **`Content-Encoding: zstd`**, while their recorded
  body strings were not directly JSON-decodable. The reader reports `encoded_unparsed`
  (or its truncated variant), not a successfully decompressed payload.
* For the controlled primary request, strict Latin-1 byte restoration failed
  because the string contained non-Latin-1 codepoints, and its restorable prefix
  lacked the Zstandard magic bytes. UTF-8 re-encoding also failed a bounded
  Zstandard probe. No Unicode replacement characters were observed, but that alone
  does not establish byte fidelity. The body encoding remains unresolved; no
  guessed conversion or silent repair is used.

These **body-field formats are separate from EventData transport encoding**.
The observed outer Event Hubs messages were plain UTF-8 JSON, not gzip.

Deduplication uses `event_id` within this bounded run; inconsistent duplicates are
reported separately. Records without IDs cannot be reliably deduplicated.
Correlation uses `github_request_id` regardless of arrival order and counts IDs
with both types, request-only, response-only, or multiple same-type records.
These are **not total model calls**. Capture windows, truncation, delivery retries,
multiple endpoints, missing identifiers, and shared audit traffic affect interpretation.
The in-memory dedup and correlation maps each stop explicitly at 100,000 IDs rather
than silently evicting history.

### Custom-agent comparison

The published envelope does not guarantee a custom-agent name. Client-side
telemetry fields such as `copilot_chat.mode_name` must not be assumed to appear
in a server-side usage body.

Use a disposable, synthetic repository and two distinct harmless interactions:
one without a custom agent, one selecting an explicitly named custom agent in
a supported client. Record client version, selection, and UTC windows privately.
Use the same simple prompt (for example, asking for a greeting), no real code or
credentials. Inspect the request and response bodies locally if authorized.

Compare actual body paths and values, not just the envelope or an assumed field.
The default allowlist (`model`, `messages`, `tools`, `agent`, `agent_name`,
`mode_name`) is a diagnostic convenience, **not a schema guarantee**. An absent
allowlisted field does not prove no agent information exists elsewhere; a present
string does not establish that it identifies the selected agent. Preserve only a
sanitized finding stating the observed field path, type, and whether it actually
distinguished the two interactions.

### Empirical validation

Infrastructure was deployed in Sweden Central and its Standard capacity 1,
two partitions, one-day retention, and Send-only hub policy were read back.
ARM validate and what-if succeeded. An explicit Azure CLI credential SDK
partition-list preflight and bounded earliest receive succeeded. The initial
receive contained **zero messages**. Local tests cover parser, correlation,
privacy, and deadline behavior with synthetic data.

The initial deployment's explicit local-auth setting was overridden by an inherited
Modify policy. This was confirmed by the deployed template, authoritative ARM
readback, and the policy rule. Entra preflight succeeded while SAS SDK/REST probes
failed authentication. After a separately approved, temporary namespace-only
exception for that single policy reference, `disableLocalAuth=false` persisted.
The unchanged Send-only credential then passed SDK producer metadata access and
sent an explicitly synthetic transport probe. This verifies Azure sending, **not
GitHub-origin usage records**.

The first receiver run after that probe still received no events despite a retained
synthetic event in partition metadata. After an explicitly approved **hub-only Data
Receiver grant** for the local Azure CLI user, actual receiving succeeded. This
sequence does not make silence or metadata access a definitive authorization test;
verify actual receiving instead of inferring it from an inherited management role.

The enterprise owner manually passed GitHub's endpoint check, saved the destination,
and generated harmless test usage. A later bounded earliest capture contained:

| Observation | Result |
| --- | --- |
| Event Hubs messages / decoded records | 27 / 27 |
| Usage records | 12: 6 requests and 6 responses |
| Correlated request IDs with both types | 6 |
| Other records | 14 audit actions and 1 explicit Azure synthetic transport probe |
| Duplicate event IDs | 0 in this capture |
| Body formats | 5 declared-encoded/unparsed, 3 JSON-parsed, 2 complete SSE, 2 truncated SSE with malformed frames |
| Timestamp type | All 12 usage records had epoch-ms strings rather than integers |

**Controlled VS Code delivery was confirmed**: a selected synthetic custom agent
returned a known marker, found by reconstructing only text/content fields from
12 complete, nontruncated SSE JSON frames in its paired response. The primary
records' timestamps were `10:40:58.505Z` (request) and `10:40:58.391Z` (response)
on 2026-11-27. Their inversion means they must not be subtracted as model
latency. A following plain-JSON auxiliary request at `10:40:59.973Z` also contained
the marker, with a response at `10:40:59.991Z`; it is not another proven user interaction.

**User correlation was confirmed within this capture**: each pair used a consistent
`user_id`, and that identifier joined to `actor_id` in audit records with one
consistent actor/login. No username field was present in the usage envelope.
Keep the actual identifiers and login private; this observation is not a promise
that every stream always supplies a joinable audit event.

**Server-side custom-agent naming remains unresolved.** The selected agent's name
was not found in readable bodies, reconstructed SSE text, or inspected
non-Authorization request headers. The compressed primary request was not decoded,
so this is not proof the name is absent from all underlying payloads. User-confirmed
agent selection plus the marker establishes the controlled interaction, not a
dedicated server-side agent-name field.

Earlier GitHub.com usage, the controlled VS Code interaction, auxiliary requests,
ordinary audit actions, and the Azure synthetic transport probe are deliberately
not conflated. A synthetic send or endpoint check alone would not confirm Copilot
delivery. The receiver continues to report `github_flow_verified: false` because
producer provenance and controlled-marker matching are **manual evidence review**,
not an assertion it can make from arbitrary received bytes.

## Troubleshooting and limits

| Symptom | Check |
| --- | --- |
| Zero events, preflight passed | Confirm the destination is saved, policy scope, correct managed account, new usage, UTC window, and retention; retry with `earliest`. |
| Endpoint check fails | Hub name versus namespace, hub-scoped Send rights, connection string's EntityPath, TLS/network restrictions, and correct enterprise. Verify `disableLocalAuth=false`; an inherited Modify policy can override it. |
| SDK authentication/authorization failure | `az login` in the intended tenant, hub-scoped Data Receiver access, RBAC propagation, and AMQP network access. Ask an authorized administrator; the CLI does not grant permissions. |
| Only ordinary audit events | Destination may work but Copilot streaming policy/account/test usage may not. |
| Invalid JSON/gzip or unexpected envelope | Keep failure counts; inspect authorized raw transport locally. Do not assume storage-file encoding applies to Event Hubs. |
| Missing response or unmatched request | Delivery/capture timing, retention, truncation, duplicate IDs, or unsupported behavior; do not invent correlations. |
| No agent name | Inspect actual body schema; published envelope promises no agent-name field. |
| Output rejected | Use a new directory with an existing external parent. Existing directories/files are intentionally not overwritten. |

This is an EMU-only public preview and may change. GitHub documents at-least-once
delivery, so duplicates are expected. Ordering is per Event Hubs partition, not
global; sequence numbers and offsets are partition-specific. Event Hubs retention
is only one day here; neither it nor `earliest` reconstructs usage before the stream
was enabled. Do not apply general audit-stream buffering guarantees to usage records
without verifying the service's current behavior.

## Cost and manual cleanup

The Standard namespace reserves **one throughput unit** even when the local reader
is stopped. Ingress and other applicable Event Hubs charges can apply. Auto-inflate
is disabled; there are no hosted compute or capture-storage resources in this
template. Check [current Event Hubs pricing](https://azure.microsoft.com/pricing/details/event-hubs/)
for the subscription, region, currency, and agreement; this lab does not promise
a fixed price or free tier.

Pause or remove **only this lab's GitHub destination** before deleting Azure
resources, preserving unrelated streams. Stop the receiver. Review the group before
deletion; delete it only if it contains exclusively this disposable lab:

```bash
az resource list --resource-group "$RG" -o table
az group delete --name "$RG"  # manual confirmation required
```

If retaining the namespace instead, explicitly restore Entra-only authentication
and remove the approved exception; do not rely on its expiry:

```bash
az eventhubs namespace update --resource-group "$RG" --name "$NS" \
  --disable-local-auth true --query disableLocalAuth
# Confirm true, then remove only the approved namespace exception if one exists:
NS_ID="$(az eventhubs namespace show --resource-group "$RG" --name "$NS" --query id -o tsv)"
az policy exemption delete --scope "$NS_ID" --name 'YOUR-APPROVED-LAB-EXEMPTION-NAME'
```

Remove any separately granted lab RBAC assignments or approved temporary namespace
policy exceptions, and dispose of private captures
according to policy. Do not delete a shared resource group.

## References

* [GitHub enterprise audit-log streaming and Azure Event Hubs setup](https://docs.github.com/en/enterprise-cloud@latest/admin/monitoring-activity-in-your-enterprise/reviewing-audit-logs-for-your-enterprise/streaming-the-audit-log-for-your-enterprise)
* [Published Copilot usage record schema](https://docs.github.com/en/enterprise-cloud@latest/copilot/reference/enterprise-administrators/agentic-audit-log-events)
* [Azure Python EventHubConsumerClient](https://learn.microsoft.com/en-us/python/api/azure-eventhub/azure.eventhub.eventhubconsumerclient?view=azure-python)
* [Azure CLI credential](https://learn.microsoft.com/en-us/python/api/azure-identity/azure.identity.aio.azureclicredential?view=azure-python)
* [Azure Event Hubs RBAC](https://learn.microsoft.com/en-us/azure/event-hubs/authorize-access-azure-active-directory)
* [Event Hubs Bicep resource reference](https://learn.microsoft.com/en-us/azure/templates/microsoft.eventhub/2026-01-01/namespaces/eventhubs)
