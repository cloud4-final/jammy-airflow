# B1 automatic virtual settlement

After a scheduled virtual dispatch completes, the publisher on `jammy-load` discovers its completed receipt. It reads ESS receipt and ACK files from the existing scheduler state and matches datacenter baseline journal events by instruction ID. B1 discovers the published receipts independently of the manual solar DAG. The Airflow schedule checks every five minutes. Each settlement uses the receipt's start and end, plus boundary SoC samples for ESS.

| Virtual resource | Existing routing key | Meter ID in the result | Archive |
| --- | --- | --- | --- |
| ESS | `ess-test-01` | `sim-meter-ess-01` | `jammy-a/raw/profile=ess/` |
| Datacenter | `dc-test-01` | `sim-meter-dc-01` | `jammy-a/raw/profile=datacenter/` |

For each required UTC partition B1 checks both A ingress lanes, seal manifests, referenced Parquet hashes, sample coverage, and the datacenter baseline's event ID and time. It writes a result once per instruction and profile. Delayed seals and incomplete evidence leave the receipt available for a later scan. The result is a virtual operating result. It is stored independently of the existing portal's published trial snapshot.

## Enable the two scheduled steps

1. Provision two Garage buckets. Give the `jammy-load` publisher list, read, and create access to the receipt bucket. Give B1 list and read access to the receipt and existing metering buckets, and list, read, and create access to the result bucket. Use the existing trusted Garage HTTPS endpoint and a dedicated identity for each role. The producer does not need the meter or result bucket.
2. On `jammy-load`, install the checkout at `~/.local/share/jammy-virtual-settlement/current` and the two `deploy/systemd/jammy-virtual-settlement-export.*` units in the virtual scheduler owner's user systemd directory. Set `B1_GARAGE_ENDPOINT`, `B1_GARAGE_REGION` and `B1_VIRTUAL_RECEIPT_BUCKET` in `~/.config/jammy-virtual-settlement/export.env`, with S3 credentials available to the service. The scheduler owner needs journal read access. After verifying the service, enable `jammy-virtual-settlement-export.timer`. The publisher reads the existing scheduler state and the system journal for `jammy-a-resource-metering.service`. Its default source lookback is two days. Use `--since <UTC time>` to republish older receipts for which the source evidence remains available.
3. Deploy the Airflow image and set `B1_VIRTUAL_RECEIPT_BUCKET` and `B1_VIRTUAL_RESULT_BUCKET` on the scheduler and DAG processor, alongside the existing Garage configuration and `B1_GARAGE_BUCKET`. Unpause `b1_virtual_settlement` after verifying access. Receipt and result keys are `virtual-settlement/v1/tenant-demo/<UTC end date>/<profile>/<instruction ID>.json`.
4. Verify one completed instruction per resource. Before its required archives are closed, the task should log `waiting_for_archive_hour` or `virtual_seals_pending`. When the evidence verifies, the task should log `saved` and create one result object. A repeat should leave the object unchanged. Logs with `blocked_*` or missing evidence indicate work that needs investigation. Pause the DAG and stop the publisher timer to stop new processing.

The virtual archive contract uses 15-second samples. Duration must be a multiple of 15 seconds. The existing scheduler can accept other durations, which the publisher logs as unsupported for this calculation. The initial implementation supports Site A virtual metering.

### Pull through the existing A-host route

If the virtual scheduler has no Garage route, install the exporter on the scheduler host and allow its read-only `--stdout` command through a dedicated SSH key. The relay account should allow the key only to relay TCP bytes to the scheduler SSH port. Pin both SSH host keys and deny interactive shells, forwarding, and agent access for the key. Mount the Airflow SSH client configuration and key as a Kubernetes Secret and set `B1_VIRTUAL_RECEIPT_SSH_CONFIG` to the config path. The config provides the `jammy-virtual-receipts` host alias. The DAG then fetches data from the scheduler at each run, writes receipts under the virtual prefix of the configured receipt bucket, and settles from the same Garage sources described above. The scheduler host needs no Garage credentials in this mode. On a relay failure, an Airflow task reports the error after checking receipts already in Garage.

### Relay from the JAMMY operations machine

When the A/B SSH path is unavailable, an operations machine with approved access to both sites can run `scripts/relay-virtual-receipts.py` every five minutes. The relay invokes the virtual scheduler's read-only export over its existing Tailscale SSH session and streams the JSON to the B1 scheduler, which uses its existing Garage credentials. The relay keeps no local receipt data and does not copy or store Garage credentials. Use the existing scoped B1 Kubernetes connection and its pinned SSH hosts. On macOS, run it as a user LaunchAgent with `StartInterval=300` and `RunAtLoad=true`. The operating machine must remain signed in, awake and connected. Airflow will still settle receipts already in Garage during an outage.
