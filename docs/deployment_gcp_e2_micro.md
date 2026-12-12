# GCP Always-Free `e2-micro` Deployment

This deployment uses a single stateful Compute Engine VM (Option A). Always-Free
eligibility can change; confirm current terms and billing before provisioning.

## Provision the VM

1. In the Google Cloud Console, select the intended project and link an active
   billing account. Open **Billing → Reports** and **Billing → Budgets & alerts**
   before creating resources.
2. Create a budget for the project immediately. Set a `$0` or otherwise very
   low amount and enable email alerts at the earliest available thresholds.
   Budgets notify; they do not automatically cap spending.
3. Go to **Compute Engine → VM instances → Create instance**:
   - Choose exactly one eligible region: `us-west1` (Oregon), `us-central1`
     (Iowa), or `us-east1` (South Carolina).
   - Select machine type **`e2-micro`**, non-preemptible.
   - Select a Debian or Ubuntu image.
   - Use a **standard persistent disk (`pd-standard`) of 30 GB or less**. Do
     not choose SSD or Balanced persistent disk.
   - Avoid additional disks, GPUs, premium images, and unnecessary network or
     storage resources.
   - Enable an external IPv4 only if required for access. Review IPv4 pricing
     and eligibility in the current GCP pricing/free-tier pages.
4. In **VPC network → Firewall**, add ingress rules for TCP `22`, `80`, and
   `443` only. Restrict SSH (`22`) to your current public IP where practical.
   Do not expose port `8000`; Compose binds it to localhost.
5. Connect over SSH and install the repository or deployment bundle under
   `/opt/dark-store-sim`. Run the bootstrap from the repository root:

   ```bash
   sudo bash deploy/vm-bootstrap.sh
   ```

   The script is idempotent and configures a 2 GB swap file, Docker Engine,
   Compose plugin, `/data`, and UFW for SSH/HTTP/HTTPS. Check GCP firewall rules
   as well; UFW does not replace the VPC firewall.
6. Configure the GitHub repository secrets `VM_HOST`, `VM_USER`, and
   `VM_SSH_KEY` for automated deployments. Ensure the VM can authenticate to
   GHCR for the package visibility selected by the repository. The deploy
   workflow skips the VM rollout when any SSH secret is missing.

## Verify billing and external IPv4

During the first 24 hours, open **Billing → Reports**, filter by project and
Compute Engine, and inspect network/IP-related SKUs and persistent-disk usage.
The treatment and price of ephemeral and static external IPv4 addresses can
change; do not assume an address is free. If an IPv4 charge appears, compare
the current pricing and free-tier terms, then release an unnecessary address
or switch to a suitable IPv6/DNS setup. Keep the low-threshold budget alerts
enabled and check actual charges again after deployment.

## Deploy and smoke test

After the first image is published, deploy the Compose file and Caddyfile to
`/opt/dark-store-sim` and set `IMAGE` to a GHCR tag:

```bash
cd /opt/dark-store-sim
DARK_STORE_IMAGE=ghcr.io/OWNER/REPOSITORY:main docker compose -f docker-compose.yml pull
DARK_STORE_IMAGE=ghcr.io/OWNER/REPOSITORY:main docker compose -f docker-compose.yml up -d
docker compose -f docker-compose.yml ps
docker compose -f docker-compose.yml logs --tail=100 dark-store-sim caddy
```

From the VM, verify the local API and static assets:

```bash
curl --fail http://127.0.0.1:8000/health
curl --fail http://127.0.0.1:8000/ | head
curl --fail http://127.0.0.1:8000/styles.css -o /dev/null
curl --fail http://127.0.0.1:8000/app.js -o /dev/null
curl --fail http://127.0.0.1/api/sim/state
```

When DNS and a domain are configured, change the Caddy site label from `:80`
to the domain name, allow TCP `80`/`443` through both firewalls, then run
`docker compose up -d caddy`. Check `https://YOUR_DOMAIN/health` and the root
page externally.

Run a short functional check using the API:

```bash
curl --fail -X POST http://127.0.0.1:8000/api/sim/start \
  -H 'Content-Type: application/json' -d '{"seed":42,"time_scale":1}'
curl --fail -X POST http://127.0.0.1:8000/api/sim/step \
  -H 'Content-Type: application/json' -d '{"max_events":50}'
curl --fail http://127.0.0.1:8000/api/inventory
curl --fail http://127.0.0.1:8000/api/orders
curl --fail http://127.0.0.1:8000/api/restocks
curl --fail http://127.0.0.1:8000/api/analytics/kpis
curl --fail http://127.0.0.1:8000/api/analytics/heatmap
```

The API container is limited to 512 MB and one Uvicorn worker; Caddy is limited
to 128 MB. Parquet exports are chunked. Keep an eye on `docker stats`, swap use,
disk usage, health status, and GCP billing reports.

## Roll back

Keep the previous image tag available in GHCR. Set `IMAGE` back to that tag and
recreate only the application service:

```bash
cd /opt/dark-store-sim
DARK_STORE_IMAGE=ghcr.io/OWNER/REPOSITORY:PREVIOUS_TAG docker compose -f docker-compose.yml pull dark-store-sim
DARK_STORE_IMAGE=ghcr.io/OWNER/REPOSITORY:PREVIOUS_TAG docker compose -f docker-compose.yml up -d dark-store-sim
docker compose -f docker-compose.yml ps
curl --fail http://127.0.0.1:8000/health
```

The persistent `sim_data` volume is retained across image rollbacks. Do not
delete volumes as part of a rollback. If the new version has migrated or
corrupted application data, stop the service and restore `/data` from a
separately maintained backup before restarting; the VM disk alone is not a
backup. Record deployment issues and decisions in `DECISIONS.md`.
