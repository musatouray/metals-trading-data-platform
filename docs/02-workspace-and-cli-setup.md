# 02 — Workspace & CLI Setup (CORE)

## Objective

Install and authenticate the **Fabric CLI (`fab`)**, then create the workspace and core items the platform needs: the `Metals-Dev` workspace, the **schema-enabled** lakehouse `lh_metals` (with `bronze` and `silver` schemas), and the warehouse `wh_metals`. This is the Fabric-side foundation everything else builds on.

## JD requirements satisfied

- *Design and implement enterprise data solutions using Microsoft Fabric, OneLake, and Lakehouse architecture* → the OneLake lakehouse + warehouse are created here.
- *Support deployment across Dev/Test/Prod using Fabric Workspaces* → `Metals-Dev` is the first of the three workspaces (Test/Prod added in guide 11).
- *Understanding of DevOps practices* → infrastructure-as-scripts via the CLI, not click-ops.

## Prerequisites

- A **Fabric trial (F64)** enabled on your tenant (or any Fabric capacity). Start a trial at app.fabric.microsoft.com → account manager → *Start trial* if you don't have one.
- **`uv`** installed (`winget install uv`).
- PowerShell (Windows).

## Steps

### 1. Install and update the Fabric CLI

```powershell
uv tool install ms-fabric-cli
# later, to update:
uv tool upgrade ms-fabric-cli
fab --version
```

### 2. Authenticate

```powershell
fab auth login
fab auth status
```

`fab auth login` opens a browser for interactive sign-in. `fab auth status` should show your signed-in identity and tenant. (For unattended/CI runs you'd use a service principal — see guide 11.)

### 3. Discover your trial capacity name

```powershell
fab ls .capacities
```

Note the name of your **Trial** capacity (often like `Trial-XXXXXXXX`). You'll pass it to the setup script.

### 4. Run the setup script

From the repo root:

```powershell
pwsh fabric/cli/01_create_workspace_items.ps1
```

It will: check auth, list capacities, prompt you for the capacity name, then create the workspace, the **schema-enabled** lakehouse, and the warehouse — skipping anything that already exists. Under the hood:

- Workspace: `fab mkdir "Metals-Dev.Workspace" -P capacityname=<yourCapacity>`
- Lakehouse (schema-enabled): `fab api -X post "workspaces/<id>/items"` with `creationPayload.enableSchemas = true` (the `fab mkdir` shortcut can't set that flag).
- Warehouse: `fab mkdir "Metals-Dev.Workspace/wh_metals.Warehouse"`

> **Why schema-enabled?** A schema-enabled lakehouse lets us organise tables into `bronze` and `silver` schemas inside a single lakehouse (`lh_metals`), giving one SQL analytics endpoint and simpler shortcuts — instead of spinning up separate lakehouses per layer. See guide 00 for the trade-off.

### 5. Verify

```powershell
fab ls "Metals-Dev.Workspace" -l
fab exists "Metals-Dev.Workspace/lh_metals.Lakehouse"
fab exists "Metals-Dev.Workspace/wh_metals.Warehouse"
```

## Verification checkpoint

- `fab ls "Metals-Dev.Workspace" -l` lists `lh_metals` (Lakehouse) and `wh_metals` (Warehouse).
- Opening `lh_metals` in the portal (`fab open "Metals-Dev.Workspace/lh_metals.Lakehouse"`) shows a **schema-enabled** lakehouse (Tables node allows schemas). The `bronze`/`silver` schemas are created automatically when the first tables land there in guides 03–04.

## Troubleshooting

- **`fab: command not found`** → `uv tool install ms-fabric-cli` didn't add it to PATH; open a new terminal, or run `uv tool update-shell`.
- **`capacityname` invalid** → run `fab ls .capacities` again and copy the exact name; use `none` to create on shared capacity and `fab assign .capacities/<cap>.Capacity -W "Metals-Dev.Workspace" -f` afterward.
- **`enableSchemas` not honored** → ensure `fab` is current (`uv tool upgrade ms-fabric-cli`); schema-enabled lakehouses require a recent CLI/tenant. If your tenant lacks the feature, fall back to a standard lakehouse and use `bronze_`/`silver_` table-name prefixes instead (note this in your interview answer).
- **403 on the API call** → your account needs at least Contributor on the capacity/workspace; confirm with `fab auth status`.

## Interview talking points

- **"How do you provision Fabric — portal or code?"** Code. The CLI script is idempotent and reviewable, which is the DevOps posture the role asks for; the same script parameterised by workspace name creates Dev/Test/Prod.
- **"Why one schema-enabled lakehouse instead of three lakehouses?"** One SQL endpoint, simpler shortcuts and governance for a single team; schemas (`bronze`/`silver`) give logical separation without operational sprawl. I'd split into separate lakehouses only if different teams owned different medallion layers.
