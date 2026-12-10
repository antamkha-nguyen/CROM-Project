# Chicago Restaurant Operations Monitor

The Chicago Restaurant Operations Monitor (CROM) helps public health analysts who review Chicago’s restaurant inspections track changes in routine inspection outcomes, identify recurring violations and examine the findings behind individual visits.

## Problem statement

Chicago’s inspection records cover several types of food facilities, and a restaurant may appear in the data for a routine visit, a complaint investigation or a reinspection. Even among routine visits, outcomes such as “No Entry” leave the restaurant without a grade, while a single graded visit can produce several violations recorded together in one text field. Comparing outcomes across months or ZIP codes therefore requires a consistent way to count visits, calculate failure rates and identify repeated findings.

## Why it matters

A ZIP code with more failed inspections may simply have had more visits. CROM shows the share of graded routine inspections that failed alongside the number of graded visits. An analyst can use both figures to decide which change warrants a closer look, then review the violation codes and inspectors’ comments for that period.

When an analyst shares a finding, a colleague can use the report’s batch ID to trace the figure to the same saved inspection records. That makes the comparison reproducible even if the city later revises a visit’s outcome or findings.

## Start here

| What would you like to do? | What you need |
| --- | --- |
| [Explore the dashboard](#explore-the-dashboard) | Power BI Desktop on Windows and a reporting batch you generate |
| [Set up the project](#set-up-a-local-project) and [download inspection records](#extract-public-inspection-data) | Python 3.11 and internet access. The city accepts anonymous requests. |
| [Build the warehouse and generate reporting CSVs](#publish-to-snowflake) | Python 3.11, your own Snowflake connection, and a project loader role |

For implementation details, see the [pipeline and data model](#pipeline-and-data-model), [tests](#tests) and [project layout](#project-layout).

## Explore the dashboard

The `power-bi` folder includes [CROM_Demo_template.pbit](power-bi/CROM_Demo_template.pbit), the Power BI template containing the report pages, model, measures and queries. To populate it, [run the pipeline](#publish-to-snowflake) and [open the template with your CSV exports](#load-the-dashboard-in-power-bi).

| Report page | What to look for |
| --- | --- |
| Inspection Outcomes | Compare monthly failure share alongside the number of graded visits. |
| Recurring Issues | Find the violation codes reported on the most distinct visits. |
| Explore by ZIP | Compare locations on the map and check the inspection volume behind each rate. |
| Establishment History | Select an establishment, then a visit, to read the inspector's findings. |
| KPI Checks | Check the batch ID, coverage dates and inspection counts. |
| Inspection Guide | Look up inspection types, outcomes and metric definitions. |

**Reading the failure share.** In the November 6, 2026 reference extract, Chicago restaurants had 18,005 routine Canvass visits in completed months. Of those, 15,559 received a grade and 3,609 failed, giving a **23.20% failure share**. The other 2,446 visits still count toward workload. The report excludes the latest inspection month because it can be incomplete.

**Example investigation.** On **Inspection Outcomes**, choose routine Canvass inspections and compare two completed months. Check the number of graded visits behind each rate. On **Recurring Issues**, select the same period and inspection type to see which codes appeared most often. Use **Establishment History** to read the comments on a specific visit. A frequent code gives you a finding to investigate further. Its frequency alone cannot explain a change in failure share.

## Set up a local project

Install Git and Python 3.11. Open a terminal in the folder where you want to keep the project. On the GitHub repository page, choose **Code > HTTPS** and copy the URL. Replace `REPOSITORY_URL` below with that URL.

```sh
git clone REPOSITORY_URL crom
cd crom
```

Git creates the `crom/` project folder. Run the remaining commands from that folder. The following commands create the `.venv/` folder, activate the Python environment and install the dependencies.

**macOS or Linux**

```sh
python3.11 -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
```

**Windows PowerShell**

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

## Extract public inspection data

With the project environment active, run the extractor.

```sh
python -m ingest.run_pipeline --extract-only
```

This reads 16 fields directly from Chicago's Food Inspections API for all facility types starting January 1, 2024. You can run it without an app token, a Snowflake account or an `.env` file. For a higher request limit, supply your own optional `SOCRATA_APP_TOKEN_CHI`. [City of Chicago Food Inspections dataset](https://data.cityofchicago.org/Health-Human-Services/Food-Inspections/4ijn-s7e5)

**Expected output.** The terminal prints a manifest path under `data/manifests/`. The manifest identifies the raw JSON Lines snapshot under `data/raw/` and records its batch ID, row count, date range and checksum. Save the manifest path if you want to load that exact snapshot. An unchanged source can reuse a previously validated snapshot.

## Publish to Snowflake

### 1. Configure your connection

Complete the [local project setup](#set-up-a-local-project) and activate the Python environment. On a fresh clone, copy `.env.example` to `.env` in the project root. Run `cp .env.example .env` on macOS or Linux, or `Copy-Item .env.example .env` in PowerShell. If you already have an `.env`, edit that file. Git ignores it.

For browser SSO, enter your Snowflake account identifier and login name. Replace the example role `CROM_LOADER` with a role assigned to your user, or leave `SNOWFLAKE_ROLE` blank if your default role has the required permissions. Leave the password, private-key and connection-name fields blank. The following example assumes your account supports federated browser sign-in.

```dotenv
SNOWFLAKE_ACCOUNT=exampleorg-exampleaccount
SNOWFLAKE_USER=your_login
SNOWFLAKE_ROLE=CROM_LOADER
SNOWFLAKE_AUTHENTICATOR=externalbrowser
SNOWFLAKE_WAREHOUSE=CHICAGO_OPS_WH
SNOWFLAKE_DATABASE=CHICAGO_RESTAURANT_OPS
```

<details>
<summary>Other Snowflake sign-in methods</summary>

| Other sign-in options | Local configuration |
| --- | --- |
| Encrypted key pair | Generate a new RSA key pair in a private directory outside the repository. Register the public key on your Snowflake user. Set `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PRIVATE_KEY_FILE` (absolute path to the private PKCS#8 file) and `SNOWFLAKE_PRIVATE_KEY_FILE_PWD` (its passphrase). The loader selects JWT authentication. |
| Named connector profile | Define a profile in your local `connections.toml` and set `SNOWFLAKE_CONNECTION_NAME` to its section name. Use the connector's documented OS-specific location. The profile supplies the sign-in settings. A nonblank `SNOWFLAKE_ROLE` overrides the profile’s role. The loader still selects the database and warehouse configured for CROM. |
| Password and account-approved MFA | Set account, user and `SNOWFLAKE_PASSWORD`. Explicitly change the template's authenticator to the method required by your account, e.g. `snowflake` for standard password authentication where permitted. The loader can forward `SNOWFLAKE_PASSCODE` for a current TOTP when required. Supply it for that login and clear it afterwards. |

For a key pair, the Word SOP walks through generating the encrypted private key, extracting the public key, registering it on the intended user and supplying the private key to Power BI. A Snowflake administrator can register your public key. Retain the private key and passphrase locally. [Key-pair connection SOP (.docx)](docs/Power-BI-Snowflake-Quick-SOP.docx) · [Snowflake key-pair setup and rotation](https://docs.snowflake.com/en/user-guide/key-pair-auth)

</details>

### 2. Run the first load

Use a dedicated development database and run one publisher at a time. Each new batch rebuilds the current analytical tables. Raw records retain their batch history. Snowflake operations consume warehouse compute.

Use a Snowflake account and role with permission to create the project objects. On the first run, `--bootstrap` sets up the warehouse, database, schemas, stage, tables, and views automatically.

| Starting point | Command |
| --- | --- |
| Start from the city API and publish the first batch | `python -m ingest.run_pipeline --bootstrap` |
| Load a snapshot you already extracted | `python -m ingest.load_snowflake --manifest "data/manifests/YOUR_MANIFEST.json" --bootstrap` (substitute the path printed by the extractor) |
| Refresh an existing warehouse from the API | `python -m ingest.run_pipeline` |

If an administrator already provisioned the project objects, omit `--bootstrap` to skip the setup SQL. Every run still creates or replaces the four reporting views. The loader role needs permission to replace those views, use the warehouse, database and schemas, and read the source tables and views. To publish a new batch it also needs to upload to and read from the internal stage, create a temporary table in `RAW`, and read and write the project tables. [Warehouse setup SQL](sql/snowflake/setup.sql)

### 3. Verify the delivery

Look for `SNOWFLAKE: published` and the printed CSV directory. Replaying the current manifest returns `already_loaded` and regenerates the exports. An older batch cannot replace a later publication.

1. Open `output/power-bi/latest.json` and compare its `batch_id` with the extraction manifest.
2. Under `output/power-bi/`, open the batch folder named by the receipt's `directory` field. It contains four reporting CSVs and an `export_manifest.json` with their row counts and checksums.
3. After refreshing Power BI, compare the batch ID on **KPI Checks** with the receipt.

## Load the dashboard in Power BI

**CSV exports.** Make the folder containing all four CSVs from one batch accessible from Windows. Open `CROM_Demo_template.pbit` in Power BI Desktop and enter the folder's absolute Windows path for `CsvFolder` when prompted. Once the import finishes, compare **KPI Checks** with `output/power-bi/latest.json` and save your populated report as a local `.pbix`.

**Refresh from a new CSV export.** Each successful export creates a new folder. Open `output/power-bi/latest.json` and find its `directory` value. In the saved report, open Power Query, choose **Manage Parameters**, and set `CsvFolder` to the absolute Windows path of that batch folder. Choose **Close & Apply**, refresh, and compare the batch ID on **KPI Checks** with `batch_id` in the receipt. A refresh uses the folder currently set in `CsvFolder`.

**Direct Snowflake connection (optional).** After publishing a batch, open a local copy of the populated report.

1. In Power Query, connect to Snowflake in Import mode. Point each existing reporting query to its matching view in `ANALYTICS`: `V_DATA_QUALITY`, `V_OUTCOME_TRENDS`, `V_RECURRING_ISSUES`, and `V_ESTABLISHMENT_HISTORY`.
2. Replace the CSV import and header-promotion steps with the corresponding view. Snowflake supplies named, typed columns. Remove the CSV blank-text cleanup and text timestamp parser. Map the native columns to the existing model types and preserve UTC for extraction timestamps.
3. Keep the four query names, their model column names, and the `Visit Violations` query’s reference to `V_ESTABLISHMENT_HISTORY`. Choose **Close & Apply**, refresh, and compare the batch ID on **KPI Checks** with the published batch. [Snowflake-to-Power BI connection guide](docs/Power-BI-Snowflake-Quick-SOP.docx)

<details>
<summary>Example grants for a Snowflake administrator</summary>

After the first publication, have the appropriate Snowflake administrators run the grants below with your actual identifiers. The example uses the project defaults, a dedicated reader role, and an existing user named `YOUR_REPORT_USER`. The person creating the role or granting it to the user needs role-administration rights. The person issuing object grants needs ownership or grant authority on those objects.

```sql
CREATE ROLE IF NOT EXISTS CROM_READER;
GRANT USAGE ON WAREHOUSE CHICAGO_OPS_WH TO ROLE CROM_READER;
GRANT USAGE ON DATABASE CHICAGO_RESTAURANT_OPS TO ROLE CROM_READER;
GRANT USAGE ON SCHEMA CHICAGO_RESTAURANT_OPS.ANALYTICS TO ROLE CROM_READER;
GRANT SELECT ON VIEW CHICAGO_RESTAURANT_OPS.ANALYTICS.V_DATA_QUALITY TO ROLE CROM_READER;
GRANT SELECT ON VIEW CHICAGO_RESTAURANT_OPS.ANALYTICS.V_OUTCOME_TRENDS TO ROLE CROM_READER;
GRANT SELECT ON VIEW CHICAGO_RESTAURANT_OPS.ANALYTICS.V_RECURRING_ISSUES TO ROLE CROM_READER;
GRANT SELECT ON VIEW CHICAGO_RESTAURANT_OPS.ANALYTICS.V_ESTABLISHMENT_HISTORY TO ROLE CROM_READER;
GRANT ROLE CROM_READER TO USER YOUR_REPORT_USER;
```

</details>

## Pipeline and data model

```mermaid
flowchart LR
    A[Chicago Food Inspections API] --> B[Python extractor]
    B --> C[JSON Lines snapshot and manifest]
    C --> D[Snowflake RAW]
    D --> E[SQL inspection and violation model]
    E --> F[Four ANALYTICS views]
    F -->|Default export| H[Four reporting CSVs and batch receipt]
    H -->|Import CSVs using the template| G[Power BI report]
    F -.->|Optional direct Snowflake connection| G
```

| Stage | Implementation | Evidence produced |
| --- | --- | --- |
| Extract | Read 16 fields across facility types from January 1, 2024 onward. Page in ascending inspection-ID order. Compare source version, count and date coverage before and after download. | A dated JSON Lines file, SHA-256 checksum, batch UUID and source profile. An unchanged source version reuses a validated snapshot. |
| Load | Upload JSON to an internal stage, copy it into a temporary table, then reconcile both row count and distinct inspection IDs before inserting raw records. | Batch metadata and original records retained as Snowflake `VARIANT` values. |
| Transform | Normalize city, state and facility type in SQL. Build the restaurant inspection fact, latest establishment record and individual violation entries. | Eleven warehouse checks cover keys, references, batch identity, population and outcome arithmetic before commit. |
| Deliver | Export the four reporting views as CSVs, the default data source for the Power BI template. Check batch IDs and reconcile inspection totals before updating the export receipt. | The Power BI quality row, extract manifest and export receipt carry the same batch ID. |

### Warehouse tables

| Object | What one row represents | How it is used |
| --- | --- | --- |
| `RAW.CHICAGO_BATCHES` | One loaded batch | Use the batch ID to look up the source version, snapshot checksum, source row count and coverage dates. |
| `RAW.CHICAGO_INSPECTIONS` | One source record per inspection per saved batch | Review the original fields and reproduce a transformation after the city revises its data. |
| `ANALYTICS.FACT_INSPECTION` | One in-scope inspection in the current batch | Count visits and graded outcomes. Records without a usable license stay in the fact. |
| `ANALYTICS.DIM_ESTABLISHMENT` | One usable Chicago license | Link visits and find the latest recorded result by inspection date, then inspection ID for ties. |
| `ANALYTICS.INSPECTION_VIOLATION` | One reported text segment per inspection and sequence | Preserve comments, parse numeric codes, and count distinct visits reporting each code. |
| `ANALYTICS.CURRENT_BATCH` | One published batch | Advance the batch pointer in the same transaction as the analytical data. |

### Reporting views

Power BI and the CSV exports use the same four views. Each answers a different question. [SQL definitions](sql/snowflake/views.sql)

| View | What one row represents |
| --- | --- |
| `V_OUTCOME_TRENDS` | One month, ZIP, inspection type and risk category, with counts of visits, grades and failures. To combine groups, divide total failures by total graded visits. |
| `V_RECURRING_ISSUES` | One violation code within the same grouping, with a count of distinct inspections that reported it. One visit can contribute to several codes. |
| `V_ESTABLISHMENT_HISTORY` | One in-scope inspection, including its recorded findings and the latest known result for the license when available. |
| `V_DATA_QUALITY` | One published batch, including coverage dates, excluded records and checks on missing licenses or unparsed findings. |

### Reference batch

The November 6, 2026 extract covers inspections dated January 2, 2024 through November 3, 2026. The city can revise historical records, so later runs can yield different totals.

| Check | Reference result | Interpretation |
| --- | ---: | --- |
| Source rows | 52,058 | All facility types in the selected date window |
| Excluded from the restaurant model | 15,038 | 14,973 other facility records and 65 restaurant records outside the Chicago, IL scope |
| Restaurant inspections | 37,020 | Exactly one history row per in-scope inspection |
| Distinct usable establishment keys | 11,273 | 41 inspections have no usable license and remain in history |
| Violation entries | 118,249 | Individual reported segments before grouping by code |
| Possible duplicate reports | 4 | Matching source fields under different inspection IDs, retained for review |
| Routine visits in completed months | 18,005 | Includes 8,849 Pass, 3,101 Pass w/ Conditions, 3,609 Fail and 2,446 other outcomes |

An inspection can appear under several violation codes. Repeated instances of the same code on one visit count once for that code. Each result describes conditions observed on the visit date.

## Tests

Run the offline suite from the project root. Expect 18 tests to pass and the opt-in Snowflake fixture to skip.

```sh
python -m unittest discover -s tests -v
```

| Check | What it catches |
| --- | --- |
| API pagination and source version | Duplicate or unordered IDs, empty pages and a dataset changing during extraction |
| Snapshot validation | A changed checksum or a manifest pointing outside the raw data directory |
| Warehouse publication fixtures | Mismatched staging counts, failed checks that require rollback, replay attempts that would overwrite a newer batch |
| CSV delivery fixtures | Mixed batch IDs or mismatched totals. The export receipt advances only when the full delivery reconciles. |

<details>
<summary>Run the live warehouse fixture</summary>

To exercise the actual SQL with a small known fixture after bootstrap, run this in the dedicated development database:

```sh
RUN_SNOWFLAKE_INTEGRATION=1 python -m unittest discover -s tests -p test_snowflake_integration.py -v
```

PowerShell equivalent:

```powershell
$env:RUN_SNOWFLAKE_INTEGRATION = "1"
python -m unittest discover -s tests -p test_snowflake_integration.py -v
Remove-Item Env:RUN_SNOWFLAKE_INTEGRATION
```

The fixture exercises a known 25% failure share, repeat codes, unlinked visits, new outcomes and unparsed text. It rolls back its test transaction.

</details>

## Project layout

```text
CROM_Project/
├── README.md
├── .env.example                 # Copy to .env for your Snowflake connection
├── .gitignore
├── requirements.txt
├── ingest/
│   ├── run_pipeline.py          # Start here: extract, load, and export
│   ├── pull_chicago_inspections.py
│   ├── load_snowflake.py
│   └── source_io.py
├── sql/snowflake/
│   ├── setup.sql                # Warehouse, database, and project objects
│   ├── transform.sql            # Build inspection and violation tables
│   ├── views.sql                # Four reporting views
│   └── checks.sql               # Validate the batch before commit
├── power-bi/
│   └── CROM_Demo_template.pbit  # Open in Power BI Desktop
├── dashboard images/            # Preview the report without running it
├── docs/                        # Power BI–Snowflake connection guide
└── tests/                       # Offline tests and opt-in Snowflake test
```

### Folders created when you run the project

The pipeline creates its data and export folders automatically. Paths below are relative to the project root.

| When | Folder created | Contents |
| --- | --- | --- |
| Python environment setup | `.venv/` | Python interpreter and installed dependencies |
| Extraction | `data/raw/chicago_inspections/<date>/` | Dated JSON Lines snapshot from the city API |
| Successful extraction | `data/manifests/` | Batch manifest with the snapshot path and checksum |
| Successful warehouse export | `output/power-bi/<batch-folder>/` | Four reporting CSVs and their export manifest. The parent folder contains `latest.json`, which identifies the latest export. |
