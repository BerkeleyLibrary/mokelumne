# mokelumne

UC Berkeley Library's Airflow installation, libraries, and Dags.

![A black and white photo of the South Fork of the Mokelumne River at Sawyer's bridge.](test/fixtures/mokelumne.jpg)

[South Fork of the Mokelumne at Sawyer's bridge](https://digicoll.lib.berkeley.edu/record/205041), from [_Construction photographs of Pardee Dam, California, 1929-1933_](https://oac.cdlib.org/findaid/ark:/13030/hb7489p4k1/), BANC PIC 1996.020 v.1:06

## Dependencies

Dependencies are declared in `pyproject.toml` and pinned in `requirements.txt` with hashes for supply-chain security. The Dockerfile installs from `requirements.txt` using plain `pip` — no additional tooling is needed at build time.

When adding or changing dependencies, regenerate the pins with [uv](https://docs.astral.sh/uv/):

```sh
uv pip compile pyproject.toml --extra test -c constraints.txt \
  --generate-hashes -o requirements.txt
```

`constraints.txt` contains upper bounds derived from the base Airflow Docker image to prevent version conflicts with pre-installed packages. Regenerate it when bumping `AIRFLOW_VERSION`:

```sh
docker run --rm --entrypoint python apache/airflow:<version> -m pip freeze
```

## Development

Spin up the application using Docker Compose. There are a number of dependencies (Postgres, Keycloak, and Redis) as well as Airflow components (api/web, processor, scheduler, triggerer), so it's hardly lightweight. For now you'll need to sequence startup so that core services are setup before the ones that depend on them:

```sh
# Configure AWS credentials in AIRFLOW_CONN_AWS_DEFAULT in the .env file
# The image description DAG resolves this to
# Airflow conn_id aws_default.

# Generate `.env` with unique secrets specific to your local machine
docker compose run \
  --entrypoint /opt/airflow/scripts/setup_dev.py \
  --no-deps \
  --rm \
  airflow-init

# Start the stack
docker compose up --detach

# If using localstack to mimic s3 bucket for local development
docker compose --profile localstack --detach

# Open airflow in the browser (see below for test credentials)
open http://localhost:8080/
```

Airflow keeps ephemeral information in Redis but persists virtually all state (audit logs, user records, etc.) in Postgres. Thus if you want to start from a clean slate, you'll need to cleanup volumes when downing your stack:

```sh
docker compose down -v --remove-orphans
```

## DAG Documentation
- [GOBI Processing](docs/gobi-processing-dag.md)
- [PDF Creation](docs/pdf-creation-dag.md)
- [PDF Creation Cleanup](docs/pdf-creation-cleanup-dag.md)

## Testing

With the stack running, execute the tests by exec-ing pytest in one of the airflow containers (cli works well). A full rundown of pytest flags is out-of-scope for this README, but here are some common use-cases to get you going:

```sh
# Run all the tests
docker compose exec airflow-cli python3 -m pytest

# Run tests with a specific marker
# Example: Only run the end-to-end (browser) tests
docker compose exec airflow-cli python3 -m pytest -m e2e

# Run a specific test file / folder
# Example: Only run examples in the ./tests sub-folder
docker compose exec airflow-cli python3 -m pytest test/tests

# Run a test by name
docker compose exec airflow-cli python3 -m pytest -k test_dags_load_with_no_errors
```

Test results / reports are written to the `./artifacts/pytest` directory.

### Testing w/Quiabo (for OCR)

The e2e OCR tests require that you have Quiabo running and wired up properly to Mokelumne. Given that, you can run the e2e tests (exercised via the Airflow API) by enabling tests marked live_ocr:

```sh
docker compose exec airflow-cli python -m pytest --run-live-ocr -m live_ocr
```

The test's API Client uses `PYTEST_AIRFLOW_API_BASE_URL` to determine the API base URL. If running from your local machine (not in Docker), tweak it to point to `http://localhost:8080`.

## Configuration

Airflow's configuration is propagated by environment variables [defined upstream by Airflow](https://airflow.apache.org/docs/apache-airflow/stable/configurations-ref.html) and that are defined and handled in the base image. You can use a `.env` file or pass them.

Important environment variables for our build/environment:

| Variable | Purpose | Usage |
| -------- | ------- | ----- |
| `AIRFLOW_UID` | Set the `uid` the container runs as. | `AIRFLOW_UID="40093"` |
| `AIRFLOW_VERSION` | Sets the Airflow release version. Used to identify the base Airflow image and to define it as a Python constraint | `AIRFLOW_VERSION="3.3.2"` |
| `AIRFLOW_IMAGE_NAME` | Sets an alternate base image for Airflow, e.g. for `slim` images | `AIRFLOW_IMAGE_NAME="apache/airflow:slim-latest"` |
| `AIRFLOW__API__BASE_URL` | Where Airflow's webserver is reachable. | `AIRFLOW__API__BASE_URL="http://localhost:8080"` |
| `AIRFLOW__CORE__FERNET_KEY` | [Fernet](https://airflow.apache.org/docs/apache-airflow/stable/security/secrets/fernet.html) encryption key used to encrypt Airflow secrets | `AIRFLOW__CORE__FERNET_KEY="somebase64value="` |
| `AIRFLOW__API_AUTH__JWT_SECRET` | Secret key used to sign JWT tokens for Airflow's API authentication. The default value used in development and testing should be replaced in production. | `AIRFLOW__API_AUTH__JWT_SECRET="some32bytesecret"` |
| `AIRFLOW_CONN_LANGFUSE_DEFAULT` | Airflow connection string for Langfuse access.<br>Note: This will create a `langfuse_default` conn_id, will not store the connection in the Airflow metastore, and will override any other connection settings.  | `AIRFLOW_CONN_LANGFUSE_DEFAULT='{"conn_type":"langfuse","host":"us.cloud.langfuse.com","schema":"https","login":"pk-lf-blah-blah-blah","password":"ssk-lf-blah-blah-blah"}'`|
| `AIRFLOW_CONN_TIND_DEFAULT` | (Optional override) Airflow connection json string for TIND access.<br>Note: This will create a `tind_default` conn_id, will not store the connection in the Airflow metastore, and will override any other connection settings.  | `AIRFLOW_CONN_TIND_DEFAULT='{"conn_type": "http","password": "your-tind-key-here","host": "https://digicoll.lib.berkeley.edu/api/v1","schema": "https"}'` |
| `AIRFLOW_CONN_AWS_DEFAULT` | Airflow connection string for AWS Bedrock access used by image description DAGs (`conn_id=aws_default`).<br>Expected fields are `login` (AWS access key), `password` (AWS secret), `extra.region_name` and `extra.endpoint_url`  | `AIRFLOW_CONN_AWS_DEFAULT='{"conn_type":"aws","login":"AKIAblah-blah-blah","password":"blah-blah-blah","extra":{"region_name":"us-west-1","endpoint_url":"https://bedrock-runtime.us-west-1.amazonaws.com"}}'` |
| `AWS_MODEL_ID` | The model to use. Make sure it's supported on the ARN. | `AWS_MODEL_ID="us.anthropic.claude-haiku-4-5-20251001-v1:0"` |
| `AWS_MODEL_LABEL` | A human friendly label for the model. Will eventually be displayed in the Tind record. | `AWS_MODEL_LABEL="Claude Haiku 4.5"` |
|`AWS_MODEL_PROVIDER`|The provider for the model.|`AWS_MODEL_PROVIDER=anthropic` |
| `AWS_BUCKET_NAME` | Bucket name for s3 bucket | `AWS_BUCKET_NAME`=City_Arts` |
| `AWS_ACCESS_KEY_ID` | Access key ID for AWS s3 | `AWS_ACCESS_KEY_ID=user_id` |
| `AWS_SECRET_ACCESS_KEY` | secret for s3 | `AWS_SECRET_ACCESS_KEY=jerierjw92923j23j` |
| `AWS_DEFAULT_REGION` | AWS region | `AWS_DEFAULT_REGION=us-west-2` |
| `AWS_SEED_DATA` | For seeding test files when using localstack locally to mimic AWS s3 | `AWS_SEED_DATA=./tmp/aws_seed_data` |
| `AWS_ENDPOINT_URL` | endpoint for localstack url | `AWS_ENDPOINT_URL=http://localstack:4566` |
| `OIDC_CLIENT_SECRET` | Client secret for OIDC authentication.  Used by the Airflow webserver to authenticate OIDC token requests.  In development, also used by `keycloak-config-cli` to configure the client secret.  This should match Keycloak configuration in development and testing, and CalNet in production. | `OIDC_CLIENT_SECRET="some32charactersecret"` |
| `OIDC_NAME` | Name appended to the OIDC login button | `OIDC_NAME="keycloak"` |
| `OIDC_CLIENT_ID` | Client ID specified in the OIDC provider. | `OIDC_CLIENT_ID="mokelumne"` |
| `OIDC_WELL_KNOWN` | URL for the OIDC provider's well-known configuration. Used by the Airflow webserver to fetch the OIDC provider's public key for validating OIDC tokens in development and testing. Dev should be configured to point at keycloak's well known and prod points to CAS OIDC well known | `OIDC_WELL_KNOWN="http://keycloak:8180/realms/berkeley-local/.well-known/openid-configuration"` |
| `OIDC_END_SESSION_ENDPOINT` | URL for the OIDC provider's end session endpoint. Used to completely log the user out of both Airflow and the OIDC provder. | `OIDC_END_SESSION_ENDPOINT="http://keycloak:8180/realms/berkeley-local/protocol/openid-connect/logout"` |
| `OIDC_ADMIN_GROUP` | Name of the OIDC group whose members should be mapped to the "Admin" role in Airflow. Used by keycloak-config-cli to configure group membership for the 'testadmin' user and by the Airflow webserver to map OIDC groups to Airflow roles in development and testing. For simplicity this should match the what we use for prod | `OIDC_ADMIN_GROUP="cn=edu:berkeley:org:libr:mokelumne:admins,ou=campus groups,dc=berkeley,dc=edu"` |
| `OIDC_USER_GROUP` | Similar to admin group. This group is for users in both admin and user roles.| `OIDC_USER_GROUP="cn=edu:berkeley:org:libr:mokelumne:users,ou=campus groups,dc=berkeley,dc=edu"` |
| `TIND_API_KEY` | API key for TIND access | `TIND_API_KEY="..."` |
| `TIND_API_URL` | URL for TIND access | `TIND_API_URL="https://digicoll.lib.berkeley.edu/api/v1"` |
| `TIND_IIIF_MANIFEST_URL_PATTERN` | URL pattern for TIND IIIF manifests | `TIND_IIIF_MANIFEST_URL_PATTERN="https://digicoll.lib.berkeley.edu/record/{tind_id}/export/iiif_manifest"` |
| `MOKELUMNE_PUBLIC_URL`|URL to access public assets - must end in `/`|`MOKELUMNE_PUBLIC_URL=https://mokelumne-assets.ucblib.org/`|
| `MOKELUMNE_TIND_DOWNLOAD` | Path for downloaded image cache | `MOKELUMNE_TIND_DOWNLOAD="/some/path/to/download/to"` |
| `PDF_BATCH_API_PASSWORD` | Generated local password for the PDF batch dispatcher and its `pdf_batch_api` connection. | Generated by `scripts/setup_dev.py` |
| `PDF_CLEANUP_API_PASSWORD` | Optional password for the local `pdf_cleanup_service` account, created by `airflow-init` and used by the `airflow_api` connection. | `PDF_CLEANUP_API_PASSWORD="your-local-password"` |

**Notes:**

The `AIRFLOW_UID` example in `example.env` maps to the reserved `uid` for the `airflow` user in [lap/workflow](https://git.lib.berkeley.edu/lap/workflow/-/wikis/UIDs).

The `PDF_CLEANUP_API_PASSWORD` variable is optional for local development, but must be configured to run the PDF Cleanup Dag.

### Dev Keycloak credentials
The `keycloak-config-cli` container will create a user/pass of `admin`/`admin` for the `master` realm.
It will also create the following users with roles mapped from calnet groups in the `berkeley-local` realm:

| Username     | Password     | Role(s)    |
|--------------|--------------|------------|
| `testadmin`  | `testadmin`  | Admin/User |
| `testuser`   | `testuser`   | User       |
| `testpublic` | `testpublic` | Public     |

The `airflow-init` service also creates the local Airflow `testadmin` account with the Admin role, or resets its password if it already exists. This enables API token login with `testadmin:testadmin`; browser login continues through Keycloak. These fixed credentials are for local development and tests via the API.
