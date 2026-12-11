# API Summary

Concise overview of public surface.

## Classes

### DSISClient
Methods (essentials only):
### `get(*path_segments, format_type="json", select=None, expand=None, filter=None, **extra_query)`

Unified flexible path GET helper. Use positional path segments to build the endpoint.

Examples:

```python
# Get using just model and version
data = client.get()

# Get Basin data for a district and field
data = client.get("123", "wells", "Basin")

# Get with field selection
data = client.get("123", "wells", "Well", select="name,depth,status")

# Get with filtering
data = client.get("123", "wells", "Well", filter="depth gt 1000")

# Get with expand
data = client.get("123", "wells", "Well", expand="logs,completions")
```

```python
required = [
    "tenant_id",
    "client_id",
    "client_secret",
    "access_app_id",
    "dsis_username",
    "dsis_password",
    "subscription_key",
]
missing = [f for f in required if not getattr(cfg, f)]
if missing:
    raise ValueError(f"Missing config fields: {missing}")
```

Flexible path usage example:

```python
data = client.get(
    "OW5000",
    "5000107",
    "OpenWorks_OW_BG4FROST_SingleSource-OW_BG4FROST",
    "FD_GRANE",
    "Rgrid",
    format_type="json",
    select="attribute,grid_id,no_cols,no_rows",
)
```

Produces:

```text
/OW5000/5000107/OpenWorks_OW_BG4FROST_SingleSource-OW_BG4FROST/FD_GRANE/Rgrid?$format=json&$select=attribute,grid_id,no_cols,no_rows
```

### `count(query, *, timeout=None)`

Return the number of objects in the query's schema without fetching any rows. Issues `GET .../{Schema}/$count` and parses the plain-integer body.

```python
query = QueryBuilder(model_name="OW5000", district_id=dist, project=prj).schema("Well")
n = client.count(query)
```

- Counts the whole schema for the builder's district/project; `select`/`expand`/`filter`/`format` on the query are ignored.
- Raises `ValueError` for entity-targeted queries (`entity()` called) and `DSISAPIError` if the endpoint is missing (404) or the body is not an integer.

### DSISAuth (internal)

Obtains Azure AD token then DSIS token; exposed only via `DSISClient`.

### Environment

Enum: `DEV`, `QA`, `PROD`. This is important as 'dsis-site' variable in the header of the token endpoint is dependent on it. It also defines what base_url we are using.

## Minimal Usage

```python
from dsis_client import DSISClient, DSISConfig, Environment
import os

cfg = DSISConfig(
    environment=Environment.DEV,
    tenant_id=os.getenv("DSIS_TENANT_ID"),
    client_id=os.getenv("DSIS_CLIENT_ID"),
    client_secret=os.getenv("DSIS_CLIENT_SECRET"),
    access_app_id=os.getenv("DSIS_ACCESS_APP_ID"),
    dsis_username=os.getenv("DSIS_USERNAME"),
    dsis_password=os.getenv("DSIS_PASSWORD"),
    subscription_key_dsauth=os.getenv("DSIS_SUBSCRIPTION_KEY_DSAUTH"),
    subscription_key_dsdata=os.getenv("DSIS_SUBSCRIPTION_KEY_DSDATA"),
    dsis_site="qa",
    auth_timeout=(5, 30),
)
client = DSISClient(cfg)
data = client.get("OW5000", "<record-id>")
```

## Request Timeout

All request methods (`execute_query()`, `count()`, `get()`, `get_bulk_data()`, `get_bulk_data_stream()`) accept an optional `timeout` parameter:

```python
# Single value: both connect and read timeout (seconds)
items = list(client.execute_query(query, timeout=300))

# Tuple: (connect_timeout, read_timeout)
items = list(client.execute_query(query, timeout=(5, 300)))

# Also on get()
data = client.get("OW5000", "5000107", schema="Well", timeout=60)
```

- `None` (default): no timeout
- `float`: both connect and read timeout
- `(float, float)`: separate connect and read timeouts

Authentication requests use `DSISConfig.auth_timeout`. Set it when you also want bounded Azure AD token acquisition and DSIS token refresh calls:

```python
cfg = DSISConfig(
    ...,
    auth_timeout=(5, 30),
)
```

## Error Handling Hint

Treat non-200 responses as exceptions; inspect message for status cues (401/403/404). Refresh tokens on auth failures.

## Request Essentials

Headers assembled internally include both tokens + subscription key; pass only endpoint/table info.

## Binary Data Methods

### `get_bulk_data(query, *, accept="application/json", timeout=None, media_link=None)`

Fetch binary bulk data (protobuf) for an entity. Loads entire response into memory.

**Parameters:**

- `query`: QueryBuilder instance configured with `.schema()`. Call `.entity()` for the existing endpoint-building flow, or keep the collection query and pass `media_link=` with the relative OData link returned by DSIS.
- `accept`: Accept header value (default: `"application/json"`). Use `"application/octet-stream"` for raw binary endpoints (e.g., SurfaceGrid/$value)
- `timeout`: Request timeout in seconds. `float` for both connect/read, `(float, float)` tuple for separate connect/read timeouts, or `None` for no timeout (default). For streaming, this is not a total download deadline; it applies to connection setup and waiting for the next bytes to arrive.
- `media_link`: Optional relative OData media link such as `LogCurve(...)/data`, as returned by DSIS. It is resolved against the query's model/version/district/project context.

**Returns:** `Optional[bytes]` - Binary protobuf data or None if no data

**Use for:** Small to medium datasets (< 100MB)

```python
from dsis_model_sdk.models.common import HorizonData3D

# Option 1: String native_uid
query = QueryBuilder(district_id="123", project="SNORRE").schema(HorizonData3D)
horizons = list(client.execute_query(query, cast=True))
bulk_query = query.entity(horizons[0].native_uid)
binary_data = client.get_bulk_data(bulk_query)

# Option 2: SurfaceGrid with $value endpoint and custom accept header
query = QueryBuilder(district_id="123", project="SNORRE").schema("SurfaceGrid")
grids = list(client.execute_query(query))
bulk_query = query.entity(grids[0]["native_uid"], data_field="$value")
binary_data = client.get_bulk_data(bulk_query, accept="application/octet-stream")

# Option 3: Use the exact OData media link returned by DSIS
query = QueryBuilder(district_id="123", project="SNORRE").schema("LogCurve")
curves = list(client.execute_query(query))
binary_data = client.get_bulk_data(
    query,
    media_link=curves[0]["data@odata.mediaReadLink"],
)
```

### `get_bulk_data_stream(query, *, chunk_size=10*1024*1024, accept="application/json", timeout=None, stream_retries=0, total_timeout=None, media_link=None)`

Stream binary bulk data in chunks for memory-efficient processing.

**Parameters:**

- `query`: QueryBuilder instance configured with `.schema()`. Call `.entity()` for the existing endpoint-building flow, or keep the collection query and pass `media_link=` with the relative OData link returned by DSIS.
- `chunk_size`: Size of chunks to yield (default: 10MB, DSIS recommended)
- `accept`: Accept header value (default: `"application/json"`)
- `timeout`: Request timeout in seconds. `float` for both connect/read, `(float, float)` tuple for separate connect/read timeouts, or `None` for no timeout (default)
- `stream_retries`: Number of retry attempts for failures while reading streamed chunks. Retries reopen the stream and assume the endpoint returns the same bytes across reconnects. Default: `0`
- `total_timeout`: Maximum wall-clock seconds for the entire stream (including retries). `None` means no total timeout (default). Unlike `timeout` which only guards gaps between bytes, this catches slow-trickle streams that never fully stall.
- `media_link`: Optional relative OData media link such as `LogCurve(...)/data`, as returned by DSIS. It is resolved against the query's model/version/district/project context.

**Yields:** Binary data chunks as bytes

**Use for:** Large datasets (> 100MB), memory-constrained environments

```python
from dsis_model_sdk.models.common import SeismicDataSet3D

query = QueryBuilder(district_id="123", project="SNORRE").schema(SeismicDataSet3D)
datasets = list(client.execute_query(query, cast=True))

bulk_query = query.entity(datasets[0].native_uid)
chunks = []
for chunk in client.get_bulk_data_stream(
    bulk_query,
    chunk_size=10 * 1024 * 1024,
    timeout=(10, 30),
    stream_retries=2,
    total_timeout=120,
):
    chunks.append(chunk)

binary_data = b"".join(chunks)

# Or stream directly from the OData media link
for chunk in client.get_bulk_data_stream(
    query,
    media_link=datasets[0]["data@odata.mediaReadLink"],
    chunk_size=10 * 1024 * 1024,
):
    chunks.append(chunk)
```

## Notes

- No secrets or IDs should appear in committed code or documentation.
- Extend functionality by wrapping `DSISClient` rather than modifying internals.
- For binary data usage, see [Working with Binary Data](../guides/working-with-binary-data.md) guide.

For extended patterns refer to guides.

```python
from typing import Dict, Any, Optional, Union
from dsis_client import DSISClient, DSISConfig, Environment


def process_data(
    client: DSISClient, table: str, record_id: Optional[str] = None
) -> Dict[str, Any]:
    """Process data with proper type hints."""
    return client.get(table, record_id, format_type="json")


# Usage with type checking
config: DSISConfig = DSISConfig(...)
client: DSISClient = DSISClient(config)
data: Dict[str, Any] = client.get("OW5000", "5000107")
```
