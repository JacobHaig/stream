# Azure Data Lake Storage Gen2

This package lets a file source read CSV and JSON files from an ADLS Gen2
container. By default it reads through the DFS endpoint and refuses writes.
A Delta copy can use the same URL format with Blob writes enabled.

## 1. Choose a credential

The server reads one environment variable for each storage account. The name
ends with the account name in upper case. For the account `mylake`:

| Variable | Value | When to use it |
| --- | --- | --- |
| `STREAM_ADLS_SAS_MYLAKE` | A SAS token | Recommended. It can be limited to reading one container |
| `STREAM_ADLS_KEY_MYLAKE` | The account key | Only if you cannot use a SAS. The key can also write and delete |

Set one of them, not both. For a second account, set its own variable.

A SAS needs the read (`r`) and list (`l`) permissions. This command makes one
from your own Azure sign-in. Azure limits this kind of SAS to 7 days:

```sh
az storage container generate-sas --account-name mylake --name landing \
  --permissions lr --https-only --expiry 2026-12-24T00:00Z \
  --auth-mode login --as-user --output tsv
```

A SAS that is signed with the account key can last longer. Put the token in
the variable as it is printed, in single quotes, because it contains `&`:

```sh
export STREAM_ADLS_SAS_MYLAKE='se=2026-12-24T00%3A00Z&sp=rl&...&sig=...'
```

The server reads the variable when it opens a source. After you replace an
expired SAS, restart the server.

## 2. Write the URL

```
abfss://CONTAINER@ACCOUNT.dfs.core.windows.net/PATH/
```

For example, `abfss://landing@mylake.dfs.core.windows.net/orders/` reads every
file below `orders/` in the container `landing`. Write a space or another
special character in the path as a percent escape, such as `%20`.

These are refused before any request is sent:

- `abfs://`, which can mean a connection without TLS
- a host that is not `ACCOUNT.dfs.core.windows.net`, or a port
- a password, a query or a fragment, so a SAS cannot be put in the URL
- an account that has no variable on the server

## 3. Enable Blob writes for a Delta copy

For example, to write a copy under
`abfss://copies@mylake.dfs.core.windows.net/orders/`, set
`STREAM_ADLS_BLOB_WRITES_MYLAKE=1` in the server environment. Use an
existing container, a dedicated path and a credential that can read, list,
create, overwrite and delete blobs there. Prefer a container SAS restricted
to the copies. Keep a single writer for each copy.

This switches **all** opens of this account to
`mylake.blob.core.windows.net`, including reads. Allow HTTPS to that host.
The URL still uses the DFS name. The opt-in applies to every container the
credential can reach. Without it the client refuses writes even with an
account key. An opener from `storage.OpenReadOnly` always refuses writes.

Each upload is buffered in memory and must fit in one
[Put Blob](https://learn.microsoft.com/en-us/rest/api/storageservices/put-blob)
request (5,000 MiB). Use the Blob API for the whole copy. Mixing DFS and
Blob writers on one file is unsupported. The integration tests cover
Azurite's Blob API. A live hierarchical namespace still needs testing.

## 4. If it does not work

| Error | Cause |
| --- | --- |
| `no credential for storage account` | The variable is not set on the server, or its name is not the account name in upper case |
| `403 AuthenticationFailed` | The key or the SAS is wrong or has expired, or the server's clock is more than 15 minutes off |
| `403 AuthorizationPermissionMismatch` | The SAS lacks `r` or `l`, or the person who signed it has no data role on the account |
| `403 AuthorizationFailure` | The account's firewall does not let the server in |
| `404 FilesystemNotFound` | The container does not exist |
| No files and no error | The folder in the URL does not exist or is empty |

An error gives Azure's code and request id. It leaves out Azure's message,
which can repeat parts of the request.

## Limits

- Only Azure's public cloud. Government and China clouds use other hosts.
- No Microsoft Entra ID application or managed identity. Both need requests
  to a host that is not a storage endpoint.
- A listing is held in memory and sorted, about 35 MiB for every 100,000
  files. Azure's order is not the order that stream needs.
- Azure requests do not count against the `s3_requests` budget.
- No one has run the package against a live account with a credential yet. The
  tests use a simulated account (`adlstest`). The form of its listings,
  properties, ranges and errors was compared with Azure's answers to anonymous
  reads of a public dataset on 2026-12-17.
