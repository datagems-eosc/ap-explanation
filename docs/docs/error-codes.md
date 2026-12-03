# Error codes

Every `4XX` and `5XX` response is a JSON error object in the DataGEMS common format
([dg-feature-tracking#9](https://github.com/datagems-eosc/dg-feature-tracking/issues/9)):

```json
{
  "source": "ap-explanation",
  "code": "FORBIDDEN",
  "visibility": "user",
  "message": "Forbidden: insufficient permissions on the dataset(s) involved.",
  "correlationId": "1f0c…",
  "detail": "Forbidden: insufficient permissions on the dataset(s) involved."
}
```

- `visibility`: `user` messages are written for end users and can be shown as they are; `system` ones are for the calling service.
- `correlationId` is the request's `x-tracking-correlation` header (generated when missing). The logs of the request carry it: search them for the details, which never appear in the body.
- `context` (optional) holds details, e.g. the field errors of a `422`.
- `causes` (optional) holds the error objects of the services this one called, closest first; the last entry is the initial cause.
- `detail` repeats `message` for clients written before the format.

A failed explanation is not an error response: the task's `GET` answers `200` with `status: failure` and an `error` message (see [Usage](usage.md)).

| Code | HTTP | Visibility | Meaning | What the caller can do |
|---|---|---|---|---|
| `UNAUTHENTICATED` | 401 | user | No bearer token | Send `Authorization: Bearer <token>` |
| `INVALID_TOKEN` | 401 | user | Token invalid, expired, or for another audience | Get a new token |
| `NO_PLATFORM_ROLE` | 403 | user | The token has no DataGEMS realm role | Ask for the `dg_user` role |
| `FORBIDDEN` | 403 | user | No `dg_ds-download` grant on the dataset the AP reads, or the AP's data source is not a dataset MoMa knows | Ask the dataset's manager for access |
| `TASK_NOT_FOUND` | 404 | user | No such task, or it was submitted by someone else, or its result expired (1 hour) | Submit the AP again |
| `DATABASE_NOT_FOUND` | 404 | user | The AP's database does not exist | Check the AP's `RelationalDatabase` node |
| `ROUTE_NOT_FOUND` | 404 | system | Unknown URL | Check the path |
| `METHOD_NOT_ALLOWED` | 405 | system | Wrong HTTP method | Check the method |
| `VALIDATION_ERROR` | 422 | user | The body or a parameter is not valid; `context.errors` lists the fields | Fix the request |
| `DATASET_LOOKUP_FAILED` | 424 | system | MoMa (or Keycloak, for the service token) answered with an error; see `causes` | Retry later; report it with the `correlationId` |
| `PERMISSION_GATEWAY_FAILED` | 424 | system | The permissions gateway answered with an error; see `causes` | Retry later; report it with the `correlationId` |
| `INTERNAL_ERROR` | 500 | system | Unexpected error | Report it with the `correlationId` |
| `IDENTITY_PROVIDER_UNAVAILABLE` | 502 | system | Keycloak's signing keys could not be fetched | Retry later |
| `DATASET_LOOKUP_UNAVAILABLE` | 502 | system | MoMa (or Keycloak) unreachable | Retry later |
| `PERMISSION_GATEWAY_UNAVAILABLE` | 502 | system | The permissions gateway is unreachable | Retry later |
| `NOT_READY` | 503 | system | `/api/v1/ready`: a dependency (Redis) is unreachable | Wait; the probe retries |
| `HTTP_<status>` | other | system | Another error raised by the framework | — |
