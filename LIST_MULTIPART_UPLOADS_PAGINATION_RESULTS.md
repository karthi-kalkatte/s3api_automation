# ListMultipartUploads pagination result

Run date: 2026-11-24

The probe used the `e2` provider in `credentials.json`, which currently points
to `https://s3.us-east-1.idrivee2.com` with signing region `us-east-1`. It
created a temporary bucket and two multipart uploads for the same unique key.

| Request | Result |
| --- | --- |
| First `ListMultipartUploads` with `MaxUploads=1` | HTTP 200; one upload; `IsTruncated=true`; both continuation markers present. Request ID: `18EAFA8467D667CE`. |
| Second `ListMultipartUploads` with the returned `KeyMarker` and `UploadIdMarker` | HTTP 404 `NoSuchUpload`. Request ID: `18EAFA8478444D58`. |

The first page's `NextKeyMarker` matched the test key and its
`NextUploadIdMarker` matched the upload returned on that page. The probe passed
both marker values unchanged to the second request. Cleanup succeeded: both
multipart uploads were aborted and the temporary bucket was deleted.

## EdgeDrive comparison

The same probe was run with `--provider edgedrive`, using the configured
`https://s3.eu-par-01.edgedrive.com` endpoint and `eu-par-01` signing region.
The first page returned HTTP 200 with one upload, `IsTruncated=true`, and both
continuation markers (request ID `18EAFEE968DA4F5C`). The second page returned
HTTP 200 with the other upload and `IsTruncated=false` (request ID
`18EAFEE978DECFCE`). Both uploads and the temporary bucket were cleaned up.

This comparison shows that the probe's continuation request works on the
configured EdgeDrive service, while the configured IDrive e2 service returned
`NoSuchUpload` for the same request sequence.

The run used `--ca-bundle` with the AVG Web/Mail Shield root already trusted by
Windows on this machine. Python's default CA bundle did not contain that root.
The temporary PEM file used for the run was removed afterward.

Reproduce with:

```bash
python list_multipart_uploads_pagination_probe.py
python list_multipart_uploads_pagination_probe.py --provider edgedrive
```

If local TLS interception prevents Python from validating the endpoint,
provide a trusted PEM file with `--ca-bundle PATH`.
