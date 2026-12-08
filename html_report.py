"""Create a self-contained HTML report for S3 API test runs."""

import html
import json
import re
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path


_SENSITIVE_KEY = re.compile(
    r"(access.?key|secret|session.?token|authorization|signature|credential|presigned.?url)",
    re.IGNORECASE,
)
_SENSITIVE_TEXT = re.compile(
    r"(?i)(X-Amz-Signature|X-Amz-Credential|X-Amz-Security-Token|"
    r"AWSAccessKeyId|AccessKeyId|Authorization|"
    r"secret(?:_access_key)?|session[_-]?token)\s*[=:]\s*[^&\s,;]+"
)
_AWS_KEY_ID = re.compile(r"\b(?:AKIA|ASIA)[A-Z0-9]{16}\b")


def _sanitize(value, key=""):
    if key and _SENSITIVE_KEY.search(key):
        return "[REDACTED]"
    if isinstance(value, dict):
        return {str(k): _sanitize(v, str(k)) for k, v in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_sanitize(item) for item in value]
    if isinstance(value, str):
        safe = _SENSITIVE_TEXT.sub(lambda match: f"{match.group(1)}=[REDACTED]", value)
        return _AWS_KEY_ID.sub("[REDACTED_ACCESS_KEY]", safe)
    if value is None or isinstance(value, (bool, int, float)):
        return value
    return str(value)


def _detail_text(value):
    sanitized = _sanitize(value)
    if isinstance(sanitized, str):
        return sanitized
    return json.dumps(sanitized, ensure_ascii=False, indent=2, default=str)


def _status(value):
    text = str(value or "UNKNOWN").upper()
    if text in {"SUCCESS", "PASS", "PASSED"}:
        return "PASS"
    if text in {"SKIP", "SKIPPED"}:
        return "SKIP"
    if text in {"ERROR", "FAIL", "FAILED"}:
        return "FAIL"
    return "UNKNOWN"


def functional_cases(test_results):
    cases = []
    for item in test_results or []:
        result = item.get("result", {})
        cases.append({
            "suite": "Functional suite",
            "case": item.get("test", "Unnamed functional test"),
            "status": _status(item.get("status")),
            "message": result.get("message", ""),
            "detail": result,
        })
    return cases


def matrix_cases(suite_name, results):
    cases = []
    for item in results or []:
        cases.append({
            "suite": suite_name,
            "case": item.get("case", "Unnamed matrix case"),
            "status": _status(item.get("status")),
            "message": item.get("message", ""),
            "detail": item,
        })
    return cases


def object_lock_cases(payload):
    cases = []
    for item in (payload or {}).get("cases", []):
        cases.append({
            "suite": "Object Lock matrix",
            "case": item.get("name", "Unnamed Object Lock case"),
            "status": _status(item.get("status")),
            "message": item.get("detail", ""),
            "detail": item,
        })
    remaining = (payload or {}).get("remaining_protected_versions", [])
    if remaining:
        cases.append({
            "suite": "Object Lock matrix",
            "case": "Protected versions remain until retention expires",
            "status": "SKIP",
            "message": f"{len(remaining)} protected version(s) remain in the selected bucket.",
            "detail": remaining,
        })
    return cases


def multipart_cases(payload):
    cases = []
    for item in (payload or {}).get("cases", []):
        cases.append({
            "suite": "Multipart matrix",
            "case": item.get("case", "Unnamed multipart case"),
            "status": _status(item.get("status")),
            "message": item.get("detail", ""),
            "detail": item.get("detail", {}),
        })
    summary = (payload or {}).get("summary", {})
    if summary and not summary.get("cleanup_ok", True):
        cases.append({
            "suite": "Multipart matrix",
            "case": "Multipart cleanup",
            "status": "FAIL",
            "message": "One or more multipart resources could not be cleaned up.",
            "detail": summary,
        })
    return cases


def _inventory_counts(inventory):
    return Counter(item.get("status", "UNKNOWN") for item in inventory.get("operations", []))


def write_html_report(path, provider, endpoint_host, cases, inventory, run_status=None):
    """Write a standalone HTML page and return its absolute path and counts."""
    output = Path(path)
    output.parent.mkdir(parents=True, exist_ok=True)
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    statuses = Counter(_status(item.get("status")) for item in cases)
    total = len(cases)
    inventory = inventory or {}
    inventory_counts = _inventory_counts(inventory)
    inventory_operations = inventory.get("operations", [])
    inventory_error = inventory.get("error", "")
    inventory_error_html = (
        f'<p class="badge fail">{html.escape(inventory_error)}</p>'
        if inventory_error else ""
    )
    inventory_version = html.escape(str(inventory.get("version", "unknown")))
    inventory_in_scope = html.escape(str(inventory.get("in_scope", "unknown")))
    inventory_excluded = html.escape(str(inventory.get("aws_specific_excluded", "unknown")))
    inventory_provider_skips = html.escape(str(inventory.get("provider_skips", "unknown")))

    rows = []
    for item in cases:
        status = _status(item.get("status"))
        detail = _detail_text(item.get("detail", item.get("message", "")))
        rows.append(
            '<tr data-status="{status}">'
            '<td><span class="badge {status_class}">{status}</span></td>'
            '<td>{suite}</td><td>{case}</td><td>{message}</td>'
            '<td><details><summary>View</summary><pre>{detail}</pre></details></td>'
            '</tr>'.format(
                status=status,
                status_class=status.lower(),
                suite=html.escape(str(item.get("suite", ""))),
                case=html.escape(str(item.get("case", ""))),
                message=html.escape(str(_sanitize(item.get("message", "")))),
                detail=html.escape(detail),
            )
        )

    api_rows = []
    for item in inventory_operations:
        status = item.get("status", "UNKNOWN")
        locations = ", ".join(item.get("locations", []))
        api_rows.append(
            '<tr data-api-status="{status}"><td>{operation}</td><td>{status}</td>'
            '<td>{locations}</td></tr>'.format(
                status=html.escape(status),
                operation=html.escape(item.get("operation", "")),
                locations=html.escape(locations),
            )
        )

    case_rows = "\n".join(rows) or '<tr><td colspan="5">No runtime cases were recorded.</td></tr>'
    inventory_table_rows = "\n".join(api_rows) or '<tr><td colspan="3">SDK inventory unavailable.</td></tr>'
    exit_state = run_status or ("FAIL" if statuses["FAIL"] else "PASS")
    report_html = f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>S3 API Test Report</title>
<style>
:root {{ color-scheme: light; --ink:#172033; --muted:#667085; --line:#e4e7ec; --bg:#f6f8fb; --blue:#2855a6; }}
* {{ box-sizing:border-box; }}
body {{ margin:0; background:var(--bg); color:var(--ink); font:14px/1.5 "Segoe UI",Arial,sans-serif; }}
header {{ background:#14213d; color:#fff; padding:26px max(22px,calc((100vw - 1440px)/2)); }}
header h1 {{ margin:0 0 8px; font-size:26px; }}
header p {{ margin:2px 0; color:#d6deee; }}
main {{ max-width:1440px; margin:22px auto; padding:0 20px 40px; }}
.summary {{ display:grid; grid-template-columns:repeat(auto-fit,minmax(150px,1fr)); gap:12px; margin:18px 0 24px; }}
.card {{ background:#fff; border:1px solid var(--line); border-radius:10px; padding:16px; box-shadow:0 1px 2px #1018280d; }}
.card strong {{ display:block; font-size:26px; }} .card span {{ color:var(--muted); }}
.panel {{ background:#fff; border:1px solid var(--line); border-radius:10px; margin:18px 0; overflow:hidden; }}
.panel h2 {{ margin:0; padding:16px 18px; font-size:18px; border-bottom:1px solid var(--line); }}
.panel .content {{ padding:16px 18px; }}
.note {{ border-left:4px solid #7597dc; background:#eff4ff; padding:12px 14px; color:#344054; border-radius:4px; }}
.toolbar {{ display:flex; flex-wrap:wrap; gap:10px; margin-bottom:12px; }}
input,select {{ border:1px solid #cfd4dc; border-radius:6px; padding:9px 10px; font:inherit; }}
input {{ min-width:240px; flex:1; }}
.table-wrap {{ overflow:auto; max-height:70vh; }}
table {{ width:100%; border-collapse:collapse; background:#fff; }}
th,td {{ text-align:left; vertical-align:top; border-bottom:1px solid var(--line); padding:10px 12px; }}
th {{ position:sticky; top:0; z-index:1; background:#f8fafc; color:#475467; font-size:12px; text-transform:uppercase; letter-spacing:.04em; }}
td:nth-child(3) {{ min-width:260px; }}
.badge {{ display:inline-block; border-radius:999px; padding:2px 9px; font-size:11px; font-weight:700; }}
.pass {{ background:#dcfae6; color:#067647; }} .fail {{ background:#fee4e2; color:#b42318; }} .skip {{ background:#fef0c7; color:#93370d; }} .unknown {{ background:#eaecf0; color:#344054; }}
details summary {{ color:var(--blue); cursor:pointer; }} pre {{ white-space:pre-wrap; overflow-wrap:anywhere; max-width:700px; background:#f8fafc; border:1px solid var(--line); border-radius:6px; padding:10px; }}
.inventory td:first-child {{ min-width:260px; }}
footer {{ color:var(--muted); font-size:12px; padding:18px 0; }}
@media(max-width:700px) {{ header {{ padding:20px; }} main {{ padding:0 10px 28px; }} th:nth-child(5),td:nth-child(5) {{ display:none; }} }}
</style>
</head>
<body>
<header>
  <h1>S3 API Test Report</h1>
  <p>Run status: <strong>{html.escape(exit_state)}</strong> · Generated: {html.escape(now)}</p>
  <p>Provider: {html.escape(str(provider))} · Endpoint host: {html.escape(str(endpoint_host or "unknown"))}</p>
</header>
<main>
  <section class="summary" aria-label="Run totals">
    <div class="card"><strong>{total}</strong><span>Runtime cases</span></div>
    <div class="card"><strong>{statuses['PASS']}</strong><span>Passed</span></div>
    <div class="card"><strong>{statuses['FAIL']}</strong><span>Failed</span></div>
    <div class="card"><strong>{statuses['SKIP']}</strong><span>Skipped</span></div>
    <div class="card"><strong>{inventory_counts['referenced']}</strong><span>SDK actions referenced</span></div>
    <div class="card"><strong>{inventory_counts['UNCOVERED']}</strong><span>SDK actions without source calls</span></div>
  </section>

  <section class="panel">
    <h2>Runtime results</h2>
    <div class="content">
      <div class="toolbar">
        <input id="search" type="search" placeholder="Search suite, case, or message" aria-label="Search cases">
        <select id="statusFilter" aria-label="Filter by status">
          <option value="ALL">All statuses</option><option>PASS</option><option>FAIL</option><option>SKIP</option>
        </select>
      </div>
      <div class="table-wrap"><table id="resultsTable">
        <thead><tr><th>Status</th><th>Suite</th><th>Case</th><th>Result</th><th>Details</th></tr></thead>
        <tbody>{case_rows}</tbody>
      </table></div>
    </div>
  </section>

  <section class="panel">
    <h2>SDK API inventory</h2>
    <div class="content">
      <p class="note">This section checks whether each in-scope SDK action is referenced in test source. A source reference alone does not mean the action passed a live test; use Runtime results for executed outcomes.</p>
      <p>Botocore version: {inventory_version} · In scope: {inventory_in_scope} · AWS-specific exclusions: {inventory_excluded} · Provider skips: {inventory_provider_skips}</p>
      {inventory_error_html}
      <div class="table-wrap"><table class="inventory">
        <thead><tr><th>SDK action</th><th>Inventory status</th><th>Source references</th></tr></thead>
        <tbody>{inventory_table_rows}</tbody>
      </table></div>
    </div>
  </section>
  <footer>Report generated locally by the S3 API automation suite. Values are HTML-escaped and common credential/signature fields are redacted.</footer>
</main>
<script>
const search=document.getElementById('search');
const filter=document.getElementById('statusFilter');
function updateRows() {{
  const query=search.value.toLowerCase();
  const selected=filter.value;
  document.querySelectorAll('#resultsTable tbody tr').forEach(row=>{{
    const text=row.innerText.toLowerCase();
    const status=row.dataset.status || '';
    row.hidden=!(text.includes(query) && (selected==='ALL' || status===selected));
  }});
}}
search.addEventListener('input',updateRows);filter.addEventListener('change',updateRows);
</script>
</body>
</html>"""
    output.write_text(report_html, encoding="utf-8")
    return output.resolve(), {
        "total": total,
        "passed": statuses["PASS"],
        "failed": statuses["FAIL"],
        "skipped": statuses["SKIP"],
    }
