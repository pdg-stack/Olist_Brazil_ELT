"""Small helper for calling the Superset REST API from Airflow tasks.

Connection details come from airflow/.env:
    SUPERSET_URL             e.g. http://host.docker.internal:8088. Superset runs in a different
                             compose project, so it is reached through the host, not by name.
    SUPERSET_API_USER        a Superset user allowed to refresh datasets and read charts
    SUPERSET_API_PASSWORD
    SUPERSET_DASHBOARD_SLUG  the dashboard to refresh and check, e.g. olist-brazil

Never log the session's headers: they hold the access token.
"""

import os

import requests

# Note: never set "Content-Type: application/json" on the session itself. Superset answers 400
# when a request without a body (GET, or the dataset refresh PUT) claims to carry JSON.


def get_session_from_env():
    """Log in to Superset and return (session, base_url), ready for API calls.

    The session carries the access token, the CSRF token and the Referer header that
    Superset needs for changing calls such as PUT. The caller must close it.
    Raises requests.HTTPError if the login fails (401 for a wrong user or password).

    Example:
        session, base_url = get_session_from_env()
        try:
            session.get(f"{base_url}/api/v1/dashboard/olist-brazil", timeout=10)
        finally:
            session.close()
    """
    base_url = os.environ["SUPERSET_URL"].rstrip("/")
    session = requests.Session()
    try:
        response = session.post(
            f"{base_url}/api/v1/security/login",
            json={
                "provider": "db",
                "refresh": True,
                "username": os.environ["SUPERSET_API_USER"],
                "password": os.environ["SUPERSET_API_PASSWORD"],
            },
            timeout=10,
        )
        response.raise_for_status()
        session.headers["Authorization"] = f"Bearer {response.json()['access_token']}"

        # The CSRF token belongs to the session cookie, so fetch it with this same session
        csrf = session.get(f"{base_url}/api/v1/security/csrf_token/", timeout=10)
        csrf.raise_for_status()
        session.headers.update({"X-CSRFToken": csrf.json()["result"], "Referer": base_url})
    except Exception:
        session.close()
        raise
    return session, base_url


def get_dashboard_items(session, base_url, kind):
    """Return the "datasets" or "charts" of the dashboard named by SUPERSET_DASHBOARD_SLUG.

    Each item is a dict from the Superset API; datasets have "id", "table_name" and
    "database" (with its "name"), charts have "id" and "slice_name".
    """
    slug = os.environ["SUPERSET_DASHBOARD_SLUG"]
    response = session.get(f"{base_url}/api/v1/dashboard/{slug}/{kind}", timeout=30)
    response.raise_for_status()
    return response.json()["result"]
