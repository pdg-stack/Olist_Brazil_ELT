"""Capture the architecture diagram PNG and the Superset dashboard screenshots.

Run it again whenever the diagram or the dashboard changes, then commit the new images.

What it writes:
    docs/diagrams/architecture.png         the diagram, from docs/diagrams/architecture.html
    docs/screenshots/dashboard_overview.png  the whole Olist dashboard
    docs/screenshots/dashboard_<chart>.png   a few single charts used in the README

Needs: Google Chrome installed (Playwright drives it, so no browser download), and for the
dashboard a running Superset (see scripts/stack.ps1) with the dashboard imported. The Superset
login is read from the root .env (SUPERSET_APP_ADMIN_USER / SUPERSET_APP_ADMIN_PASSWORD) and is
never printed.

Playwright is not a project dependency; uv fetches it for this one run:

    uv run --with playwright python scripts/capture_screenshots.py all
    uv run --with playwright python scripts/capture_screenshots.py diagram
    uv run --with playwright python scripts/capture_screenshots.py dashboard
"""

import argparse
import os
import time
from pathlib import Path

from dotenv import load_dotenv
from playwright.sync_api import sync_playwright

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DIAGRAM_HTML = PROJECT_ROOT / "docs" / "diagrams" / "architecture.html"
DIAGRAM_PNG = PROJECT_ROOT / "docs" / "diagrams" / "architecture.png"
SCREENSHOT_DIR = PROJECT_ROOT / "docs" / "screenshots"

# A tall window makes Superset load every chart at once (it loads charts lazily as they scroll
# into view), so one screenshot of the page shows the whole dashboard.
DASHBOARD_VIEWPORT = {"width": 1700, "height": 2600}
CHART_LOAD_TIMEOUT_S = 180

# Single charts to capture: file name -> text in the chart's title
CHARTS = {
    "dashboard_cohort_retention.png": "Repeat-purchase retention",
    "dashboard_late_rate_by_month.png": "Late rate by month",
    "dashboard_monthly_revenue.png": "Monthly revenue",
}


def capture_diagram(browser):
    """Screenshot the diagram of the archify HTML page into docs/diagrams/architecture.png."""
    if not DIAGRAM_HTML.exists():
        raise SystemExit(f"{DIAGRAM_HTML} not found. Generate it with the /archify skill first.")
    page = browser.new_page(viewport={"width": 2048, "height": 1320}, device_scale_factor=1)
    page.goto(DIAGRAM_HTML.as_uri())
    diagram = page.locator('svg[role="img"]')
    diagram.wait_for()
    # The viewer overlays a zoom toolbar (PATH, MAP, LENS, zoom) on the diagram: hide it
    page.evaluate("""() => {
        const bar = [...document.querySelectorAll('div, nav')].filter(el =>
            el.innerText && /PATH/.test(el.innerText) && /LENS/.test(el.innerText) &&
            el.getBoundingClientRect().height < 80);
        bar.forEach(el => { el.style.visibility = 'hidden'; });
    }""")
    diagram.screenshot(path=str(DIAGRAM_PNG))
    page.close()
    print(f"wrote {DIAGRAM_PNG.relative_to(PROJECT_ROOT)}")


def wait_for_charts(page):
    """Wait until every chart on the dashboard has finished loading (no spinners left)."""
    deadline = time.time() + CHART_LOAD_TIMEOUT_S
    quiet_checks = 0
    while time.time() < deadline:
        spinners = page.locator('[data-test="loading-indicator"], .loading').count()
        charts = page.locator(".dashboard-component-chart-holder").count()
        quiet_checks = quiet_checks + 1 if (spinners == 0 and charts > 0) else 0
        if quiet_checks >= 3:          # three calm checks in a row, not just a lucky gap
            return
        page.wait_for_timeout(1500)
    raise SystemExit("The dashboard charts did not finish loading in time.")


def capture_dashboard(browser, superset_url, slug):
    """Log in to Superset and screenshot the whole dashboard and a few single charts."""
    load_dotenv(PROJECT_ROOT / ".env")
    user = os.environ["SUPERSET_APP_ADMIN_USER"]
    password = os.environ["SUPERSET_APP_ADMIN_PASSWORD"]

    SCREENSHOT_DIR.mkdir(parents=True, exist_ok=True)
    page = browser.new_page(viewport=DASHBOARD_VIEWPORT)
    page.goto(f"{superset_url}/login/")
    page.fill("#username", user)
    page.fill("#password", password)
    page.click('[data-test="login-button"]')
    page.wait_for_load_state("networkidle")

    page.goto(f"{superset_url}/superset/dashboard/{slug}/")
    wait_for_charts(page)

    overview = SCREENSHOT_DIR / "dashboard_overview.png"
    page.screenshot(path=str(overview), full_page=True)
    print(f"wrote {overview.relative_to(PROJECT_ROOT)}")

    for file_name, title_text in CHARTS.items():
        holder = page.locator(".dashboard-component-chart-holder", has_text=title_text).first
        target = SCREENSHOT_DIR / file_name
        holder.screenshot(path=str(target))
        print(f"wrote {target.relative_to(PROJECT_ROOT)}")
    page.close()


def main():
    parser = argparse.ArgumentParser(description="Capture the diagram and dashboard images.")
    parser.add_argument("target", choices=["diagram", "dashboard", "all"])
    parser.add_argument("--superset-url", default="http://localhost:8088")
    parser.add_argument("--slug", default="olist-brazil", help="Dashboard slug in Superset")
    args = parser.parse_args()

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(channel="chrome")
        try:
            if args.target in ("diagram", "all"):
                capture_diagram(browser)
            if args.target in ("dashboard", "all"):
                capture_dashboard(browser, args.superset_url, args.slug)
        finally:
            browser.close()


if __name__ == "__main__":
    main()
