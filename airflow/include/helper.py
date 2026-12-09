"""Map a real run date to the simulated date that limits which data is loaded."""

from pendulum import parse, today

SHIFT_DAYS = 3290  # 470 whole weeks, so weekdays line up


def get_cutoff(run_date):
    """Return the simulated date for a run date (YYYY-MM-DD), or for today."""
    base = parse(run_date) if run_date else today("Asia/Kolkata")
    return base.subtract(days=SHIFT_DAYS).date()


def env_db_mapping(env):

    map = {
        "dev": "analytics_dev",
        "staging": "analytics_staging",
        "prod": "analytics_prod",
    }

    return map[env]
