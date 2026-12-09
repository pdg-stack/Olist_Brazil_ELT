"""Map a real run date to the simulated date that limits which data is loaded."""

from pendulum import parse, today
from pathlib import Path

SHIFT_DAYS = 3290  # 470 whole weeks, so weekdays line up

GIT_DIR = Path("/usr/local/airflow/repo_git")   # where docker-compose.override.yml mounts .git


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


def env_git_branch_mapping(env):

    map = {
        "dev": "dev",
        "staging": "staging",
        "prod": "main",
    }

    return map[env]



def get_git_branch():
    """Return the checked-out git branch name, read straight from .git/HEAD.

    HEAD holds one line: 'ref: refs/heads/dev' on a branch, or a bare commit id
    when HEAD is detached. Raises ValueError in the detached case.
    """
    head = (GIT_DIR / "HEAD").read_text().strip()
    prefix = "ref: refs/heads/"
    if not head.startswith(prefix):
        raise ValueError(f"Git HEAD is detached ({head[:8]}), not on a branch")
    return head.removeprefix(prefix)