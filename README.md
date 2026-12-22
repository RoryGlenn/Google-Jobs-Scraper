# Google Jobs Scraper

This Python script searches for a job term across the US cities listed in
[`keyword_const.py`](keyword_const.py) and saves job listings as JSON under
`output/` in the current directory. It uses Playwright with headless Firefox.

## Setup

Clone the repository and run the following commands from its root. The examples
use Python 3.11 on macOS or Linux.

```sh
git clone https://github.com/RoryGlenn/Google-Jobs-Scraper.git
cd Google-Jobs-Scraper
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python google_jobs_scraper.py --help
python -m playwright install firefox
```

On Windows, create the environment with `py -3.11 -m venv .venv` and activate
it with `.\.venv\Scripts\Activate.ps1` in PowerShell. Run the same Python
commands after activation.

## Search

Pass one quoted job term. The script adds a city to each query. A second
location argument is not supported.

```sh
python google_jobs_scraper.py "Backend engineer"
```

To limit scrolling to five iterations per city, use the optional integer
`--max_scroll`. The default limit is 100.

```sh
python google_jobs_scraper.py "Backend engineer" --max_scroll 5
```

Both examples iterate over the full city list. Use `--help` to inspect the
arguments without starting a search. Live results depend on the availability
and layout of the external jobs page.
