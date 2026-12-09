name: Poll Physical & Fog-of-War Telemetry

on:
  schedule:
    - cron: "*/15 * * * *" # Runs every 15 minutes UTC
  workflow_dispatch:       # Allows manual one-click runs in GitHub Actions tab

# Prevent overlapping database writes if a cron run is delayed
concurrency:
  group: telemetry-poller-lock
  cancel-in-progress: false

jobs:
  poll-and-score:
    runs-on: ubuntu-latest
    timeout-minutes: 5

    steps:
      - name: Checkout repository
        uses: actions/checkout@v4

      - name: Set up Python 3.12
        uses: actions/setup-python@v5
        with:
          python-version: "3.12"
          cache: "pip"

      - name: Install dependencies
        run: |
          python -m pip install --upgrade pip
          pip install -r requirements.txt

      - name: Run telemetry poller & anomaly engine
        env:
          TURSO_DATABASE_URL: ${{ secrets.TURSO_DATABASE_URL }}
          TURSO_AUTH_TOKEN: ${{ secrets.TURSO_AUTH_TOKEN }}
          OPENSKY_USERNAME: ${{ secrets.OPENSKY_USERNAME }}
          OPENSKY_PASSWORD: ${{ secrets.OPENSKY_PASSWORD }}
          ADSBLOL_API_KEY: ${{ secrets.ADSBLOL_API_KEY }}
          NASA_FIRMS_KEY: ${{ secrets.NASA_FIRMS_KEY }}
        run: python src/poller.py
