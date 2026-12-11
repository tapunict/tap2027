"""Headless screenshot of the Metabase dashboard (slide image).

    pip install playwright requests && playwright install chromium
    python metabase_screenshot.py [dashboard_id] [out.png]
"""

import sys

import requests
from playwright.sync_api import sync_playwright

MB = "http://localhost:3001"
LOGIN = {"username": "admin@tap.local", "password": "TapMetabase2027!"}

dash = sys.argv[1] if len(sys.argv) > 1 else "2"
out = sys.argv[2] if len(sys.argv) > 2 else "metabase-dashboard.png"
sid = requests.post(f"{MB}/api/session", json=LOGIN).json()["id"]

with sync_playwright() as p:
    browser = p.chromium.launch()
    ctx = browser.new_context(viewport={"width": 1400, "height": 900})
    ctx.add_cookies([{"name": "metabase.SESSION", "value": sid,
                      "domain": "localhost", "path": "/"}])
    page = ctx.new_page()
    # ?city= clears the last filter value Metabase remembers per user
    page.goto(f"{MB}/dashboard/{dash}?city=", wait_until="networkidle")
    page.wait_for_timeout(5000)
    page.screenshot(path=out)
    browser.close()
print(out)
