"""Capture actual local Streamlit browser views. Requires a running dashboard."""
from pathlib import Path
from playwright.sync_api import sync_playwright

ROOT=Path(__file__).resolve().parents[1]
OUT=ROOT/"docs"/"screenshots"/"member4"
OUT.mkdir(parents=True,exist_ok=True)

def main():
    with sync_playwright() as p:
        browser=p.chromium.launch(headless=True,channel="chrome")
        page=browser.new_page(viewport={"width":1600,"height":1100},device_scale_factor=1)
        page.goto("http://localhost:8501",wait_until="domcontentloaded",timeout=60000)
        page.get_by_role("heading",name="MetroMart | Cloud Analytics").wait_for(timeout=60000)
        tab_files=[
            ("Sales","03_sales_dashboard.png","Daily net sales by channel"),
            ("Products","04_product_analytics.png","Top 10 revenue-ranked products"),
            ("Payments","05_payment_reconciliation.png","Non-matched reconciliation records"),
            ("Operations","06_operations_monitoring.png","Source quality and freshness"),
            ("Query efficiency","07_cost_optimization.png","File-size scan proxies"),
        ]
        for tab, file, marker in tab_files:
            page.get_by_role("tab",name=tab,exact=True).click()
            page.get_by_text(marker,exact=False).first.wait_for(state="visible",timeout=30000)
            page.locator('[data-testid="stPlotlyChart"]').filter(visible=True).first.wait_for(timeout=15000) if tab in ("Sales","Products","Payments","Query efficiency") else None
            page.screenshot(path=str(OUT/file),full_page=True,animations="disabled")
            print("CAPTURED",file)
        page.get_by_role("tab",name="Sales",exact=True).click()
        page.get_by_text("Order count (group sum)",exact=True).wait_for(timeout=30000)
        metric=page.get_by_test_id("stMetricValue").filter(visible=True).first
        before=metric.inner_text()
        channel=page.get_by_test_id("stMultiSelect").filter(visible=True).first
        inp=channel.locator("input").first
        inp.click()
        inp.press("Backspace")
        inp.press("Escape")
        try:
            page.wait_for_function(
                """before => { const el = [...document.querySelectorAll('[data-testid="stMetricValue"]')].find(e => e.getBoundingClientRect().width>0); return el && el.innerText !== before; }""",
                arg=before,timeout=20000)
            after=metric.inner_text()
            if after==before or not after.strip() or after.strip()=="0":
                raise RuntimeError("Filter did not produce a non-empty changed result")
            page.screenshot(path=str(OUT/"08_interactive_filters.png"),full_page=True,animations="disabled")
            print("CAPTURED 08_interactive_filters.png",before,"->",after)
        except Exception as e:
            print("FILTER SCREENSHOT NOT CAPTURED:",e)
            print("Select fewer channels manually and save screenshot as 08_interactive_filters.png.")
        browser.close()
    print("Evidence folder:",OUT)
if __name__=="__main__":
    main()
