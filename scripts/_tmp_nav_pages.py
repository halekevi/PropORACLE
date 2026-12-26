import re
import urllib.request

paths = ["/", "/tickets", "/grades", "/income", "/payout", "/account"]
for path in paths:
    url = "http://127.0.0.1:5061" + path
    req = urllib.request.Request(url, headers={"Cache-Control": "no-cache"})
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            html = resp.read().decode("utf-8", "replace")
            status = resp.status
    except Exception as exc:
        print(path, "ERR", exc)
        continue
    has_unified = "20261122navtype" in html
    has_include_style = "Same type as Home" in html
    acct = re.search(r"\.snav-account\s*\{([^}]+)\}", html)
    acct_size = "?"
    if acct:
        m = re.search(r"font-size:\s*([^;]+)", acct.group(1))
        if m:
            acct_size = m.group(1).strip()
    active = re.findall(r'href="(/[^"]*)"[^>]*class="active"', html[:8000])
    tabs = re.findall(
        r'<li><a href="([^"]+)" class="([^"]*)"',
        html,
    )
    print(
        f"{path:10} status={status} unified={has_unified} lock_style={has_include_style} "
        f"account_css={acct_size} tabs={[(h,c.strip()) for h,c in tabs[:6]]}"
    )
