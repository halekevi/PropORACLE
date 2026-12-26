import urllib.request
from pathlib import Path

html = urllib.request.urlopen("http://127.0.0.1:5058/").read().decode("utf-8", "replace")
print("len", len(html))
print("20261122navtype", "20261122navtype" in html)
print("site-nav-unified", "site-nav-unified" in html)
i = html.find("mesh-bg")
print("mesh-bg context:")
print(repr(html[max(0, i - 120) : i + 80]))
print("snav-account slice:")
j = html.find("snav-account")
print(repr(html[max(0, j - 80) : j + 220]))

p = Path(r"H:\PropORACLE\ui_runner\templates\index.html")
t = p.read_text(encoding="utf-8")
print("disk index has unified", "20261122navtype" in t)
print("disk index include", "include '_site_nav.html'" in t)

import ui_runner.app as a

print("TEMPLATES", a.TEMPLATES_DIR)
print("app.template_folder", a.app.template_folder)
print("ui_runner file", a.__file__)
src = a.app.jinja_env.loader.get_source(a.app.jinja_env, "_site_nav.html")[0]
print("loader nav start:")
print(src[:220])
