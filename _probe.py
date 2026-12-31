import re
import urllib.request

html = urllib.request.urlopen("https://ai-interview.azzurrohotels.com/", timeout=15).read().decode("utf-8", "ignore")
print(len(html))
print("\n".join(re.findall(r'(?:src|href)="([^"]+)"', html)))
