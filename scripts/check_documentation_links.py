from pathlib import Path
import re,subprocess,sys
from urllib.parse import unquote
ROOT=Path(__file__).resolve().parents[1]
def candidates(source,target):
    if target.startswith("/"):
        base=ROOT/"bandoc"
        p=base/target.lstrip("/")
        yield p
        yield base/"public"/target.lstrip("/")
    else:
        p=source.parent/target
        yield p
    if not p.suffix:
        yield p.with_suffix(".md")
        yield p/"index.md"
    elif p.suffix==".html":
        yield p.with_suffix(".md")
def main():
    files=subprocess.check_output(["git","ls-files","--cached","--others","--exclude-standard","--","*.md"],cwd=ROOT,text=True,encoding="utf-8").splitlines()
    sources=sorted(set(files))
    errors=[]; checked=0
    for name in sources:
        source=ROOT/name
        if not source.exists():continue
        text=source.read_text(encoding="utf-8-sig")
        text=re.sub(r"(?ms)^\s*\x60{3}.*?^\s*\x60{3}\s*$","",text)
        links=re.findall(r"!?(?:\[[^\]]*\])\(([^\n]*?)\)",text)
        links+=re.findall(r"(?m)^\s*\[[^\]]+\]:\s*(\S+)",text)
        for raw in links:
            target=raw.strip()
            if target.startswith("<"):target=target.split(">")[0][1:]
            else:target=target.split()[0] if target else ""
            target=unquote(target.split("#")[0].split("?")[0])
            if not target or re.match(r"^[a-zA-Z][a-zA-Z0-9+.-]*:",target) or "$" in target or "{" in target:continue
            # Onsite routes are resolved against the bandoc folder (language roots) and bandoc/public.
            checked+=1
            if not any(p.exists() for p in candidates(source,target)):errors.append(f"{name}: {target}")
    # Sidebar slugs in bandoc/sidebar.mjs are relative to each language folder.
    sidebar=ROOT/"bandoc/sidebar.mjs"
    for slug in re.findall(r'"slug":\s*"([^"]+)"',sidebar.read_text(encoding="utf-8")):
        for language in ("en-US","zh-CN"):
            checked+=1
            if not any(p.exists() for p in candidates(sidebar,f"/{language}/{slug}")):errors.append(f"bandoc/sidebar.mjs: /{language}/{slug}")
    print(f"Checked {len(sources)} Markdown paths and {checked} local file/site references; fragment anchors and external URLs are outside this check.")
    if errors:
        print("\n".join(errors)); return 1
    print("PASS: local Markdown, sidebar slugs and public assets exist");return 0
if __name__=="__main__":sys.exit(main())
