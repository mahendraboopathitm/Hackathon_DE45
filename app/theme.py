"""GridGuard visual identity: control-room dark theme, amber (energy) + teal (sealed) + rose (breach) + violet (replayed)."""
import html

CSS = """
<style>
:root{--bg:#0B0F14;--panel:#121923;--panel2:#0F151D;--line:#1F2A37;--tx:#E6EDF3;--mut:#8B98A5;
--amber:#F5A524;--teal:#2DD4BF;--rose:#F43F5E;--violet:#A78BFA;--sky:#38BDF8}
html,body,[class*="css"]{font-family:Inter,"Segoe UI",system-ui,sans-serif}
header[data-testid="stHeader"],footer,#MainMenu{visibility:hidden;height:0}
.block-container{padding-top:1.2rem;max-width:1400px}
.gg-top{display:flex;align-items:center;justify-content:space-between;padding:14px 20px;border:1px solid var(--line);
 border-radius:14px;background:linear-gradient(90deg,#121923 0%,#0F1620 60%,#17202c 100%);margin-bottom:18px;position:relative;overflow:hidden}
.gg-top:before{content:"";position:absolute;left:0;top:0;bottom:0;width:4px;background:linear-gradient(var(--amber),var(--teal))}
.gg-brand{display:flex;align-items:center;gap:14px}
.gg-mark{width:42px;height:42px}
.gg-title{font-size:20px;font-weight:700;letter-spacing:.3px}
.gg-title span{color:var(--amber)}
.gg-sub{font-size:12px;color:var(--mut);letter-spacing:1.6px;text-transform:uppercase}
.gg-meta{display:flex;gap:10px;align-items:center}
.pill{font-size:11px;padding:4px 10px;border-radius:999px;border:1px solid var(--line);color:var(--mut);background:var(--panel2);white-space:nowrap}
.pill b{color:var(--tx);font-weight:600}
.pill.live:before{content:"";display:inline-block;width:7px;height:7px;border-radius:50%;background:var(--teal);margin-right:7px;box-shadow:0 0 8px var(--teal)}
.kpis{display:grid;grid-template-columns:repeat(6,1fr);gap:12px;margin-bottom:18px}
.kpi{background:var(--panel);border:1px solid var(--line);border-radius:12px;padding:14px 16px;position:relative;overflow:hidden}
.kpi:after{content:"";position:absolute;left:0;right:0;bottom:0;height:3px;background:var(--c,var(--line))}
.kpi .l{font-size:11px;color:var(--mut);text-transform:uppercase;letter-spacing:1.2px}
.kpi .v{font-size:30px;font-weight:700;margin-top:4px;font-variant-numeric:tabular-nums}
.kpi .s{font-size:11px;color:var(--mut);margin-top:2px}
.sec{display:flex;align-items:baseline;gap:10px;margin:22px 0 10px}
.sec h3{margin:0;font-size:13px;letter-spacing:1.8px;text-transform:uppercase;color:var(--tx)}
.sec small{color:var(--mut);font-size:12px}
.ledger{background:var(--panel);border:1px solid var(--line);border-radius:14px;padding:6px 16px}
.lrow{display:grid;grid-template-columns:150px 1fr 230px;gap:16px;align-items:center;padding:12px 0;border-bottom:1px solid var(--line)}
.lrow:last-child{border-bottom:none}
.lname{font-weight:600;font-size:13px}.lname small{display:block;color:var(--mut);font-weight:400;font-size:11px;margin-top:2px}
.bar{display:flex;height:22px;border-radius:7px;overflow:hidden;background:#0a0e13;border:1px solid var(--line)}
.bar i{display:block;height:100%}
.bar .p{background:linear-gradient(90deg,#14b8a6,#2DD4BF)}.bar .q{background:linear-gradient(90deg,#e11d48,#F43F5E)}.bar .r{background:linear-gradient(90deg,#8b5cf6,#A78BFA)}
.bn{font-size:11px;color:var(--mut);margin-top:5px;font-variant-numeric:tabular-nums}
.bn b{color:var(--tx)}
.seal{display:inline-flex;align-items:center;gap:6px;font-size:11px;font-weight:700;letter-spacing:1px;padding:4px 10px;border-radius:6px;text-transform:uppercase}
.seal.ok{color:#042f2a;background:var(--teal)}.seal.bad{color:#fff;background:var(--rose)}
.chip{display:inline-block;font-size:10.5px;padding:2px 8px;border-radius:5px;margin:2px 4px 2px 0;border:1px solid var(--line);color:var(--mut);background:var(--panel2);font-family:ui-monospace,Consolas,monospace}
.chip.warn{color:var(--amber);border-color:#5b4310}.chip.err{color:#fda4af;border-color:#5f1f2e}.chip.ok{color:var(--teal);border-color:#0f4a43}
.card{background:var(--panel);border:1px solid var(--line);border-radius:12px;padding:16px 18px;margin-bottom:12px}
.card h4{margin:0 0 10px;font-size:12px;letter-spacing:1.6px;text-transform:uppercase;color:var(--mut)}
.rec{font-family:ui-monospace,Consolas,monospace;font-size:12px;background:#0a0e13;border:1px solid var(--line);border-radius:8px;padding:10px 12px;color:#c9d4df;white-space:pre-wrap;word-break:break-all}
.trail{display:flex;gap:0;margin:4px 0 6px}
.step{flex:1;position:relative;padding:0 8px 0 0}
.step .dot{width:12px;height:12px;border-radius:50%;background:var(--line);border:2px solid var(--panel);box-shadow:0 0 0 2px var(--line);margin-bottom:8px}
.step.done .dot{background:var(--teal);box-shadow:0 0 0 2px #0f4a43}.step.fail .dot{background:var(--rose);box-shadow:0 0 0 2px #5f1f2e}.step.pend .dot{background:var(--amber);box-shadow:0 0 0 2px #5b4310}
.step:not(:last-child):after{content:"";position:absolute;top:5px;left:16px;right:4px;height:2px;background:var(--line)}
.step .t{font-size:11px;font-weight:700;letter-spacing:1px;text-transform:uppercase}.step .d{font-size:11.5px;color:var(--mut);margin-top:2px;word-break:break-word}
div.stButton>button{border-radius:8px;font-weight:600;border:1px solid var(--line)}
div.stButton>button[kind="primary"]{background:linear-gradient(90deg,#F5A524,#f7b84b);color:#1a1200;border:none}
.stTabs [data-baseweb="tab-list"]{gap:6px;border-bottom:1px solid var(--line)}
.stTabs [data-baseweb="tab"]{height:40px;padding:0 14px;color:var(--mut);font-weight:600;letter-spacing:.5px}
.stTabs [aria-selected="true"]{color:var(--amber)}
.inc{border-left:3px solid var(--amber);padding-left:14px;font-size:14px;line-height:1.55}
.inc b{color:var(--amber);font-size:11px;letter-spacing:1.4px;text-transform:uppercase;display:block;margin-top:10px}
@media(max-width:1100px){.kpis{grid-template-columns:repeat(3,1fr)}.lrow{grid-template-columns:1fr}}
</style>
"""

MARK = """<svg class="gg-mark" viewBox="0 0 48 48" xmlns="http://www.w3.org/2000/svg"><defs><linearGradient id="g" x1="0" y1="0" x2="1" y2="1">
<stop offset="0" stop-color="#F5A524"/><stop offset="1" stop-color="#2DD4BF"/></linearGradient></defs>
<path d="M24 3 42 13.5v21L24 45 6 34.5v-21z" fill="#0F1620" stroke="url(#g)" stroke-width="2.2"/>
<path d="M26 11 15 26h8l-2 11 12-16h-8z" fill="url(#g)"/></svg>"""


def esc(x) -> str:
    return html.escape("" if x is None else str(x))


def kpi(label, value, sub="", color="var(--line)"):
    return f'<div class="kpi" style="--c:{color}"><div class="l">{esc(label)}</div><div class="v">{esc(value)}</div><div class="s">{esc(sub)}</div></div>'


def section(title, hint=""):
    return f'<div class="sec"><h3>{esc(title)}</h3><small>{esc(hint)}</small></div>'


def chip(text, kind=""):
    return f'<span class="chip {kind}">{esc(text)}</span>'
