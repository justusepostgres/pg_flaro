"""Cuts the first screen's letters out of the full fonts: src/landing/fonts/{t420,t560,p400,p600}.woff2.

uvx --from fonttools --with brotli python scripts/subset-fonts.py
"""
import html, os, re
from fontTools import subset
from fontTools.ttLib import TTFont
from fontTools.varLib.instancer import instantiateVariableFont

os.chdir(os.path.join(os.path.dirname(os.path.abspath(__file__)), '../src/landing'))
page = open('page.html').read()
page = page[page.index('<nav'):page.index('{{first.js}}')]
page = re.sub(r'<script>.*?</script>', 'LightDark', page)
text = lambda s: html.unescape(re.sub(r'<[^>]+>|\s+', ' ', s))
part = lambda pattern: ''.join(text(m) for m in re.findall(pattern, page, re.S))
want = {
    't560': ('imbue', 560, part(r'<h1>(.*?)</h1>') + part(r'<b>(.*?)</b>')),
    't420': ('imbue', 420, part(r'class="sub">(.*?)</p>')),
    'p600': ('piazzolla', 600, part(r'class="main"[^>]*>(.*?)</a>')),
    'p400': ('piazzolla', 400, text(page)),
}
for name, (source, weight, letters) in want.items():
    font = instantiateVariableFont(TTFont(f'fonts/{source}.woff2'), {'wght': weight})
    o = subset.Options(flavor='woff2', layout_features=['kern', 'lnum'], hinting=False)
    s = subset.Subsetter(o); s.populate(text=letters); s.subset(font)
    font.flavor = 'woff2'; font.save(f'fonts/{name}.woff2')
    print(name, os.path.getsize(f'fonts/{name}.woff2'), ''.join(sorted(set(letters))))
