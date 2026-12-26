// Everything the first screen does not need: the policies, the names on the stage, the theme switch, copying.
import { PLOTS } from './stage.js'
// After the first picture is on the screen.
requestAnimationFrame(() => setTimeout(() => {
const $ = (s, e = document) => e.querySelector(s), $$ = (s, e = document) => [...e.querySelectorAll(s)], root = document.documentElement, scene = window.scene

// Policies: docs/table-backed-caching.md, one sentence per step -------------
const STEPS = {
  around: {
    sql: ['Your transaction commits to the table.', 'The commit removes the old key from memory.', 'The next read loads the new row.'],
    resp: ['Refused: the keys are read-only by default.', 'With resp_writes => true, it is handled as in Write-Through.'],
  },
  through: {
    sql: ['Your transaction commits to the table.', 'The new row is pushed to memory.', 'COMMIT returns once memory confirms, or after 5 s by default.'],
    resp: ['The write is committed to the table first.', 'Then memory changes, and the client gets OK.', 'If the table refuses, it gets -ERR and memory stays as it was.'],
  },
  behind: {
    sql: ['Your transaction commits to the table.', 'The new row is pushed to memory. Nobody waits for it.'],
    resp: ['Memory changes, and the client gets OK at once.', 'The table is written in the background, repeated writes merged.', 'If the table refuses, the row is logged and the key removed.'],
  },
}
const MISS = ['The key is not in memory.', 'One SELECT loads the row, also when many clients ask at once.', 'The row stays in memory, and the client gets its reply.']
const pick = n => $(`[name=${n}]:checked`).value
function choose() {
  const a = pick('policy'), b = pick('event')
  $('#steps').replaceChildren(...(b === 'miss' ? MISS : STEPS[a][b]).map(t => { const li = document.createElement('li'); li.textContent = t; return li }))
  window.scene?.play(3, PLOTS[a][b]); names = [4, '']; paintNames()
}
$$('#policy input').forEach(i => i.addEventListener('change', choose))
$$('#policy label').forEach(l => l.addEventListener('click', e => { if (e.target.checked) window.scene?.play(3) })) // the same one again
$$('[data-play]').forEach(b => b.addEventListener('click', () => window.scene?.play(+b.dataset.play)))

// Names on the stage --------------------------------------------------------
let names = [4, ''], paintNames = () => {}
if (scene) {
  const box = $('.labels'), [top, low] = $$('span', box); let at = null
  const TEXT = { 2: ['memory', 'cache_store.entries'], 3: () => ['memory', { around: 'public.users', through: 'public.products', behind: 'public.profiles' }[pick('policy')]] }
  const show = (p, k, bounds) => {
    at = [p, k, bounds]
    const now = p > 1.76 && p < 2.24 ? 2 : p > 2.76 ? 3 : 0
    if (now !== names[0]) {
      names[0] = now; box.classList.toggle('on', !!now)
      if (now) { const t = TEXT[now], [a, b] = typeof t === 'function' ? t() : t; top.textContent = a; low.textContent = b
        const b_ = bounds[now], put = (e, y) => { e.style.transform = `translate(${(k[9] - e.offsetWidth / 2).toFixed(1)}px,${y.toFixed(1)}px)` }
        names[1] = () => { put(top, k[10] - b_.up + k[7] * Math.cos(k[5]) * k[8] - 26); put(low, k[10] + b_.down + 6) } }
    }
    if (now) names[1]()
  }
  paintNames = () => at && show(...at)
  scene.name(show)
}

// Light and dark -----------------------------------------------------------
const lamp = $('#lamp'), night = matchMedia('(prefers-color-scheme: dark)'), isDark = () => root.dataset.theme ? root.dataset.theme === 'dark' : night.matches
function light() { const d = isDark(); lamp.textContent = d ? 'Light' : 'Dark'; lamp.setAttribute('aria-label', `Switch to ${d ? 'light' : 'dark'} mode`); $('meta[name=theme-color]').content = d ? '#140c06' : '#f7f2ec'; $$('img.pic').forEach(i => { i.src = `img/${i.dataset.n}${d ? 'd' : ''}.webp` }); window.scene?.dark(d) }
// Page and lattice change in the same frame. The key is the one the documentation uses.
lamp.addEventListener('click', () => {
  const flip = () => { root.dataset.theme = isDark() ? 'light' : 'dark'; try { localStorage.setItem('starlight-theme', root.dataset.theme) } catch {} light() }
  if (document.startViewTransition && !matchMedia('(prefers-reduced-motion: reduce)').matches) document.startViewTransition(flip); else flip()
})
night.addEventListener('change', light)
light()

// Safari shows the root colour below the page and behind its toolbar.
new IntersectionObserver(([e]) => root.classList.toggle('end', e.isIntersecting)).observe($('footer'))

// Copy ----------------------------------------------------------------------
$$('.copy').forEach(b => b.addEventListener('click', async () => {
  const text = $('#' + b.dataset.of).textContent
  let ok = true
  try { await navigator.clipboard.writeText(text) } catch {
    const t = document.createElement('textarea'); t.value = text; t.style.cssText = 'position:fixed;top:0;opacity:0'; t.readOnly = true; document.body.append(t); t.select(); t.setSelectionRange(0, text.length)
    ok = document.execCommand('copy'); t.remove(); b.focus({ preventScroll: true })
  }
  b.textContent = ok ? 'Copied' : 'Select it by hand'; setTimeout(() => { b.textContent = 'Copy' }, 1600)
}))
document.fonts.ready.then(() => scene?.resize())
}))
