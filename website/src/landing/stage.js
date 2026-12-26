import { renderer } from './gl.js'

// A lattice of key slots, 6 x 5 on 4 levels, held by thin rods over a slab of WAL pages.
const NX = 6, NY = 4, NZ = 5, SLOTS = NX * NY * NZ, RODS = NY * (NX + NZ), PAGES = 8, DROPS = 24, COUNT = SLOTS + RODS + 1 + PAGES + DROPS, ROW = 10
const PX = .42, PY = .36, SX0 = NX * PX / 2 + .06, SZ0 = NZ * PX / 2 + .06, PW = SX0 * 2 / PAGES, TIP = .09, FAR = 9.4, SHADE = .85
const clamp = (x, a = 0, b = 1) => Math.min(b, Math.max(a, x)), mix = (a, b, t) => a + (b - a) * t, ease = t => t * t * (3 - 2 * t), at = (t, a, d) => ease(clamp((t - a) / d))
const rnd = n => { const x = Math.sin(n * 127.1 + 11.7) * 43758.5453; return x - Math.floor(x) }
// What each slot holds: nothing, or a value of some size.
const HELD = Array.from({ length: SLOTS }, (_, i) => rnd(i) > .2 ? 1 : 0), TALL = HELD.map((_, i) => .07 + .055 * rnd(i + 400)), DENSE = HELD.map((_, i) => .15 + .2 * rnd(i + 900))
const slot = (x, y, z) => (y * NZ + z) * NX + x, held = HELD.flatMap((h, i) => h ? [i] : [])

// One key per step. spread: distance between slots; gap: from lattice to slab; slab: how much of it is there;
// solo: only the lowest level stays; twist: how far each level lies turned against the next; head: room above, for requests.
// u, sx, sy: size of one unit and the centre, in px. These are not written down but found: see fit().
const KEYS = [
  [1, .62, 1, 0, -.36, .4, .27, 0],
  [1.16, .3, .22, 0, .5, .36, 0, .3],
  [1, 1.0, 1, 0, .34, .3, 0, 0],
  [1, 1.15, 1, 1, .42, .42, 0, .72],
].map(k => Float64Array.from([...k, 100, 0, 0]))
const SPREAD = 0, GAP = 1, SLAB = 2, SOLO = 3, YAW = 4, PITCH = 5, TWIST = 6, HEAD = 7, U = 8, SX = 9, SY = 10

// Step 2: reads, one after the other. Step 3: three batches; every batch leaves together. [slot, page, start]
const READS = Array.from({ length: 28 }, (_, i) => [held[Math.floor(rnd(i + 50) * held.length)], .15 + i * .15])
const FLUSH = Array.from({ length: 24 }, (_, i) => [held[(i * 7 + 3) % held.length], 2 + Math.floor(i / 4), Math.floor(i / 8) * 1.5 + .2])
// Step 4: where things go. c: client, s: slot, r: row of the table, q: another SQL session. [from, to, start, seconds]
const MISS = { moves: [['c', 's', 0, .5], ['s', 'r', .7, .5], ['r', 's', 1.4, .6], ['s', 'c', 2.2, .5]], value: t => t > 2 ? 1 : 0, end: 3 }
export const PLOTS = {
  around: { sql: { moves: [['q', 'r', 0, .7], ['r', 's', 1, .6]], value: t => 1 - at(t, 1.6, .5), end: 2.4 }, resp: { moves: [['c', 'n', 0, .5], ['n', 'c', .8, .5]], value: () => 1, end: 1.6 }, miss: MISS },
  through: { sql: { moves: [['q', 'r', 0, .7], ['r', 's', 1, .6], ['s', 'r', 1.9, .5]], value: () => 1, end: 2.8 }, resp: { moves: [['c', 'r', 0, .9], ['r', 's', 1.2, .6], ['s', 'c', 2, .5]], value: () => 1, end: 2.9 }, miss: MISS },
  behind: { sql: { moves: [['q', 'r', 0, .7], ['r', 's', 1, .6]], value: () => 1, end: 2.2 }, resp: { moves: [['c', 's', 0, .5], ['s', 'c', .6, .45], ['s', 'r', 1.9, .7]], value: () => 1, end: 3.1 }, miss: MISS },
}
const KEY = slot(3, 0, NZ - 1), ROWP = 4

export function stage(canvas, wrap, title) {
  const r = renderer(canvas, COUNT)
  if (!r) return null
  const D = r.data, k = new Float64Array(KEYS[0].length), vp = new Float32Array(16), view = new Float32Array(9), eye = new Float32Array(3)
  // The levels hang on one thread: the top one is held, the others follow, the slab last and slowest.
  const LV = NY + 1, turn = new Float64Array(LV), speed = new Float64Array(LV)
  const s = { vp, view, eye, dark: 0, slosh: .02, time: 0, round: .8, x: 0, y: 0, unit: 1, midx: 0, midy: 0, tx: 0, ty: 0, tw: 0, th: 0 }
  let W = 1, Hh = 1, S = 1, scale = 1, cut = [8, 8, 8, 8], p = 0, shown = 0, visible = true, last = 0, raf = 0, slow = 0, hand = 0, tip = 0, tipTo = 0, aim = 0, aimTo = 0, drag = null, touched = false, bare = false, bounds = [], word = null
  let labels = null, plot = PLOTS.around.sql
  const clock = [9, 9, 9, 9] // seconds since a step was last started; 9: over

  const height = q => (NY - 1) * PY * q[SPREAD] * (1 - q[SOLO]) + q[GAP]
  // How much room a step needs when the object is turned all the way round and tipped as far as it goes:
  // the outline of a cylinder about its axis, in px for a unit of 1 px. So no drag can ever carry it over the text.
  function outline(q) {
    const R = Math.hypot(Math.max(SX0, NX * PX * q[SPREAD] / 2), Math.max(SZ0, NZ * PX * q[SPREAD] / 2)), t = height(q) / 2
    let x = 0, y0 = 9, y1 = -9
    for (const e of [-TIP, TIP]) { const sn = Math.sin(q[PITCH] + e), cs = Math.cos(q[PITCH] + e)
      for (let i = 0; i < 24; i++) for (const y of [-t - .14, t + .14 + q[HEAD]]) { const a = i / 24 * 6.2832, z = R * Math.cos(a), g = FAR / (FAR - y * sn - z * cs), Y = (y * cs - z * sn) * g; x = Math.max(x, Math.abs(R * Math.sin(a) * g)); y0 = Math.min(y0, Y); y1 = Math.max(y1, Y) } }
    return { x, y0, y1 }
  }
  // Largest size at which the outline fits the free box [left, top, right, bottom].
  function fit(i, [l, t, rr, b]) {
    const o = outline(KEYS[i]), u = Math.max(20, Math.min((rr - l) / 2 / o.x, (b - t) / (o.y1 - o.y0), 260))
    KEYS[i][U] = u; KEYS[i][SX] = (l + rr) / 2; KEYS[i][SY] = (t + b) / 2 + (o.y1 + o.y0) / 2 * u; bounds[i] = { x: o.x * u, up: o.y1 * u, down: -o.y0 * u, u }
  }
  function key(q) { const i = Math.min(2, Math.floor(q)), t = ease(clamp((q - i - .26) / .48)), a = KEYS[i], b = KEYS[i + 1]; for (let j = 0; j < k.length; j++) k[j] = mix(a[j], b[j], t); k[U] = a[U] * (b[U] / a[U]) ** t }

  // Each level drags the next along, so a turn runs down the lattice as a wave.
  function swing(dt) {
    const n = Math.max(1, Math.ceil(dt * 300)), h = dt / n, home = p > .4 && !drag ? 9 : 0
    for (let j = 0; j < n; j++) {
      if (drag) { speed[0] += ((hand - turn[0]) / dt - speed[0]) * .4; turn[0] += (hand - turn[0]) / (n - j) }
      for (let g = drag ? 1 : 0; g < LV; g++) {
        const up = g ? g - 1 : g, dn = g < LV - 1 ? g + 1 : g, soft = g === LV - 1 ? .5 : 1
        speed[g] += h * (soft * 80 * (turn[up] + turn[dn] - 2 * turn[g]) + soft * 5 * (speed[up] + speed[dn] - 2 * speed[g]) - (1.9 + home * .5) * speed[g] - home * turn[g])
      }
      for (let g = drag ? 1 : 0; g < LV; g++) turn[g] += h * speed[g]
    }
    let m = 0; for (let g = 0; g < LV; g++) m = Math.max(m, Math.abs(speed[g]), Math.abs(turn[g] - turn[g ? g - 1 : 0]) * 20)
    if (m < .004) { speed.fill(0); if (home && Math.abs(turn[0]) < .003) turn.fill(0); else if (home) return 1; else turn.fill(turn[0]); return 0 }
    return m
  }

  // Every box is a function of the step and its clock, so any moment can be drawn without the ones before it.
  let o = 0
  const put = (x, y, z, fill, hx, hy, hz, dense, a, heat) => { D[o] = x; D[o + 1] = y; D[o + 2] = z; D[o + 3] = fill; D[o + 4] = hx; D[o + 5] = hy; D[o + 6] = hz; D[o + 7] = dense; D[o + 8] = a; D[o + 9] = heat; o += ROW }
  const heat = new Float64Array(SLOTS), rise = new Float64Array(SLOTS), wet = new Float64Array(PAGES), warm = new Float64Array(PAGES), drops = []
  function lay() {
    const near = i => clamp(1 - Math.abs(shown - i) * 2.4), n0 = near(0), n1 = near(1), n2 = near(2), n3 = near(3)
    const sp = k[SPREAD], H = height(k), base = -H / 2, y0 = base + k[GAP], ang = g => turn[g] + k[TWIST] * (g - (NY - 1) / 2), aS = turn[NY] + k[TWIST] * (NY / 2 + .2)
    const place = i => { const y = Math.floor(i / (NX * NZ)), z = Math.floor(i / NX) % NZ, x = i % NX; return [(x - (NX - 1) / 2) * PX * sp, y0 + y * PY * sp * (1 - k[SOLO]), (z - (NZ - 1) / 2) * PX * sp, ang(NY - 1 - y)] }
    const page = (i, z) => [(i - (PAGES - 1) / 2) * PW, base + .12, z, aS]
    heat.fill(0); rise.fill(0); warm.fill(0); drops.length = 0
    const drop = (a, b, t, big, glow) => { if (t <= 0 || t >= 1 || drops.length >= DROPS) return; const e = ease(t); drops.push([mix(a[0], b[0], e), mix(a[1], b[1], e), mix(a[2], b[2], e), mix(a[3], b[3], e), big, glow]) }
    for (let i = 0; i < PAGES; i++) wet[i] = mix(i < 4 ? 1 : i === 4 ? .55 : 0, 1, n3)
    // 1. At rest: a few changed values on their way down.
    if (n0) for (const [i, pg, z, t] of [[slot(1, 0, 4), 4, .1, .30], [slot(4, 0, 4), 4, -.3, .52], [slot(2, 0, 2), 4, .5, .68], [slot(5, 0, 2), 5, -.7, .4], [slot(3, 1, 4), 5, -.5, .8]]) { heat[i] = Math.max(heat[i], .5 * n0); drop(place(i), page(pg, z), t, .085 * n0, .5) }
    // 2. Reads: in, answered, out.
    if (n1) for (const [i, t0] of READS) { const t = clock[1] - t0, a = place(i), up = [a[0], a[1] + .5, a[2], a[3]]; if (t < 0 || t > 1.2) continue
      drop(up, a, t / .16, .035 * n1, 1); drop(a, up, (t - .22) / .3, .055 * n1, 1); const g = at(t, .1, .1) * (1 - at(t, .3, .8)) * n1; heat[i] = Math.max(heat[i], g); rise[i] = Math.max(rise[i], g * .07) }
    // 3. Writes: warm in memory at once, then a whole batch goes down together.
    if (n2) { for (let i = 0; i < PAGES; i++) wet[i] = mix(wet[i], i < 2 ? 1 : at(clock[2], Math.floor((i - 2) / 2) * 1.5 + 1.35, .35), n2)
      FLUSH.forEach(([i, pg, t0], n) => { const t = clock[2] - t0 - n % 8 * .05, go = clock[2] - t0 - .6, a = place(i); heat[i] = Math.max(heat[i], at(t, 0, .12) * (1 - at(go, 0, .5)) * n2); drop(a, page(pg, ((n % 4) - 1.5) * .5), go / .6, .085 * n2, .8); warm[pg] = Math.max(warm[pg], at(go, .5, .2) * (1 - at(go, .8, .9)) * n2) }) }
    // 4. One key and its row.
    let val = 1
    if (n3) { const t = clock[3], a = place(KEY), rw = page(ROWP, SZ0 * .62), P = { s: a, r: rw, c: [a[0], a[1] + .8, a[2], a[3]], n: [a[0], a[1] + .24, a[2], a[3]], q: [rw[0], rw[1] + .1, SZ0 + .38, rw[3]] }
      val = mix(1, plot.value(t), n3); heat[KEY] = Math.max(heat[KEY], .28 * n3 * val)
      for (const [f, to, t0, d] of plot.moves) { drop(P[f], P[to], (t - t0) / d, .085 * n3, 1); const g = at(t, t0 + d * .85, .12) * (1 - at(t, t0 + d + .15, .7)) * n3; if (to === 's') heat[KEY] = Math.max(heat[KEY], g * .9); if (to === 'r') warm[ROWP] = Math.max(warm[ROWP], g * .5) } }
    o = 0
    for (let i = 0; i < SLOTS; i++) { const [x, y, z, a] = place(i), lv = Math.floor(i / (NX * NZ)), here = lv ? 1 - k[SOLO] : 1, big = .15, v = i === KEY && n3 ? val : HELD[i]
      put(x, y + rise[i], z, v, big, i === KEY ? mix(TALL[i], .125, n3) : TALL[i], big, DENSE[i] * here * (i === KEY ? 1 + n3 : 1), a, heat[i] * here) }
    for (let y = 0; y < NY; y++) { const here = (y ? 1 - k[SOLO] : 1) * .5, Y = y0 + y * PY * sp * (1 - k[SOLO]), a = ang(NY - 1 - y)
      for (let z = 0; z < NZ; z++) put(0, Y, (z - (NZ - 1) / 2) * PX * sp, 1, (NX - 1) * PX * sp / 2, .011, .011, here, a, 0)
      for (let x = 0; x < NX; x++) put((x - (NX - 1) / 2) * PX * sp, Y, 0, 1, .011, .011, (NZ - 1) * PX * sp / 2, here, a, 0) }
    put(0, base - .02, 0, 1, SX0, .075, SZ0, 1.5 * k[SLAB], aS, 0)
    for (let i = 0; i < PAGES; i++) { const [x, y] = page(i, 0); put(x, y, 0, wet[i], PW / 2 - .018, .035, SZ0 - .03, 2.2 * k[SLAB], aS, warm[i] * .22) }
    for (let i = 0; i < DROPS; i++) { const d = drops[i]; if (d) put(d[0], d[1], d[2], 1, d[4], d[4], d[4], .9, d[3], d[5]); else put(0, 0, 0, 0, .01, .01, .01, 0, 0, 0) }
  }

  function camera() {
    const yaw = k[YAW] + aim, pitch = k[PITCH] + tip, sy = Math.sin(yaw), cy = Math.cos(yaw), sp = Math.sin(pitch), cp = Math.cos(pitch)
    const X = [cy, 0, -sy], Y = [-sp * sy, cp, -sp * cy], Z = [sy * cp, sp, cy * cp], f = k[U] * FAR
    const a = 2 * f / W, b = 2 * f / Hh, near = FAR * .4, far = FAR * 1.8, c = (far + near) / (near - far), d = 2 * far * near / (near - far), mx = k[SX] / W * 2 - 1, my = 1 - k[SY] / Hh * 2
    for (let i = 0; i < 3; i++) { vp[i * 4] = a * X[i] - mx * Z[i]; vp[i * 4 + 1] = b * Y[i] - my * Z[i]; vp[i * 4 + 2] = c * Z[i]; vp[i * 4 + 3] = -Z[i]; view[i * 3] = X[i]; view[i * 3 + 1] = Y[i]; view[i * 3 + 2] = Z[i]; eye[i] = Z[i] * FAR }
    vp[12] = mx * FAR; vp[13] = my * FAR; vp[14] = d - c * FAR; vp[15] = FAR
  }
  function paint() {
    camera()
    const u = k[U] * S; s.unit = u; s.midx = k[SX] * S; s.midy = (Hh - k[SY]) * S
    s.x = Math.round(s.midx - cut[0] / 2); s.y = Math.round(s.midy - cut[2])
    // The title is page text. Where the object lies over it the glass shows it bent, so it needs to know where it is.
    const up = scrollY - top0; s.tw = word && !bare && word.y - up + word.h > 0 && up < Hh ? word.w * S : 0
    if (s.tw) { s.tx = word.x * S; s.th = word.h * S; s.ty = (Hh - (word.y - up) - word.h) * S }
    r.draw(s)
  }
  let top0 = 0
  function frame(now) {
    raf = 0
    if (!visible || document.hidden) { last = 0; return }
    const gap = last ? now - last : 16, dt = Math.min(.04, gap / 1000); last = now
    // Too slow for this device: draw fewer pixels.
    if (gap > 24 && gap < 60) slow++; else slow = Math.max(0, slow - .5)
    if (slow > 14 && scale > .5) { scale *= .8; slow = 0; resize(true) }
    if (!touched) shown = p
    shown += (p - shown) * (1 - Math.exp(-dt / .085)); if (Math.abs(p - shown) < .0004) shown = p
    aim += (aimTo - aim) * (1 - Math.exp(-dt / .25)); if (p > .4 && !drag) tipTo *= Math.exp(-dt / .8); tip += (tipTo - tip) * (1 - Math.exp(-dt / .09))
    const now_ = Math.round(shown), end = [0, 4.7, 5.6, plot.end][now_]; let busy = false
    if (now_ && clock[now_] < end) { clock[now_] = Math.min(end, clock[now_] + dt); busy = true }
    key(shown); const w = swing(dt); lay()
    const sl = clamp(w * .03, .02, .09); s.slosh += (sl - s.slosh) * (1 - Math.exp(-dt / .5)); s.time += dt * clamp(s.slosh * 30, 0, 2)
    paint(); labels && labels(shown, k, bounds)
    if (busy || w || shown !== p || Math.abs(aimTo - aim) > .0005 || Math.abs(tipTo - tip) > .0005 || s.slosh > .0212) wake(); else last = 0
  }
  const wake = () => { if (!raf) raf = requestAnimationFrame(frame) }

// The free boxes come from the text itself: beside it when wide, above it when tall.
  // Beside the text it starts under the title, so amber never comes behind pale letters.
  function measure() {
    const o = wrap.getBoundingClientRect(), w = title.getBoundingClientRect(), tall = W < 900 && W / Hh < .95; 
    const st = wrap.parentElement.getBoundingClientRect(); top0 = st.top + scrollY
    word = { x: w.left - o.left, y: w.top - st.top, w: w.width, h: w.height, px: parseFloat(getComputedStyle(title).fontSize) }
    const base = word.y + word.h * .5 + word.px * BASE, lift = word.px * -.025, side = Math.max(12, (W - 1320) / 2)
    wrap.querySelectorAll('.say').forEach((e, i) => {
      if (i > 3) return
      const q = e.getBoundingClientRect(), t = q.top - o.top, right = q.right - o.left
      const head = i > 1 ? 44 : 14, foot = i > 1 ? 34 : 10, edge = 12
      if (tall) fit(i, i ? [edge, head, W - edge, t - foot] : [10, word.y + word.px * .915, W - 10, t - 4])
      else { const l = right + Math.min(40, W * .03), under = word.x + word.w > l + 40; fit(i, i ? [l, Math.max(head, Hh * .06), W - Math.max(edge, side), Hh * .95 - foot] : [l - (under ? W * .02 : 0), under ? base - lift : 48, W - side, Hh - 12]) }
    })
    for (let i = 0; i < 4; i++) if (!bounds[i]) { KEYS[i].set(KEYS[0].subarray(U), U); bounds[i] = bounds[0] }
  }
  function words() {
    const c = document.createElement('canvas'), x = c.getContext('2d', { alpha: false }); c.width = Math.ceil(word.w * S); c.height = Math.ceil(word.h * S); x.scale(c.width / word.w, c.height / word.h)
    const cs = getComputedStyle(title); x.font = `${cs.fontWeight} ${cs.fontSize} ${cs.fontFamily}`; x.fontKerning = 'normal'; x.fillStyle = '#fff'; x.fillText(title.textContent, 0, word.h * .5 + word.px * BASE); r.words(c)
  }
  // Two parts, so that the later steps arriving (or their fonts) never touch what the first screen shows.
  let old = '', rest = ''
  // Buffers for the largest step: width, above the axis, below it, and how far a shadow reaches.
  const by8 = v => Math.ceil(v * S / 8) * 8, most = f => Math.max(...bounds.map(f))
  const room = () => [by8(2 * most(b => b.x) + 6), by8(most(b => b.up) + 3), by8(most(b => b.down) + 3), by8(SHADE * most(b => b.u))]
  function alloc() { cut = room(); r.size(Math.round(W * S), Math.round(Hh * S), cut[0], cut[1] + cut[2], cut[3]) }
  const later = window.requestIdleCallback || (f => setTimeout(f, 200))
  function resize(force) {
    const w = wrap.clientWidth, h = wrap.clientHeight, dpr = devicePixelRatio || 1; if (!w || !h) return
    W = w; Hh = h; measure()
    const sum = (...K) => K.flatMap(q => [q[U], q[SX], q[SY]]).map(v => v.toFixed(1)).join(), top = [w, h, dpr, scale, word.x, word.y, word.w, sum(KEYS[0])].join(), low = sum(KEYS[1], KEYS[2], KEYS[3])
    if (top !== old || force === true) {
      old = top; rest = low
      // Four samples a pixel do the edges, so two pixels per CSS pixel are plenty; a 1x screen gets 1.5.
      S = clamp(dpr, 1.5, 2) * scale
      alloc(); words()
    } else if (low !== rest) { rest = low; if (shown === 0) { later(() => { if (room().join() !== cut.join()) { alloc(); paint() } }, { timeout: 900 }); return } alloc() } else return
    key(shown); lay(); paint(); labels && labels(shown, k, bounds)
  }

  const hold = canvas, first = () => { touched = true }
  hold.addEventListener('pointerdown', e => { if (e.button) return; first(); drag = { x: e.clientX, y: e.clientY }; hand = turn[0]; hold.setPointerCapture(e.pointerId); wake() })
  hold.addEventListener('pointermove', e => {
    if (!drag) { if (e.pointerType === 'mouse') { aimTo = (e.clientX / innerWidth - .5) * .2; wake() } return }
    const q = 5 / Math.max(W, 700); hand += (e.clientX - drag.x) * q; if (e.pointerType === 'mouse') tipTo = clamp(tipTo + (e.clientY - drag.y) * q * .5, -TIP, TIP); drag.x = e.clientX; drag.y = e.clientY; wake()
  })
  const up = () => { drag = null; speed[0] = clamp(speed[0], -14, 14); wake() }
  hold.addEventListener('pointerup', up); hold.addEventListener('pointercancel', up)
  for (const t of ['wheel', 'touchstart', 'keydown', 'pointerdown']) addEventListener(t, first, { passive: true, once: true, capture: true })
  new IntersectionObserver(([e]) => { visible = e.isIntersecting; last = 0; if (visible) wake() }).observe(wrap)
  document.addEventListener('visibilitychange', () => { last = 0; if (!document.hidden) wake() })
  new ResizeObserver(() => resize()).observe(wrap)
  canvas.addEventListener('webglcontextlost', e => { e.preventDefault(); visible = false; wrap.dispatchEvent(new Event('lost')) })
  return {
    resize, wake, busy: () => !!raf, once: () => frame(performance.now()), moved: first,
    dark(on) { s.dark = +on; if (old) paint() }, to(q) { p = q; if (!touched && Math.abs(q - shown) > 0) shown = q; wake() },
    // Starts a step again; for the last one, with another plot.
    play(i, next) { if (next) plot = next; clock[i] = 0; wake() },
    // One still picture: step, seconds into it.
    pose(i, t) { p = shown = i; clock[i] = t; key(i); lay(); paint(); return canvas },
    name(f) { labels = f; f(shown, k, bounds) }, bare(on) { bare = on; title.style.visibility = on ? 'hidden' : ''; paint() },
  }
}
// Imbue: distance of the baseline below the middle of its line, in em.
const BASE = __BASE__
