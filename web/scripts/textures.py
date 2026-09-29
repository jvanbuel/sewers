# Generates the brick-vault textures in static/textures/ (run from web/:
# python3 scripts/textures.py). Seeded, so the output is stable.
import random

def tile(name, bricks, mortar, damp, lime, lime_alpha, shade_alpha):
    rnd = random.Random(11)
    W, H, BW, BH, M = 640, 384, 80, 32, 4
    out = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" viewBox="0 0 {W} {H}">',
           f'<rect width="{W}" height="{H}" fill="{mortar}"/>']
    for row in range(H // BH):
        y = row * BH
        off = -BW // 2 if row % 2 else 0
        for i in range(-1, W // BW + 1):
            x = off + i * BW + rnd.randint(-1, 1)
            c = damp if rnd.random() < 0.14 else rnd.choice(bricks)
            w = BW - M - rnd.randint(0, 3)
            h = BH - M - rnd.randint(0, 1)
            out.append(f'<rect x="{x + M/2}" y="{y + M/2}" width="{w}" height="{h}" rx="{rnd.choice([1, 1.5, 2.5])}" fill="{c}"/>')
            # Worn top edge, damp underside.
            out.append(f'<rect x="{x + M/2 + 3}" y="{y + M/2}" width="{w - 6}" height="1" fill="#fff" opacity=".045"/>')
            out.append(f'<rect x="{x + M/2}" y="{y + BH - M/2 - 4}" width="{w}" height="4" fill="#000" opacity="{shade_alpha}"/>')
            # Spalled chips.
            if rnd.random() < 0.2:
                cx, cy = x + rnd.randint(8, 70), y + rnd.randint(6, 24)
                out.append(f'<path d="M{cx} {cy} l{rnd.randint(3,7)} {rnd.randint(-2,2)} l{rnd.randint(-2,2)} {rnd.randint(3,6)} z" fill="#000" opacity=".22"/>')
        # Lime leaching out of the joints and running down the bricks below.
        for _ in range(rnd.randint(0, 3)):
            jx = off + rnd.randint(0, W // BW) * BW + rnd.randint(-2, 2)
            length = rnd.randint(10, 46)
            out.append(f'<path d="M{jx} {y + BH - 2} q {rnd.uniform(-1.5,1.5):.1f} {length/2} {rnd.uniform(-2,2):.1f} {length}" '
                       f'stroke="{lime}" stroke-width="{rnd.choice([1.2, 1.8, 2.4])}" stroke-linecap="round" fill="none" opacity="{lime_alpha}"/>')
    out.append('</svg>')
    open(f'static/textures/{name}.svg', 'w').write('\n'.join(out) + '\n')

tile('brick-dark', ['#251915', '#2a1c16', '#221617', '#2d201a', '#271c15', '#1f1613', '#2b1d19'], '#0b0a09',
     '#171211', '#a39f86', .22, .22)
tile('brick-light', ['#c9bba9', '#c3b29e', '#d0c3b2', '#bfb09f', '#c8b8a2', '#cdbea9', '#c4b7a8'], '#aea290',
     '#b0a491', '#faf8f0', .55, .10)
