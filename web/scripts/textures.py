# Generates the wall textures in static/textures/ (run from web/:
# python3 scripts/textures.py): wet concrete, as fine grain over large,
# soft damp patches, both from SVG noise, both at low contrast so the
# wall stays behind the page.

def wall(name, grain_alpha, damp_rgb, damp_alpha):
    r, g, b = damp_rgb
    svg = f'''<svg xmlns="http://www.w3.org/2000/svg" width="512" height="512" viewBox="0 0 512 512">
<filter id="damp" x="0" y="0" width="100%" height="100%">
<feTurbulence type="fractalNoise" baseFrequency="0.006 0.011" numOctaves="4" seed="7" stitchTiles="stitch"/>
<feColorMatrix type="matrix" values="0 0 0 0 {r/255:.3f}  0 0 0 0 {g/255:.3f}  0 0 0 0 {b/255:.3f}  0 0 0 {damp_alpha * 1.6:.3f} {-damp_alpha * 0.4:.3f}"/>
</filter>
<filter id="grain" x="0" y="0" width="100%" height="100%">
<feTurbulence type="fractalNoise" baseFrequency="0.85" numOctaves="2" seed="3" stitchTiles="stitch"/>
<feColorMatrix type="saturate" values="0"/>
<feComponentTransfer><feFuncA type="table" tableValues="0 {grain_alpha}"/></feComponentTransfer>
</filter>
<rect width="512" height="512" filter="url(#damp)"/>
<rect width="512" height="512" filter="url(#grain)"/>
</svg>
'''
    open(f'static/textures/{name}.svg', 'w').write(svg)

wall('wall-dark', 0.07, (58, 70, 56), 0.16)
wall('wall-light', 0.12, (120, 128, 104), 0.22)
