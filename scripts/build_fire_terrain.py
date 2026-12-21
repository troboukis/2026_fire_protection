"""Build FireWatch render assets from read-only Copernicus rows, never raw geometry files.

Use Python with the sibling 3DGS/3dmap requirements, psycopg2 and python-dotenv.
Run from the FireWatch root. Only public DEM and Sentinel source crops are cached.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, timedelta
from functools import lru_cache
import hashlib
import json
import math
from pathlib import Path
import sys
import tempfile
from urllib.parse import urlencode
from urllib.request import urlopen
from zipfile import ZipFile

from dotenv import dotenv_values
from PIL import Image
import psycopg2
import shapely
from shapely.geometry import shape, box

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT.parent / '3DGS/3dmap'))
from pipeline.grid import Grid
from pipeline.sources import acquire, dem_urls, satellite_urls
from pipeline import process

CACHE = Path(tempfile.gettempdir()) / 'firewatch-3d-cogs'
ASSETS = ROOT / 'app/public/fire-terrain'
INDEX = ROOT / 'app/src/features/fires/terrain.generated.json'
PENDING = INDEX.with_suffix('.json.tmp')
PILOT = 601665  # EMSR909 is prepared separately by sync_fire_terrain.mjs.


def catalogue():
    db = psycopg2.connect(dotenv_values(ROOT / '.env')['DATABASE_URL'], connect_timeout=15)
    try:
        db.set_session(readonly=True)
        with db.cursor() as c:
            c.execute("set local statement_timeout='20000'")
            c.execute("""select copernicus_id, (firedate at time zone 'UTC')::date, area_ha,
                          commune, shape, (firedate at time zone 'Europe/Athens')::date
                          from public.copernicus
                          where country='EL' and area_ha>=1000 and firedate>='2024-01-01T00:00Z'
                          and copernicus_id<>%s order by firedate desc, copernicus_id desc""", (PILOT,))
            return c.fetchall()
    finally:
        db.rollback()
        db.close()


def search(grid, start):
    query = urlencode({
        'collections': 'sentinel-2-l2a',
        'bbox': ','.join(f'{v:.7f}' for v in grid.lonlat),
        'datetime': f'{start-timedelta(days=26)}T00:00:00Z/{start-timedelta(days=1)}T23:59:59Z',
        'limit': 100,
    })
    path = CACHE / (hashlib.sha256(query.encode()).hexdigest()[:20] + '.json')
    if not path.exists():
        with urlopen('https://earth-search.aws.element84.com/v1/search?' + query, timeout=60) as response:
            result = json.load(response)
        if result['numberMatched'] != len(result['features']):
            raise ValueError('Incomplete STAC response')
        path.write_text(json.dumps(result))
    items = json.loads(path.read_text())['features']
    days = {}
    for item in items:
        if 'visual' not in item['assets']:
            continue
        props = item['properties']
        day = props['datetime'][:10]
        days.setdefault(day, []).append((item['id'], props['eo:cloud_cover'], shape(item['geometry'])))
    # Prefer one clear, complete pre-fire pass. Check actual raster coverage on warp.
    region = box(*grid.lonlat)
    rankings = []
    for day, candidates in days.items():
        remaining = region
        selected = []
        while candidates and remaining.area > 1e-12:
            scene = max(candidates, key=lambda x: x[2].intersection(remaining).area)
            candidates.remove(scene)
            if not scene[2].intersects(remaining):
                break
            selected.append(scene)
            remaining = remaining.difference(scene[2])
        if not selected:
            continue
        gap = remaining.area / region.area
        clouds = max(s[1] for s in selected)
        age = (start - date.fromisoformat(day)).days
        score = gap * 10000 + clouds + age * .28 + len(selected) * .2
        rankings.append((score, dict(date=day, scenes=[s[0] for s in selected]), round(clouds, 2), round(gap, 4)))
    if not rankings:
        raise ValueError('No pre-fire scenes')
    return sorted(rankings, key=lambda r: r[0])


@lru_cache(maxsize=1)
def settlements():
    path = CACHE / 'GR.zip'
    if not path.exists():
        with urlopen('https://download.geonames.org/export/dump/GR.zip', timeout=60) as response:
            path.write_bytes(response.read())
    with ZipFile(path) as src:
        rows = src.read('GR.txt').decode('utf-8').splitlines()
    towns = []
    for row in rows:
        fields = row.split('\t')
        if fields[6] != 'P' or fields[7] not in ('PPL','PPLA','PPLA2','PPLA3','PPLA4','PPLC'):
            continue
        names = [name for name in fields[3].split(',') if name and 'Ά' <= name[0] <= 'ώ']
        if names:
            towns.append((fields[2], names[0], float(fields[5]), float(fields[4]), int(fields[14])))
    return towns


def labels(grid, heights):
    west, south, east, north = grid.lonlat
    towns = []
    for en, el, lon, lat, count in settlements():
        if west <= lon <= east and south <= lat <= north:
            x, y = grid.forward.transform(lon, lat)
            distance = math.hypot(x-grid.x, y-grid.y)
            score = math.log(count + 100) - 6 * distance / grid.focus
            towns.append((score, en, el, lon, lat, x, y))
    result = []
    for _, en, el, lon, lat, x, y in sorted(towns, reverse=True):
        if any(math.hypot(x-grid.x-p['x'], y-grid.y+p['z']) < grid.focus*.21 for p in result):
            continue
        for place in process.locations(grid, [(en,lon,lat)], heights):
            result.append({**place, 'el': el})
        if len(result) == 12:
            break
    return result


def render(row, grid, satellite, dem, photos):
    key, _, area, commune, _, start = row
    names = json.loads((ROOT / 'app/src/i18n/catalogs/firePlaces.el.json').read_text())
    place = next(k for k, v in names.items() if k.startswith('place') and v == commune)
    if place.replace('place','title') not in names:
        raise ValueError(f'Missing reviewed title for {place}')
    with tempfile.TemporaryDirectory(dir=CACHE) as tmp:
        folder = Path(tmp)
        # Native Sentinel detail is 10 m. Never upsample small events to 4K.
        size = grid.span // 20
        for filename, span, pixels, quality in [('context', grid.span, min(2048, size*2), 78),
                                                ('detail', grid.span/2, size, 85)]:
            try:
                rgb = process.mosaic(photos, grid.crs, grid.square(span), pixels, rgb=True)
            except ValueError as error:
                if 'missing pixels in Sentinel-2' not in str(error):
                    raise
                # When a native 10 m cell is masked, resample from the same
                # acquisition at 20 m. The mosaic must still pass full coverage.
                pixels //= 2
                rgb = process.mosaic(photos, grid.crs, grid.square(span), pixels, rgb=True)
                if filename == 'detail':
                    size = pixels
            image = Image.fromarray(rgb)
            image.save(folder / (filename+'.webp'), quality=quality, method=5)
        if size > 2048:
            image.resize((2048,2048), Image.Resampling.LANCZOS).save(folder / 'detail-mobile.webp', quality=85)
        heights = process.terrain(grid, dem, folder)
        pixels, span, mask_ha = process.distance_field(grid, size=2048)
        projected = float(shapely.area(grid.shapes).sum()/10000)
        if abs(mask_ha/projected - 1) > .005:
            raise ValueError(f'Raster footprint differs from polygon: {mask_ha} vs {projected}')
        Image.fromarray(pixels).save(folder / 'burn.png', optimize=True)
        burn = dict(span=span, resolution=span/len(pixels), maskHa=mask_ha,
                    areaHa=float(area), source='Copernicus EFFIS',
                    url='https://forest-fire.emergency.copernicus.eu/',
                    credit=f'European Forest Fire Information System (EFFIS) · European Commission, JRC · {key}')
        process.previews(folder, grid, burn)
        scene = dict(start=start.isoformat(), grid=dict(crs=grid.crs, span=grid.span, focus=grid.focus),
                     elevation=dict(max=float(heights.max())), satellite={**satellite, 'detailSize': size},
                     hull=process.camera_hull(grid, heights), places=labels(grid, heights), burn=burn)
        (folder / 'scene.json').write_text(json.dumps(scene, ensure_ascii=False, separators=(',',':')))
        files = sorted(folder.iterdir())
        digest = hashlib.sha256()
        for asset in files:
            digest.update(asset.name.encode())
            digest.update(asset.read_bytes())
        version = digest.hexdigest()[:16]
        dest = ASSETS / version
        dest.mkdir(parents=True, exist_ok=True)
        for asset in files:
            (dest / asset.name).write_bytes(asset.read_bytes())
        print(key, 'built', version, round(mask_ha,1), round(projected,1), float(area), flush=True)
        return dict(version=version, place=place, year=start.year)


def prepare(row, mode, choice):
    key, start, _, _, geo, _ = row
    geometry = shape(geo)
    if not geometry.is_valid or geometry.geom_type not in ('Polygon', 'MultiPolygon'):
        raise ValueError('Invalid perimeter')
    grid = Grid([geometry])
    ranked = search(grid, start)
    print(key, 'candidates', [(s['date'], len(s['scenes']), c, gap) for _,s,c,gap in ranked[:3]], flush=True)
    if mode == 'search':
        return
    satellite = ranked[choice][1]
    dem = acquire(dem_urls(grid.lonlat), CACHE, grid.crs, grid.bounds)
    photos = acquire(satellite_urls(satellite), CACHE, grid.crs, grid.bounds)
    print(key, 'ready', satellite['date'], flush=True)
    if mode == 'build':
        return render(row, grid, satellite, dem, photos)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('mode', choices=['search','fetch','build'])
    parser.add_argument('ids', type=int, nargs='*')
    parser.add_argument('--choice', type=int, default=0)
    args = parser.parse_args()
    CACHE.mkdir(parents=True, exist_ok=True)
    rows = [r for r in catalogue() if not args.ids or r[0] in args.ids]
    if not rows or (args.ids and len(rows) != len(set(args.ids))):
        raise ValueError('Unknown fire')
    errors = []
    index = json.loads(INDEX.read_text()) if INDEX.exists() else {}
    if args.mode == 'build':
        settlements()
    with ThreadPoolExecutor(max_workers=2 if args.mode == 'build' else 4) as pool:
        running = {pool.submit(prepare, row, args.mode, args.choice): row[0] for row in rows}
        for task in as_completed(running):
            try:
                result = task.result()
                if result:
                    index[str(running[task])] = result
            except Exception as error:
                print(running[task], 'ERROR', repr(error), flush=True)
                errors.append(running[task])
    if args.mode == 'build' and not errors:
        # Publish this index only after the WebGL renderer produces every preview.
        PENDING.write_text(json.dumps(index, indent=2, sort_keys=True)+'\n')
        print('Run node scripts/render_fire_previews.mjs with the FireWatch Vite server running.')
    if errors:
        raise SystemExit(f'Failed fires: {errors}')


if __name__ == '__main__':
    main()
