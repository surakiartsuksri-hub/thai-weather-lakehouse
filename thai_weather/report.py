"""Render an offline Thai weather comparison from a published DuckDB snapshot."""

import sys
import tempfile
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from string import Template

import duckdb

TEMPLATE = Path(__file__).with_name("report.html")
CITIES_TH = {"bangkok": "กรุงเทพฯ", "chiang-mai": "เชียงใหม่", "phuket": "ภูเก็ต"}
MONTHS = (
    "มกราคม", "กุมภาพันธ์", "มีนาคม", "เมษายน", "พฤษภาคม", "มิถุนายน",
    "กรกฎาคม", "สิงหาคม", "กันยายน", "ตุลาคม", "พฤศจิกายน", "ธันวาคม",
)
METRICS = (
    ("temperature", "อุณหภูมิเฉลี่ย", "°C"),
    ("humidity", "ความชื้นสัมพัทธ์เฉลี่ย", "%"),
    ("rain", "ฝนสะสม", "มม."),
)
PUBLISH_HINT = "Run python -m thai_weather run --sample or refresh first."


@dataclass(frozen=True)
class Reading:
    city: str
    observation_count: int
    rain_count: int
    temperature: float | Decimal | None
    humidity: float | Decimal | None
    rain: float | Decimal | None
    low: float | None = None
    high: float | None = None
    temperature_rank: int | None = None
    humidity_rank: int | None = None
    rain_rank: int | None = None


def _load(catalog: Path, day: date | None) -> tuple[date, list[Reading], list[Reading]]:
    if not catalog.is_file():
        raise FileNotFoundError(f"No published catalog. {PUBLISH_HINT}")
    with duckdb.connect(str(catalog), read_only=True) as db:
        db.execute("BEGIN TRANSACTION")
        try:
            latest = db.execute("SELECT max(local_date) FROM snapshot.daily_weather").fetchone()[0]
            if latest is None:
                raise ValueError(f"Empty snapshot. {PUBLISH_HINT}")
            day = day or latest
            daily = db.execute("""
                SELECT city, observation_hours, precipitation_hours, temperature_mean_c,
                       humidity_mean_pct, precipitation_total_mm, temperature_min_c, temperature_max_c
                FROM snapshot.daily_weather WHERE local_date = ?
            """, [day]).fetchall()
            weekly = db.execute("""
                SELECT city, observation_days, precipitation_days, temperature_mean_c,
                       humidity_mean_pct, precipitation_total_mm, NULL, NULL,
                       temperature_rank, humidity_rank, precipitation_rank
                FROM snapshot.weekly_weather WHERE local_date = ?
            """, [day]).fetchall()
        except duckdb.CatalogException as exc:
            raise ValueError(f"Missing snapshot tables. {PUBLISH_HINT}") from exc
    if not daily:
        raise ValueError(f"No published observations on {day}. Latest available date is {latest}.")
    return day, [Reading(*row) for row in daily], [Reading(*row) for row in weekly]


def _date_label(day: date) -> str:
    return f"{day.day} {MONTHS[day.month - 1]} {day.year}"


def _number(value: float | Decimal | None) -> str:
    if value is None:
        return "—"
    return str(Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


def _chart(rows: dict[str, Reading], key: str, title: str, unit: str) -> str:
    # Labels come only from the configured city list. No database text enters the HTML.
    values = {city: getattr(rows[city], key) if city in rows else None for city in CITIES_TH}
    valid = [float(v) for v in values.values() if v is not None]
    start = min([0, *valid])
    end = 100 if key == "humidity" else max([0, *valid])
    span = end - start or 1
    bars = []
    for city in sorted(values, key=lambda c: (values[c] is None, -(values[c] or 0))):
        value = values[city]
        if value is None:
            bar = '<span class="track missing"></span>'
        else:
            left = 100 * (min(0, float(value)) - start) / span
            width = 100 * abs(float(value)) / span
            bar = (f'<span class="track"><span style="left:{left:.3f}%;'
                   f'width:{width:.3f}%"></span></span>')
        bars.append(f'<li>{CITIES_TH[city]}<b>{_number(value)}</b>{bar}</li>')
    return (
        f'<article class="{key}"><h3><svg aria-hidden="true"><use href="#{key}"/></svg>'
        f'{title} <span>{unit}</span></h3><ol>{"".join(bars)}</ol></article>'
    )


def _coverage(count: int, total: int, value: float | Decimal | None) -> str:
    status = "partial" if value is None else "complete"
    label = "ไม่ครบ" if value is None else "ครบ"
    return (f'<td><span class="coverage {status}"><span class="sr">{label} </span>'
            f'{count}/{total}</span></td>')


def _table_row(city: str, row: Reading | None, weekly: bool) -> str:
    name = f'<th scope="row">{CITIES_TH[city]}</th>'
    if row is None:
        return (f'<tr>{name}<td colspan="{5 if weekly else 7}" class="empty">'
                'ไม่มีข้อมูลสำหรับวันที่เลือก</td></tr>')
    cells = []
    if not weekly:
        cells.extend([f"<td>{_number(row.low)}</td>", f"<td>{_number(row.high)}</td>"])
    for key, _, _ in METRICS:
        value = getattr(row, key)
        rank = getattr(row, f"{key}_rank")
        badge = f'<small>อันดับ {int(rank)}</small>' if weekly and rank is not None else ""
        cells.append(f"<td>{_number(value)}{badge}</td>")
    total = 7 if weekly else 24
    cells.append(_coverage(row.observation_count, total, row.temperature))
    cells.append(_coverage(row.rain_count, total, row.rain))
    return f'<tr>{name}{"".join(cells)}</tr>'


def _panel(readings: list[Reading], day: date, *, weekly: bool) -> str:
    rows = {row.city: row for row in readings}
    period = _date_label(day)
    extra = '<th scope="col">ต่ำสุด (°C)</th><th scope="col">สูงสุด (°C)</th>'
    unit = "ชม."
    if weekly:
        period = f"{_date_label(day - timedelta(days=6))} – {period}"
        extra = ""
        unit = "วัน"
    charts = "".join(_chart(rows, *metric) for metric in METRICS)
    body = "".join(_table_row(city, rows.get(city), weekly) for city in CITIES_TH)
    return f"""
        <div class="charts">{charts}</div>
        <div class="detail"><h2>รายละเอียดรายเมือง</h2><span>{period}</span></div>
        <div class="scroll" role="region" tabindex="0" aria-label="ตารางเปรียบเทียบ {period}">
          <table>
            <caption class="sr">อากาศและความครบถ้วนของข้อมูล {period}</caption>
            <thead><tr><th scope="col">เมือง</th>{extra}
              <th scope="col">เฉลี่ย (°C)</th><th scope="col">ความชื้น (%)</th>
              <th scope="col">ฝน (มม.)</th><th scope="col">ข้อมูลอากาศ ({unit})</th>
              <th scope="col">ข้อมูลฝน ({unit})</th>
            </tr></thead>
            <tbody>{body}</tbody>
          </table>
        </div>"""


def export_report(data_dir: Path, day: date | None = None) -> Path:
    day, daily, weekly = _load(data_dir / "gold" / "weather.duckdb", day)
    html = Template(TEMPLATE.read_text(encoding="utf-8")).substitute(
        iso_date=day.isoformat(), date_label=_date_label(day),
        daily=_panel(daily, day, weekly=False), weekly=_panel(weekly, day, weekly=True),
    )
    target = data_dir / "reports" / f"weather-{day}.html"
    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=target.parent, prefix=".pending-") as tmp:
        staged = Path(tmp) / "report.html"
        staged.write_text(html, encoding="utf-8", newline="\n")
        staged.replace(target)
    return target


def run_report(data_dir: Path, day: date | None) -> int:
    try:
        path = export_report(data_dir, day)
    except (OSError, ValueError, OverflowError, duckdb.Error) as exc:
        print(f"report failed: {exc}", file=sys.stderr)
        return 1
    print(f"Offline weather report: {path}")
    return 0
